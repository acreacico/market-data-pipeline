"""EODHD end-of-day bulk load – one DAG per exchange (eod_bulk_US, eod_bulk_XETRA, eod_bulk_PA).

Schedule: 02:00 UTC Tue–Sat, loading the previous trading day (rundate = run_after − 1 day).
Catch-up from 2026-12-02. depends_on_past halts an exchange after a failed day; later runs resume in order
once it is fixed. Failures and detected holidays are reported via Telegram.

Tasks:
1. fetch_store_response – store the raw bulk answer in raw.eodbulk_response (reused if present; 100 API calls).
2. check_format        – expected fields and JSON types (errors fail the run, new fields only warn).
3. check_size          – coverage of active companies with a bar dated rundate:
                         empty answer → fail; < 5 % → holiday (dateref.holidayexchanges, alert, rest skipped);
                         5–90 % → fail (incomplete); ≥ 90 % → continue.
4. count_candidates    – unknown codes above the price/turnover thresholds; 0 → tasks 5–6 skipped.
5. fetch_symbollist    – exchange symbol list (1 API call, reused for the day).
6. new_companies       – insert new companies into companyref (active or rejected_type/_exchange/_currency).
7. load_eod            – upsert the day's bars into tradingeodfact (changed rows only).
8. update_tffact       – refresh the D1 rows in companytffact.
9. cleanup_raw         – drop stored answers/symbol lists older than 1 month.

Re-running a day: delete its row in raw.eodbulk_response (to force a new download), then clear the run.
"""
from datetime import datetime, timedelta
from pathlib import Path

import httpx
import psycopg
from airflow.sdk import Connection, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

EODHD_CONN_ID = "eodhd_api"            # HTTP connection, API key in the password field
TRADING_CONN_ID = "trading_pg"         # trading database, user etl_writer
TELEGRAM_CONN_ID = "telegram_alerts"   # login = chat id, password = bot token
EXCHANGES = ["US", "XETRA", "PA"]      # EODHD bulk exchange codes; "US" covers all US venues
SQL_DIR = Path(__file__).parent / "sql" / "eod_bulk"

# New-company thresholds, in the exchange's own currency.
MIN_PRICE = 10
MIN_TURNOVER = {"US": 50_000_000, "XETRA": 10_000_000, "PA": 10_000_000}   # avgvol_50d × close

# Coverage limits of check_size.
HOLIDAY_BELOW = 0.05
INCOMPLETE_BELOW = 0.90


# ==================== helpers ====================

def connect_trading_db():
    """psycopg connection from the trading_pg Airflow connection (one transaction per `with` block)."""
    db = Connection.get(TRADING_CONN_ID)
    return psycopg.connect(host=db.host, port=db.port, dbname=db.schema, user=db.login, password=db.password)


def rundate_of(context):
    """Trading day of a run as 'YYYY-MM-DD': the day before the run was due."""
    return str((context["dag_run"].run_after - timedelta(days=1)).date())


def send_telegram(text):
    """Best-effort alert: errors are logged, never raised (an alert must not fail a task)."""
    try:
        tg = Connection.get(TELEGRAM_CONN_ID)
        response = httpx.post(
            f"https://api.telegram.org/bot{tg.password}/sendMessage",
            json={"chat_id": tg.login, "text": text},
            timeout=30,
        )
        response.raise_for_status()
    except Exception as error:
        # Only the exception type: the message may contain the URL with the bot token.
        print(f"Telegram alert could not be sent ({type(error).__name__})")


def alert_on_failure(context):
    """on_failure_callback: runs once a task has failed for good (after its retries)."""
    ti = context["ti"]
    error = str(context.get("exception") or "unknown error").splitlines()[0][:300]
    send_telegram(f"❌ {ti.dag_id} – rundate {rundate_of(context)}\n"
                  f"Task {ti.task_id} failed: {error}\n"
                  f"Later days of this exchange wait until this day is fixed.")


def download_and_store(exchange, rundate):
    """Download the bulk answer of one exchange/day and store it untouched (replaces an existing one)."""
    api_key = Connection.get(EODHD_CONN_ID).password
    response = httpx.get(
        f"https://eodhd.com/api/eod-bulk-last-day/{exchange}",
        params={"api_token": api_key, "date": rundate, "filter": "extended", "fmt": "json"},
        timeout=300,
    )
    response.raise_for_status()
    rows = response.json()
    if not isinstance(rows, list):
        raise ValueError(f"EODHD answer is not a list but {type(rows).__name__}: {response.text[:200]}")

    with connect_trading_db() as conn:
        conn.execute("DELETE FROM raw.eodbulk_response WHERE exchange = %s AND rundate = %s", (exchange, rundate))
        # Store response.text (exactly what EODHD sent), not the parsed copy.
        conn.execute(
            "INSERT INTO raw.eodbulk_response (exchange, rundate, rowcnt, response) VALUES (%s, %s, %s, %s::jsonb)",
            (exchange, rundate, len(rows), response.text),
        )
    print(f"EODHD bulk {exchange} {rundate}: downloaded {len(rows)} entries ({len(response.content):,} bytes), "
          f"stored in raw.eodbulk_response")


def download_symbollist(exchange):
    """Download the exchange symbol list and store it under today's date (replaces today's one)."""
    api_key = Connection.get(EODHD_CONN_ID).password
    response = httpx.get(
        f"https://eodhd.com/api/exchange-symbol-list/{exchange}",
        params={"api_token": api_key, "fmt": "json"},
        timeout=300,
    )
    response.raise_for_status()
    rows = response.json()
    if not isinstance(rows, list):
        raise ValueError(f"EODHD symbol list is not a list but {type(rows).__name__}: {response.text[:200]}")

    with connect_trading_db() as conn:
        conn.execute("DELETE FROM raw.symbollist_response WHERE exchange = %s AND loaddate = current_date", (exchange,))
        conn.execute(
            "INSERT INTO raw.symbollist_response (exchange, rowcnt, response) VALUES (%s, %s, %s::jsonb)",
            (exchange, len(rows), response.text),
        )
    print(f"EODHD symbol list {exchange}: downloaded {len(rows)} entries ({len(response.content):,} bytes), "
          f"stored in raw.symbollist_response")


def new_company_params(exchange, rundate):
    """Placeholders of count_candidates.sql / new_companies.sql."""
    return {"exchange": exchange, "rundate": rundate, "min_price": MIN_PRICE, "min_turnover": MIN_TURNOVER[exchange]}


# ==================== DAG factory ====================

def build_eod_bulk_dag(exchange):
    """Build the DAG of one exchange. All three DAGs share this code; only `exchange` differs."""

    @dag(
        dag_id=f"eod_bulk_{exchange}",
        schedule="0 2 * * 2-6",            # 02:00 UTC Tue–Sat → loads Mon–Fri
        start_date=datetime(2026, 12, 2),  # first rundate 2026-12-01
        catchup=True,
        max_active_runs=1,                 # days are loaded strictly one after the other
        default_args={
            "retries": 2,
            "retry_delay": timedelta(minutes=5),
            "depends_on_past": True,       # a failed day blocks the following days → no gaps
            "on_failure_callback": alert_on_failure,
        },
        tags=["eodhd", "eod", exchange],
        doc_md=__doc__,
    )
    def eod_bulk():

        @task
        def fetch_store_response():
            rundate = rundate_of(get_current_context())

            with connect_trading_db() as conn:
                stored = conn.execute(
                    "SELECT loadtime, rowcnt FROM raw.eodbulk_response WHERE exchange = %s AND rundate = %s",
                    (exchange, rundate),
                ).fetchone()

            if stored is not None:
                loadtime, rowcnt = stored
                print(f"EODHD bulk {exchange} {rundate}: using the answer stored at {loadtime} ({rowcnt} entries), "
                      f"no API call. To download again: delete it in raw.eodbulk_response, then clear this run.")
            else:
                download_and_store(exchange, rundate)

            # Read back through the view in a separate transaction: if the view fails (format change),
            # the stored answer is already committed and can be inspected.
            with connect_trading_db() as conn:
                summary = conn.execute(
                    "SELECT bardate, type, count(*) FROM staging.eodbulk WHERE exchange = %s AND rundate = %s "
                    "GROUP BY bardate, type ORDER BY bardate DESC, count(*) DESC",
                    (exchange, rundate),
                ).fetchall()
            for bardate, type_, count in summary:
                print(f"  {bardate}  {type_:<15} {count}")

        @task
        def check_format():
            rundate = rundate_of(get_current_context())
            sql = (SQL_DIR / "check_format.sql").read_text()

            with connect_trading_db() as conn:
                problems = conn.execute(sql, {"exchange": exchange, "rundate": rundate}).fetchall()

            for severity, key, problem in problems:
                print(f"  {severity.upper():8} {key}: {problem}")
            errors = [p for p in problems if p[0] == "error"]
            if errors:
                raise ValueError(f"EODHD bulk {exchange} {rundate}: format changed, {len(errors)} error(s) - see the log")
            print(f"EODHD bulk {exchange} {rundate}: format OK ({len(problems)} warning(s))")

        # Returning False (holiday) skips ALL downstream tasks, including load_eod: holiday answers can still
        # contain a few stray bars dated the holiday, which must not be loaded.
        @task.short_circuit
        def check_size():
            rundate = rundate_of(get_current_context())
            sql = (SQL_DIR / "check_size.sql").read_text()

            with connect_trading_db() as conn:
                # The JSON views have no row estimates; nested loops would take minutes.
                conn.execute("SET LOCAL enable_nestloop = off")
                entries, active, covered = conn.execute(sql, {"exchange": exchange, "rundate": rundate}).fetchone()

            # AirflowFailException = fail without retries: a retry would re-check the same stored answer.
            if not entries:
                raise AirflowFailException(
                    f"the stored answer is empty - EODHD problem? Check it, delete it in raw.eodbulk_response, "
                    f"then clear this run.")

            coverage = covered / max(active, 1)
            print(f"EODHD bulk {exchange} {rundate}: {entries} entries; {covered} of {active} active companies "
                  f"have a price dated this day = {coverage:.1%}")

            if coverage < HOLIDAY_BELOW:
                with connect_trading_db() as conn:
                    conn.execute(
                        "UPDATE public.dateref SET holidayexchanges = array_append(holidayexchanges, %(ex)s) "
                        "WHERE rundate = %(day)s AND NOT %(ex)s = ANY(holidayexchanges)",
                        {"ex": exchange, "day": rundate},
                    )
                print(f"EODHD bulk {exchange} {rundate}: holiday -> added to dateref.holidayexchanges, later tasks skipped")
                send_telegram(f"📅 {exchange} {rundate}: only {covered} of {active} tracked companies have a price "
                              f"dated this day → recorded as holiday in dateref.holidayexchanges, nothing loaded. "
                              f"Please double-check.")
                return False

            if coverage < INCOMPLETE_BELOW:
                raise AirflowFailException(
                    f"only {covered} of {active} active companies ({coverage:.1%}) have a price dated this day - "
                    f"answer incomplete? Check it, delete it in raw.eodbulk_response, then clear this run.")

            # A trading day: undo a holiday mark left by an earlier (wrong) answer.
            with connect_trading_db() as conn:
                conn.execute(
                    "UPDATE public.dateref SET holidayexchanges = array_remove(holidayexchanges, %(ex)s) "
                    "WHERE rundate = %(day)s AND %(ex)s = ANY(holidayexchanges)",
                    {"ex": exchange, "day": rundate},
                )
            return True

        # Returning 0 skips only the new-company branch; load_eod still runs (trigger_rule none_failed).
        @task.short_circuit(ignore_downstream_trigger_rules=False)
        def count_candidates():
            rundate = rundate_of(get_current_context())
            sql = (SQL_DIR / "count_candidates.sql").read_text()

            with connect_trading_db() as conn:
                conn.execute("SET LOCAL enable_nestloop = off")
                count = conn.execute(sql, new_company_params(exchange, rundate)).fetchone()[0]

            print(f"EODHD bulk {exchange} {rundate}: {count} new-company candidate(s)"
                  + ("" if count else " - symbol list and insert are skipped"))
            return count

        @task
        def fetch_symbollist():
            with connect_trading_db() as conn:
                stored = conn.execute(
                    "SELECT loadtime, rowcnt FROM raw.symbollist_response WHERE exchange = %s AND loaddate = current_date",
                    (exchange,),
                ).fetchone()

            if stored is not None:
                loadtime, rowcnt = stored
                print(f"EODHD symbol list {exchange}: using the list stored at {loadtime} ({rowcnt} entries), no API call.")
            else:
                download_symbollist(exchange)

        @task
        def new_companies():
            rundate = rundate_of(get_current_context())
            sql = (SQL_DIR / "new_companies.sql").read_text()

            with connect_trading_db() as conn:
                conn.execute("SET LOCAL enable_nestloop = off")
                inserted = conn.execute(sql, new_company_params(exchange, rundate)).fetchall()

            for eodhdcode, exchangecode, companytype, endreason in inserted:
                print(f"  {eodhdcode:<20} {exchangecode:<10} {companytype:<15} {endreason or 'active'}")
            active = sum(1 for row in inserted if row[3] is None)
            print(f"EODHD bulk {exchange} {rundate}: {len(inserted)} new companies inserted "
                  f"({active} active, {len(inserted) - active} rejected)")

        # none_failed: also runs when the new-company branch was skipped.
        @task(trigger_rule="none_failed")
        def load_eod():
            rundate = rundate_of(get_current_context())
            sql = (SQL_DIR / "load_eod.sql").read_text()

            with connect_trading_db() as conn:
                conn.execute("SET LOCAL enable_nestloop = off")
                changed = conn.execute(sql, {"exchange": exchange, "rundate": rundate}).fetchall()
                with_row, without_row = conn.execute(
                    "SELECT count(e.companyid), count(*) - count(e.companyid) "
                    "FROM public.companyref c "
                    "LEFT JOIN public.tradingeodfact e ON e.companyid = c.companyid AND e.rundate = %s "
                    "WHERE c.enddate IS NULL AND c.eodhdcode LIKE %s",
                    (rundate, f"%.{exchange}"),
                ).fetchone()

            # load_eod.sql returns one row per inserted/updated bar: (inserted,)
            inserted = sum(1 for row in changed if row[0])
            updated = len(changed) - inserted
            unchanged = with_row - inserted - updated
            print(f"EODHD bulk {exchange} {rundate}: tradingeodfact {inserted} inserted, {updated} updated, "
                  f"{unchanged} unchanged; {without_row} active companies without a row for this day")

        @task
        def update_tffact():
            rundate = rundate_of(get_current_context())
            sql = (SQL_DIR / "update_tffact.sql").read_text()

            with connect_trading_db() as conn:
                rows = conn.execute(sql, {"exchange": exchange, "rundate": rundate}).fetchall()

            # update_tffact.sql returns (inserted, success) per company
            inserted = sum(1 for row in rows if row[0])
            success = sum(1 for row in rows if row[1])
            print(f"EODHD bulk {exchange} {rundate}: companytffact D1 {len(rows)} active companies "
                  f"({inserted} new rows), {success} with a bar for this day")

        @task
        def cleanup_raw():
            with connect_trading_db() as conn:
                bulk = conn.execute(
                    "DELETE FROM raw.eodbulk_response WHERE exchange = %s AND rundate < current_date - interval '1 month'",
                    (exchange,),
                ).rowcount
                lists = conn.execute(
                    "DELETE FROM raw.symbollist_response WHERE exchange = %s AND loaddate < current_date - interval '1 month'",
                    (exchange,),
                ).rowcount
            print(f"EODHD {exchange}: deleted {bulk} bulk answer(s) and {lists} symbol list(s) older than 1 month")

        (fetch_store_response() >> check_format() >> check_size() >> count_candidates() >> fetch_symbollist()
         >> new_companies() >> load_eod() >> update_tffact() >> cleanup_raw())

    return eod_bulk()


for bulk_exchange in EXCHANGES:
    build_eod_bulk_dag(bulk_exchange)
