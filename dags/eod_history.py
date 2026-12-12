"""EODHD per-ticker EOD history – loads the full history of companies that don't have it yet.

Picks active companies with companyref.tradingstartdate IS NULL (new companies found by the bulk load, and the
whole universe once). Setting tradingstartdate back to NULL forces a reload of that company.

Schedule: whenever an eod_bulk_<exchange> run has loaded tradingeodfact (asset-triggered, up to 3 runs a night),
plus manual triggers. Each run handles one batch of BATCH_SIZE companies (1 API call each), newest first.
A failed or empty answer is kept in raw and the company is skipped for RETRY_AFTER.

Tasks:
1. select_batch            – next BATCH_SIZE companies; none → tasks 2–4 skipped.
2. fetch_store_responses   – store each answer untouched in raw.eodticker_response (reused if stored within
                             RETRY_AFTER); failed/empty answers → one Telegram message per run.
3. check_format            – expected fields and JSON types of the usable answers.
4. load_history            – one transaction: bars from START_DATE into tradingeodfact (changed rows only),
                             companyref.tradingstartdate (first bar of the full history), companytffact D1.
5. cleanup_raw             – drop answers older than 1 month.
"""
import json
from datetime import datetime, timedelta
from pathlib import Path

import httpx
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from etl_common import EXCHANGES, connect_trading_db, eod_asset, eodhd_api_key, first_error_line, send_telegram

SQL_DIR = Path(__file__).parent / "sql" / "eod_history"

BATCH_SIZE = 500
RETRY_AFTER = "7 days"      # wait before asking again for a company whose answer was failed/empty
START_DATE = "2022-01-01"   # bars before this date are not stored (tradingstartdate still uses them)


def alert_on_failure(context):
    """on_failure_callback: runs once a task has failed for good (after its retries)."""
    ti = context["ti"]
    send_telegram(f"❌ {ti.dag_id} – run {ti.run_id}\n"
                  f"Task {ti.task_id} failed: {first_error_line(context)}")


@dag(
    dag_id="eod_history",
    schedule=(eod_asset(EXCHANGES[0]) | eod_asset(EXCHANGES[1]) | eod_asset(EXCHANGES[2])),
    start_date=datetime(2026, 12, 12),
    catchup=False,
    max_active_runs=1,               # two runs at once would pick the same batch
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alert_on_failure,
    },
    tags=["eodhd", "eod", "history"],
    doc_md=__doc__,
)
def eod_history():

    # Returning an empty list skips only tasks 2–4; cleanup_raw still runs (trigger_rule none_failed).
    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def select_batch():
        sql = (SQL_DIR / "select_batch.sql").read_text()
        with connect_trading_db() as conn:
            rows = conn.execute(sql, {"batch_size": BATCH_SIZE, "retry_after": RETRY_AFTER}).fetchall()
            remaining = conn.execute(
                "SELECT count(*) FROM public.companyref WHERE enddate IS NULL AND tradingstartdate IS NULL"
            ).fetchone()[0]

        codes = [eodhdcode for _companyid, eodhdcode in rows]
        print(f"{len(codes)} companies selected (batch size {BATCH_SIZE}); "
              f"{remaining} active companies without history in total")
        if codes:
            print("  first: " + ", ".join(codes[:10]) + (" ..." if len(codes) > 10 else ""))
        return codes

    @task
    def fetch_store_responses(codes):
        with connect_trading_db() as conn:
            stored = dict(conn.execute(
                "SELECT DISTINCT ON (eodhdcode) eodhdcode, (httpstatus = 200 AND rowcnt > 0) "
                "FROM raw.eodticker_response "
                "WHERE eodhdcode = ANY(%s) AND loadtime > now() - %s::interval "
                "ORDER BY eodhdcode, loadtime DESC",
                (codes, RETRY_AFTER),
            ).fetchall())

        usable, failed, reused, downloaded_bytes = [], [], 0, 0
        api_key = eodhd_api_key()

        # autocommit: every stored answer survives a failure later in the loop; a task retry reuses them.
        with connect_trading_db(autocommit=True) as conn, httpx.Client(timeout=120) as client:
            for code in codes:
                if code in stored:
                    reused += 1
                    (usable if stored[code] else failed).append(code)
                    continue

                response = client.get(f"https://eodhd.com/api/eod/{code}",
                                      params={"api_token": api_key, "fmt": "json"})
                if response.status_code == 402:
                    raise AirflowFailException("EODHD: daily API limit reached (HTTP 402) - "
                                               "clear the run tomorrow; stored answers are kept")
                if response.status_code == 429 or response.status_code >= 500:
                    response.raise_for_status()   # transient → task retry

                try:
                    body = response.json()
                    response_json = response.text
                except ValueError:   # e.g. 404 "Ticker Not Found." → stored as a JSON string
                    body = None
                    response_json = json.dumps(response.text[:1000])
                rowcnt = len(body) if response.status_code == 200 and isinstance(body, list) else 0

                conn.execute(
                    "INSERT INTO raw.eodticker_response (eodhdcode, httpstatus, rowcnt, response) "
                    "VALUES (%s, %s, %s, %s::jsonb)",
                    (code, response.status_code, rowcnt, response_json),
                )
                downloaded_bytes += len(response.content)
                (usable if rowcnt else failed).append(code)
                if not rowcnt:
                    print(f"  {code}: HTTP {response.status_code}, no bars: {response.text[:100]}")

        print(f"{len(codes)} companies: {len(codes) - reused} downloaded ({downloaded_bytes / 1e6:,.1f} MB), "
              f"{reused} reused; {len(usable)} usable, {len(failed)} failed/empty")
        if failed:
            send_telegram(f"⚠️ eod_history: no EOD history for {len(failed)} active companies "
                          f"(retried after {RETRY_AFTER}): " + ", ".join(failed[:30])
                          + (" ..." if len(failed) > 30 else "")
                          + "\nDelisted or renamed? Check them; end them in companyref if they are gone.")
        return usable

    @task
    def check_format(codes):
        sql = (SQL_DIR / "check_format.sql").read_text()
        with connect_trading_db() as conn:
            problems = conn.execute(sql, {"codes": codes}).fetchall()

        for severity, key, problem in problems:
            print(f"  {severity.upper():8} {key}: {problem}")
        errors = [p for p in problems if p[0] == "error"]
        if errors:
            raise AirflowFailException(f"EODHD history: format changed, {len(errors)} error(s) - see the log")
        print(f"{len(codes)} answers: format OK ({len(problems)} warning(s))")

    @task
    def load_history(codes):
        params = {"codes": codes, "start_date": START_DATE}
        # One transaction: tradingstartdate (= "done") is only set together with the loaded bars.
        with connect_trading_db() as conn:
            changed = conn.execute((SQL_DIR / "load_history.sql").read_text(), params).fetchall()
            started = conn.execute((SQL_DIR / "set_startdate.sql").read_text(), params).fetchall()
            tffact = conn.execute((SQL_DIR / "update_tffact.sql").read_text(), params).fetchall()

        inserted = sum(1 for row in changed if row[0])
        before_start = sum(1 for _code, startdate in started if str(startdate) < START_DATE)
        print(f"tradingeodfact: {inserted} bars inserted, {len(changed) - inserted} updated (unchanged rows untouched)")
        print(f"companyref.tradingstartdate set for {len(started)} companies "
              f"({before_start} with history before {START_DATE})")
        print(f"companytffact D1: {len(tffact)} companies refreshed ({sum(1 for row in tffact if row[0])} new rows)")

    @task(trigger_rule="none_failed")
    def cleanup_raw():
        with connect_trading_db() as conn:
            deleted = conn.execute(
                "DELETE FROM raw.eodticker_response WHERE loadtime < now() - interval '1 month'"
            ).rowcount
        print(f"deleted {deleted} per-ticker answer(s) older than 1 month")

    batch = select_batch()
    usable = fetch_store_responses(batch)
    check_format(usable) >> load_history(usable) >> cleanup_raw()


eod_history()
