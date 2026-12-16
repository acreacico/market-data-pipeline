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
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from etl_common import (EXCHANGES, alert_on_failure, connect_trading_db, eod_asset, fetch_store_eodticker,
                        send_telegram)

SQL_DIR = Path(__file__).parent / "sql" / "eod_history"

BATCH_SIZE = 500
RETRY_AFTER = "7 days"      # wait before asking again for a company whose answer was failed/empty
START_DATE = "2022-01-01"   # bars before this date are not stored (tradingstartdate still uses them)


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
                "SELECT count(*) FROM core.companyref WHERE enddate IS NULL AND tradingstartdate IS NULL"
            ).fetchone()[0]

        codes = [eodhdcode for _companyid, eodhdcode in rows]
        print(f"{len(codes)} companies selected (batch size {BATCH_SIZE}); "
              f"{remaining} active companies without history in total")
        if codes:
            print("  first: " + ", ".join(codes[:10]) + (" ..." if len(codes) > 10 else ""))
        return codes

    @task
    def fetch_store_responses(codes):
        usable, failed = fetch_store_eodticker(codes, reuse_within=RETRY_AFTER)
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
