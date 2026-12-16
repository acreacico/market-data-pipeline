"""EODHD indices (EODHD exchange INDX, e.g. GSPC.INDX) – nightly refresh of their daily bars.

Indices are not part of any bulk answer we fetch, so each active *.INDX company is reloaded per ticker every
night: full history, 1 API call each (any date range costs the same). Full rather than recent-only answers keep
raw.eodticker_response uniform for eod_history (its reuse and tradingstartdate logic expect full answers).
Loading reuses the eod_history SQL (same cleaning, only changed bars written).

Schedule: with the bulk loads (02:00 UTC Tue–Sat). Emits asset tradingeodfact_INDX (dbt_trading listens).
raw answers are deleted after 1 month by eod_history.cleanup_raw.

Tasks:
1. select_indices          – active companies with code *.INDX; none → rest skipped.
2. fetch_store_responses   – store each answer (reused within REUSE_WITHIN, so a task retry costs no calls).
3. check_format            – expected fields and JSON types.
4. load_bars               – one transaction: tradingeodfact, tradingstartdate, companytffact D1 (+ lastattempt /
                             lastsuccess). Telegram warning if an index's newest bar is older than STALE_AFTER.
"""
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from etl_common import alert_on_failure, connect_trading_db, eod_asset, fetch_store_eodticker, send_telegram

SQL_DIR = Path(__file__).parent / "sql" / "eod_history"

START_DATE = "2022-01-01"
REUSE_WITHIN = "12 hours"       # retries of tonight's run reuse tonight's answers; tomorrow asks again
STALE_AFTER = timedelta(days=5)  # longest normal gap: weekend + holiday


@dag(
    dag_id="eod_index",
    schedule="0 2 * * 2-6",
    start_date=datetime(2026, 12, 16),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alert_on_failure,
    },
    tags=["eodhd", "eod", "INDX"],
    doc_md=__doc__,
)
def eod_index():

    @task.short_circuit
    def select_indices():
        with connect_trading_db() as conn:
            codes = [row[0] for row in conn.execute(
                "SELECT eodhdcode FROM core.companyref "
                "WHERE enddate IS NULL AND eodhdcode LIKE '%.INDX' ORDER BY eodhdcode"
            ).fetchall()]
        print(f"{len(codes)} active indices: {', '.join(codes)}")
        return codes

    @task
    def fetch_store_responses(codes):
        usable, failed = fetch_store_eodticker(codes, reuse_within=REUSE_WITHIN)
        if failed:
            send_telegram(f"⚠️ eod_index: no data for {', '.join(failed)} - renamed or dropped by EODHD?")
        return usable

    @task
    def check_format(codes):
        with connect_trading_db() as conn:
            problems = conn.execute((SQL_DIR / "check_format.sql").read_text(), {"codes": codes}).fetchall()
        for severity, key, problem in problems:
            print(f"  {severity.upper():8} {key}: {problem}")
        errors = [p for p in problems if p[0] == "error"]
        if errors:
            raise AirflowFailException(f"EODHD index history: format changed, {len(errors)} error(s) - see the log")
        print(f"{len(codes)} answers: format OK ({len(problems)} warning(s))")

    @task(outlets=[eod_asset("INDX")])
    def load_bars(codes):
        params = {"codes": codes, "start_date": START_DATE}
        with connect_trading_db() as conn:
            changed = conn.execute((SQL_DIR / "load_history.sql").read_text(), params).fetchall()
            conn.execute((SQL_DIR / "set_startdate.sql").read_text(), params)
            conn.execute((SQL_DIR / "update_tffact.sql").read_text(), params)
            # The history SQL leaves lastattempt/lastsuccess to the daily loads; this is the daily load here.
            conn.execute(
                "UPDATE core.companytffact t SET lastattempt = now(), lastsuccess = now() "
                "FROM core.companyref c "
                "WHERE c.companyid = t.companyid AND t.timeframeid = 24 AND c.eodhdcode = ANY(%(codes)s) "
                "  AND c.enddate IS NULL",
                params,
            )
            newest = conn.execute(
                "SELECT c.eodhdcode, max(f.rundate) FROM core.companyref c "
                "JOIN core.tradingeodfact f USING (companyid) "
                "WHERE c.eodhdcode = ANY(%(codes)s) AND c.enddate IS NULL GROUP BY 1 ORDER BY 1",
                params,
            ).fetchall()

        inserted = sum(1 for row in changed if row[0])
        print(f"tradingeodfact: {inserted} bars inserted, {len(changed) - inserted} updated")
        stale = []
        for code, lastbar in newest:
            print(f"  {code}: newest bar {lastbar}")
            if date.today() - lastbar > STALE_AFTER:
                stale.append(f"{code} ({lastbar})")
        if stale:
            send_telegram("⚠️ eod_index: no recent bar for " + ", ".join(stale))

    usable = fetch_store_responses(select_indices())
    check_format(usable) >> load_bars(usable)


eod_index()
