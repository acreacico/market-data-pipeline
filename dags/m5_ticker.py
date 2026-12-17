"""EODHD 5-minute bars per ticker – one nightly work queue for new companies, the weekly refresh and the history
backfill.

EODHD has no bulk intraday endpoint: 1 request per company and window (5 API calls, at most 600 days).
select_requests.sql decides everything from the current state (companytffact M5 row), at most one request per
company and night:
  no M5 yet -> last 600 days | last bar > 1 week old -> since the last bar | history incomplete -> 600 days further
  back, down to the first trading day since START_DATE | otherwise nothing.
So the weekly refresh, new companies and the backfill need no separate logic; once the history is complete the
nightly queue holds only the companies whose week is due.
Usable answer = at least one bar survives cleaning (EODHD pads days before its real history with NULL / ~0 bars).
A backfill answer without one usable bar ends the backfill of that company (companytffact.historystart);
any other request without one is retried after RETRY_AFTER.

Tasks:
1. select_requests  – the queue (max_requests, newest windows first), split into chunks; empty → rest skipped.
2. process_chunk    – mapped, one instance per chunk, committed per chunk (a failure costs one chunk; re-runs
                      continue from the state): download + store each answer untouched in raw.m5ticker_response
                      (reused within REUSE_WITHIN, so a retry costs no calls) → check format → one transaction:
                      tradingm5fact (cleaned, changed bars only) + companytffact M5.
3. notify           – totals; one Telegram message listing failed/empty answers (skipped for RETRY_AFTER).
                      Emits asset tradingm5fact (dbt_trading_intraday listens).
4. cleanup_raw      – answers older than RETRY_AFTER (independent of the rest).
"""
import json
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import httpx
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from etl_common import alert_on_failure, connect_trading_db, eodhd_api_key, m5_asset, send_telegram

SQL_DIR = Path(__file__).parent / "sql" / "m5_ticker"

START_DATE = "2022-01-01"     # coverage start; bars before it are not stored
CHUNK_SIZE = 100              # requests per mapped task (~7 min of downloads)
RETRY_AFTER = "7 days"        # failed/empty company skipped this long; also the raw retention
REUSE_WITHIN = "12 hours"     # a stored answer for the same request is reused (task retries / clears)


def read_sql(name):
    return (SQL_DIR / name).read_text()


def unix_range(fromdate, todate):
    """[fromdate 00:00, todate 24:00) UTC as EODHD's inclusive unix from/to."""
    start = datetime.combine(fromdate, time(0), tzinfo=timezone.utc)
    end = datetime.combine(todate + timedelta(days=1), time(0), tzinfo=timezone.utc)
    return int(start.timestamp()), int(end.timestamp()) - 1


def fetch_store_m5(requests):
    """Store the answer of every request in raw.m5ticker_response; returns {code: answered (HTTP 200)}."""
    with connect_trading_db() as conn:
        stored = {
            (code, fromdate, todate): answered
            for code, fromdate, todate, answered in conn.execute(
                "SELECT DISTINCT ON (eodhdcode, fromdate, todate) eodhdcode, fromdate, todate, httpstatus = 200 "
                "FROM raw.m5ticker_response "
                "WHERE eodhdcode = ANY(%s) AND loadtime > now() - %s::interval "
                "ORDER BY eodhdcode, fromdate, todate, loadtime DESC",
                ([r[0] for r in requests], REUSE_WITHIN),
            ).fetchall()
        }

    answered, downloaded_bytes, reused = {}, 0, 0
    api_key = eodhd_api_key()

    # autocommit: every stored answer survives a failure later in the loop.
    with connect_trading_db(autocommit=True) as conn, httpx.Client(timeout=180) as client:
        for code, fromdate, todate in requests:
            if (code, fromdate, todate) in stored:
                reused += 1
                answered[code] = stored[(code, fromdate, todate)]
                continue

            ts_from, ts_to = unix_range(fromdate, todate)
            response = client.get(
                f"https://eodhd.com/api/intraday/{code}",
                params={"interval": "5m", "from": ts_from, "to": ts_to, "fmt": "json", "api_token": api_key},
            )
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
                "INSERT INTO raw.m5ticker_response (eodhdcode, fromdate, todate, httpstatus, rowcnt, response) "
                "VALUES (%s, %s, %s, %s, %s, %s::jsonb)",
                (code, fromdate, todate, response.status_code, rowcnt, response_json),
            )
            downloaded_bytes += len(response.content)
            answered[code] = response.status_code == 200
            if not rowcnt:
                print(f"  {code} {fromdate}..{todate}: HTTP {response.status_code}, no bars: {response.text[:100]}")

    print(f"{len(requests)} requests: {len(requests) - reused} downloaded ({downloaded_bytes / 1e6:,.1f} MB), "
          f"{reused} reused; {sum(answered.values())} answered with HTTP 200")
    return answered


@dag(
    dag_id="m5_ticker",
    schedule="0 3 * * *",            # after the 02:00 daily loads (they add new companies first)
    start_date=datetime(2026, 12, 16),
    catchup=False,
    max_active_runs=1,               # two runs at once would pick the same queue
    params={"max_requests": Param(5000, type="integer", minimum=1,
                                  description="Upper limit of requests (5 API calls each) in this run")},
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alert_on_failure,
    },
    tags=["eodhd", "m5"],
    doc_md=__doc__,
)
def m5_ticker():

    @task.short_circuit
    def select_requests():
        max_requests = get_current_context()["params"]["max_requests"]
        with connect_trading_db() as conn:
            rows = conn.execute(read_sql("select_requests.sql"), {
                "start_date": START_DATE, "retry_after": RETRY_AFTER, "max_requests": max_requests,
            }).fetchall()

        today = date.today()
        recent = sum(1 for _code, _fromdate, todate in rows if todate >= today - timedelta(days=1))
        print(f"{len(rows)} requests (limit {max_requests}): {recent} up to today, {len(rows) - recent} history")
        for code, fromdate, todate in rows[:10]:
            print(f"  {code} {fromdate}..{todate}")

        requests = [[code, fromdate.isoformat(), todate.isoformat()] for code, fromdate, todate in rows]
        return [requests[i:i + CHUNK_SIZE] for i in range(0, len(requests), CHUNK_SIZE)]

    # 2 chunks at a time: leaves executor slots for other DAGs (LocalExecutor, parallelism 4).
    @task(max_active_tis_per_dagrun=2)
    def process_chunk(chunk):
        requests = [(code, date.fromisoformat(f), date.fromisoformat(t)) for code, f, t in chunk]
        answered = fetch_store_m5(requests)

        params = {
            "codes": [r[0] for r in requests],
            "fromdates": [r[1] for r in requests],
            "todates": [r[2] for r in requests],
            "start_date": START_DATE,
        }
        with connect_trading_db() as conn:
            problems = conn.execute(read_sql("check_format.sql"), params).fetchall()
        for severity, key, problem in problems:
            print(f"  {severity.upper():8} {key}: {problem}")
        if any(p[0] == "error" for p in problems):
            raise AirflowFailException("EODHD intraday: format changed - see the log")

        # One transaction: bars and their companytffact row change together.
        with connect_trading_db() as conn:
            loaded = conn.execute(read_sql("load_m5.sql"), params).fetchall()
            usable = {code: cleanbars > 0 for code, cleanbars, _inserted, _updated in loaded}
            tffact = conn.execute(read_sql("update_tffact.sql"), {
                "codes": params["codes"],
                "todates": params["todates"],
                "answered": [answered[c] for c in params["codes"]],
                "usable": [usable.get(c, False) for c in params["codes"]],
            }).fetchall()
        history_end = {code for code, _inserted, historyend in tffact if historyend}

        inserted = sum(row[2] for row in loaded)
        updated = sum(row[3] for row in loaded)
        print(f"tradingm5fact: {inserted} bars inserted, {updated} updated; "
              f"{len(history_end)} history end(s) (EODHD has nothing older)")
        return {"requests": len(requests), "inserted": inserted, "updated": updated,
                "history_end": sorted(history_end),
                "failed": [f"{c} {f}..{t}" for c, f, t in chunk if not usable.get(c) and c not in history_end]}

    # Runs only when every chunk succeeded; its asset event triggers the M15/H1 dbt models.
    @task(outlets=[m5_asset()])
    def notify(results):
        results = list(results)
        failed = [item for r in results for item in r["failed"]]
        history_end = [code for r in results for code in r["history_end"]]
        print(f"{sum(r['requests'] for r in results)} requests in {len(results)} chunks: "
              f"{sum(r['inserted'] for r in results)} bars inserted, {sum(r['updated'] for r in results)} updated, "
              f"{len(history_end)} history end(s), {len(failed)} failed/empty")
        for code in history_end:
            print(f"  history end: {code}")
        for item in failed:
            print(f"  failed/empty: {item}")
        if failed:
            send_telegram(f"⚠️ m5_ticker: no 5-minute bars for {len(failed)} requests "
                          f"(skipped for {RETRY_AFTER}): " + ", ".join(failed[:30])
                          + (" ..." if len(failed) > 30 else ""))

    @task
    def cleanup_raw():
        with connect_trading_db() as conn:
            deleted = conn.execute(
                "DELETE FROM raw.m5ticker_response WHERE loadtime < now() - %s::interval", (RETRY_AFTER,)
            ).rowcount
        print(f"deleted {deleted} answer(s) older than {RETRY_AFTER}")

    notify(process_chunk.expand(chunk=select_requests()))
    cleanup_raw()


m5_ticker()
