"""Helpers shared by the EODHD DAGs: database connection, EODHD API key, per-ticker download, Telegram alerts,
assets.

Lives in the DAGs folder (on sys.path) but holds no DAGs; excluded from DAG parsing via .airflowignore.
"""
import json

import httpx
import psycopg
from airflow.sdk import Asset, Connection
from airflow.sdk.exceptions import AirflowFailException

EODHD_CONN_ID = "eodhd_api"            # HTTP connection, API key in the password field
TRADING_CONN_ID = "trading_pg"         # trading database, user etl_writer
TELEGRAM_CONN_ID = "telegram_alerts"   # login = chat id, password = bot token
EXCHANGES = ["US", "XETRA", "PA"]      # EODHD bulk exchange codes; "US" covers all US venues


def eod_asset(exchange):
    """Asset updated by eod_bulk_<exchange> (task load_eod) and eod_index ('INDX'); downstream DAGs schedule on them."""
    return Asset(name=f"tradingeodfact_{exchange}")


def m5_asset():
    """Asset updated by m5_ticker (task notify, after all chunks loaded); dbt_trading_intraday schedules on it."""
    return Asset(name="tradingm5fact")


def connect_trading_db(**kwargs):
    """psycopg connection from the trading_pg Airflow connection (one transaction per `with` block)."""
    db = Connection.get(TRADING_CONN_ID)
    return psycopg.connect(host=db.host, port=db.port, dbname=db.schema, user=db.login, password=db.password,
                           **kwargs)


def eodhd_api_key():
    return Connection.get(EODHD_CONN_ID).password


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


def first_error_line(context):
    return str(context.get("exception") or "unknown error").splitlines()[0][:300]


def fetch_store_eodticker(codes, reuse_within=None):
    """Full EOD history per code (/eod/{code}, 1 API call each) into raw.eodticker_response, untouched.

    reuse_within: interval text (e.g. '7 days'): a code with an answer stored within it is not asked again.
    Returns (usable, failed): codes with / without bars (404 'Ticker Not Found.' or empty list).
    """
    stored = {}
    if reuse_within:
        with connect_trading_db() as conn:
            stored = dict(conn.execute(
                "SELECT DISTINCT ON (eodhdcode) eodhdcode, (httpstatus = 200 AND rowcnt > 0) "
                "FROM raw.eodticker_response "
                "WHERE eodhdcode = ANY(%s) AND loadtime > now() - %s::interval "
                "ORDER BY eodhdcode, loadtime DESC",
                (codes, reuse_within),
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

            response = client.get(f"https://eodhd.com/api/eod/{code}", params={"api_token": api_key, "fmt": "json"})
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

    print(f"{len(codes)} codes: {len(codes) - reused} downloaded ({downloaded_bytes / 1e6:,.1f} MB), "
          f"{reused} reused; {len(usable)} usable, {len(failed)} failed/empty")
    return usable, failed


def alert_on_failure(context):
    """on_failure_callback: runs once a task has failed for good (after its retries)."""
    ti = context["ti"]
    send_telegram(f"❌ {ti.dag_id} – run {ti.run_id}\n"
                  f"Task {ti.task_id} failed: {first_error_line(context)}")
