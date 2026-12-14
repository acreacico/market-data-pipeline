"""Helpers shared by the EODHD DAGs: database connection, EODHD API key, Telegram alerts, assets.

Lives in the DAGs folder (on sys.path) but holds no DAGs; excluded from DAG parsing via .airflowignore.
"""
import httpx
import psycopg
from airflow.sdk import Asset, Connection

EODHD_CONN_ID = "eodhd_api"            # HTTP connection, API key in the password field
TRADING_CONN_ID = "trading_pg"         # trading database, user etl_writer
TELEGRAM_CONN_ID = "telegram_alerts"   # login = chat id, password = bot token
EXCHANGES = ["US", "XETRA", "PA"]      # EODHD bulk exchange codes; "US" covers all US venues


def eod_asset(exchange):
    """Asset updated by eod_bulk_<exchange> (task load_eod); eod_history is scheduled on these."""
    return Asset(name=f"tradingeodfact_{exchange}")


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


def alert_on_failure(context):
    """on_failure_callback: runs once a task has failed for good (after its retries)."""
    ti = context["ti"]
    send_telegram(f"❌ {ti.dag_id} – run {ti.run_id}\n"
                  f"Task {ti.task_id} failed: {first_error_line(context)}")
