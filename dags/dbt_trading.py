"""dbt project `trading` (dags/dbt/trading) run by Cosmos: one Airflow task per model, its tests right after it.

Two DAGs over the same project, split by model tag:
- dbt_trading           – daily models (eod, weekly, monthly), whenever eod_bulk_<exchange> or eod_index has loaded
                          tradingeodfact (asset-triggered).
- dbt_trading_intraday  – tag `intraday` (m5, m15, h1), whenever m5_ticker has loaded tradingm5fact.

Builds schema marts as role dbt_runner (Airflow connection trading_pg_dbt). dbt runs from its own virtualenv
(/opt/airflow/dbt_venv) so its dependencies never clash with Airflow's.
Models emit their own assets (Cosmos), so downstream DAGs can wait for e.g. marts.weekly.
"""
from datetime import datetime, timedelta
from pathlib import Path

from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode, SourceRenderingBehavior
from cosmos.profiles import PostgresUserPasswordProfileMapping

from etl_common import EXCHANGES, alert_on_failure, eod_asset, m5_asset

DBT_PROJECT = Path(__file__).parent / "dbt" / "trading"
DBT_EXECUTABLE = "/opt/airflow/dbt_venv/bin/dbt"
# Written by scripts/deploy.sh (dbt parse). Present → the DAG is rendered from it (fast); missing → Cosmos falls
# back to running `dbt ls` at every parse (~10 s).
DBT_MANIFEST = DBT_PROJECT / "target" / "manifest.json"
INTRADAY = "tag:intraday"


def trading_dbt_dag(dag_id, schedule, select=(), exclude=()):
    return DbtDag(
        dag_id=dag_id,
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT,
            manifest_path=DBT_MANIFEST if DBT_MANIFEST.exists() else None,
        ),
        profile_config=ProfileConfig(
            profile_name="trading",
            target_name="prod",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="trading_pg_dbt",
                profile_args={"schema": "marts", "threads": 4},
            ),
        ),
        # dbt lives in a separate virtualenv, so both the runs and a fallback parse-time `dbt ls` (mock profile, no
        # DB access) must call it as a subprocess; Cosmos defaults to in-process dbtRunner for rendering.
        execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE,
                                         invocation_mode=InvocationMode.SUBPROCESS),
        # Sources with tests or freshness become tasks too, so bad input stops the models that read it.
        render_config=RenderConfig(dbt_executable_path=DBT_EXECUTABLE, invocation_mode=InvocationMode.SUBPROCESS,
                                   source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
                                   select=list(select), exclude=list(exclude)),
        schedule=schedule,
        start_date=datetime(2026, 12, 14),
        catchup=False,
        max_active_runs=1,
        default_args={
            "retries": 1,
            "retry_delay": timedelta(minutes=5),
            "on_failure_callback": alert_on_failure,
        },
        tags=["dbt", "marts"],
        doc_md=__doc__,
    )


dbt_trading = trading_dbt_dag(
    "dbt_trading",
    schedule=(eod_asset(EXCHANGES[0]) | eod_asset(EXCHANGES[1]) | eod_asset(EXCHANGES[2]) | eod_asset("INDX")),
    exclude=[INTRADAY],
)

dbt_trading_intraday = trading_dbt_dag("dbt_trading_intraday", schedule=m5_asset(), select=[INTRADAY])
