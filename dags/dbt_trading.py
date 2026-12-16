"""dbt project `trading` (dags/dbt/trading) run by Cosmos: one Airflow task per model, its tests right after it.

Builds schema marts as role dbt_runner (Airflow connection trading_pg_dbt). dbt runs from its own virtualenv
(/opt/airflow/dbt_venv) so its dependencies never clash with Airflow's.

Schedule: whenever eod_bulk_<exchange> or eod_index has loaded tradingeodfact (asset-triggered).
Models emit their own assets (Cosmos), so downstream DAGs can wait for e.g. marts.weekly.
"""
from datetime import datetime, timedelta
from pathlib import Path

from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode, SourceRenderingBehavior
from cosmos.profiles import PostgresUserPasswordProfileMapping

from etl_common import EXCHANGES, alert_on_failure, eod_asset

DBT_PROJECT = Path(__file__).parent / "dbt" / "trading"
DBT_EXECUTABLE = "/opt/airflow/dbt_venv/bin/dbt"
# Written by scripts/deploy.sh (dbt parse). Present → the DAG is rendered from it (fast); missing → Cosmos falls
# back to running `dbt ls` at every parse (~10 s).
DBT_MANIFEST = DBT_PROJECT / "target" / "manifest.json"

dbt_trading = DbtDag(
    dag_id="dbt_trading",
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
    # dbt lives in a separate virtualenv, so both the runs and a fallback parse-time `dbt ls` (mock profile, no DB
    # access) must call it as a subprocess; Cosmos defaults to in-process dbtRunner for rendering.
    execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE, invocation_mode=InvocationMode.SUBPROCESS),
    # Sources with tests or freshness become tasks too, so bad input stops the models that read it.
    render_config=RenderConfig(dbt_executable_path=DBT_EXECUTABLE, invocation_mode=InvocationMode.SUBPROCESS,
                               source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS),
    schedule=(eod_asset(EXCHANGES[0]) | eod_asset(EXCHANGES[1]) | eod_asset(EXCHANGES[2]) | eod_asset("INDX")),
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
