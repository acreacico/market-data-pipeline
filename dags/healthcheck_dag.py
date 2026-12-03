"""Smoke-test DAG: proves the scheduler can run tasks end to end."""

from __future__ import annotations

import platform
from datetime import datetime

from airflow.sdk import dag, task


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["infra"],
    doc_md=__doc__,
)
def healthcheck():
    @task
    def where_am_i() -> str:
        info = f"Python {platform.python_version()} on {platform.node()}"
        print(info)
        return info

    @task
    def done(info: str) -> None:
        print(f"Healthcheck OK - {info}")

    done(where_am_i())


healthcheck()
