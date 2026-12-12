# Airflow image with Cosmos and an isolated dbt installation.
#
# - Cosmos is installed into Airflow's own environment, pinned against the official Airflow constraints,
#   so it cannot up/downgrade any Airflow dependency.
# - dbt lives in its own virtualenv (/opt/airflow/dbt_venv): dbt and Airflow pin conflicting libraries,
#   and keeping them apart lets each be upgraded independently. Cosmos calls dbt through this path.
# - The dbt project itself is NOT baked in: it lives in dags/dbt/ (bind-mounted), so model changes only
#   need a git pull, not an image rebuild.
#
# Build: docker compose build   (image name from AIRFLOW_IMAGE_NAME in .env)
ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.13
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

COPY requirements-airflow.txt requirements-dbt.txt /tmp/

RUN pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" \
        -r /tmp/requirements-airflow.txt \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

RUN python -m venv /opt/airflow/dbt_venv \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
    && /opt/airflow/dbt_venv/bin/dbt --version
