#!/usr/bin/env bash
# Deploy the checked-out branch on the server: pull, rebuild the dbt manifest, make Airflow re-parse the DAGs.
#
# The manifest (dags/dbt/trading/target/manifest.json, not in Git) is the dbt project's node list. Cosmos renders
# dbt_trading from it instead of running `dbt ls` at every DAG parse (~10 s, which can hit the 30 s import timeout).
# Parsed with schema marts so the manifest matches what the prod profile builds. dbt parse needs no database.
#
# Usage (on the server, in the repo clone): scripts/deploy.sh
set -euo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SCHEDULER=airflow-airflow-scheduler-1
DAG_PROCESSOR=airflow-airflow-dag-processor-1
PROJECT=/opt/airflow/dags/dbt/trading

cd "$REPO_DIR"
git pull --ff-only
chmod -R a+rX dags
echo "deployed $(git log --oneline -1)"

docker exec -w "$PROJECT" -e DBT_PASSWORD=unused -e DBT_SCHEMA=marts "$SCHEDULER" \
    /opt/airflow/dbt_venv/bin/dbt parse --profiles-dir . --log-path /tmp/dbt_parse_logs --quiet
echo "dbt manifest rebuilt: $(stat -c '%y' dags/dbt/trading/target/manifest.json)"

docker exec "$DAG_PROCESSOR" airflow dags reserialize > /dev/null
docker exec "$SCHEDULER" airflow dags list-import-errors
