#!/usr/bin/env bash
# Creates .env with random secrets, readable only by the current user.
# Never prints the secrets. Refuses to overwrite an existing .env.
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ -e .env ]]; then
  echo ".env already exists - not overwriting it." >&2
  exit 1
fi

rand() { openssl rand -base64 48 | tr -dc 'A-Za-z0-9' | head -c "$1"; }

umask 077
cat > .env <<EOF
AIRFLOW_UID=$(id -u)
AIRFLOW_IMAGE_NAME=apache/airflow:3.4.0
AIRFLOW_UI_PORT=8080
POSTGRES_PASSWORD=$(rand 32)
FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')
JWT_SECRET=$(rand 48)
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=$(rand 20)
EOF

echo "Created .env (permissions 600). To see the admin password yourself:"
echo "  grep AIRFLOW_ADMIN_PASSWORD .env"
