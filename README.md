# market-data-pipeline

Apache Airflow pipelines that collect daily market data (from [EODHD](https://eodhd.com/)) and load it into a Postgres database on [Supabase](https://supabase.com/), for a personal trading research project.

The stack runs in Docker on a single small VPS that it **shares with other production applications**. Most design choices below follow from that constraint.

> Status: infrastructure in place (Airflow 3 on Docker). First pipeline (EODHD daily prices → Supabase) in progress.

## Architecture

```
            your laptop                               VPS (Ubuntu 24.04, Docker)
  ┌───────────────────────────┐         ┌──────────────────────────────────────────────┐
  │ browser → localhost:8080  │══ SSH ══│ 127.0.0.1:8080 → airflow-apiserver           │
  └───────────────────────────┘ tunnel  │                   airflow-scheduler  (tasks)  │
                                        │                   airflow-dag-processor       │
                                        │                   postgres (Airflow metadata) │
                                        └───────────────┬──────────────────────────────┘
                                                        │ HTTPS
                                     EODHD API ─────────┴────────► Supabase (Postgres)
```

## Design decisions

| Decision | Why |
|---|---|
| **Airflow 3.4, LocalExecutor** | A handful of daily batch jobs doesn't need Celery/Redis. Tasks run inside the scheduler, saving ~1 GB RAM and two containers compared with the official compose file. |
| **Hard memory/CPU limit on every container, no swap** | The server also hosts other production apps. Airflow's total budget is 2.9 GB RAM / 2.5 CPUs and cannot grow beyond it. |
| **`oom_score_adj: 500`** | If the server ever runs out of memory, the kernel kills Airflow first, not the other applications. |
| **UI and metadata DB bound to `127.0.0.1` + SSH tunnel** | No new port is opened in the firewall; the UI (and Postgres, e.g. for DBeaver) is only reachable by someone who can already SSH into the server. |
| **No default credentials** | Every secret (DB password, Fernet key, JWT secret, admin password) comes from a server-only `.env`, generated randomly by `scripts/generate-env.sh`. |
| **Container log rotation** | Docker logs capped at 3 × 10 MB per container, so logs can't fill the disk. |

## Repository layout

```
docker-compose.yml        Airflow stack (api-server, scheduler, dag-processor, postgres)
.env.example              all settings, documented; the real .env lives only on the server
scripts/generate-env.sh   creates .env with random secrets
dags/                     pipelines (DAGs)
ddl/                      one-off schema changes of the trading database, run by its owner (dated)
plugins/, config/         Airflow plugins and generated config (mounted into the containers)
```

## Run it

Requirements: Docker with Compose v2, about 3 GB of free RAM.

```bash
git clone https://github.com/acreacico/market-data-pipeline.git
cd market-data-pipeline
./scripts/generate-env.sh          # creates .env with random secrets
docker compose up -d               # first start: migrates the DB and creates the admin user
docker compose ps                  # all services should become "healthy"
```

Open the UI from your own machine through an SSH tunnel:

```bash
ssh -L 8080:127.0.0.1:8080 <user>@<server>
# then browse to http://localhost:8080 and log in as "admin"
# (password: grep AIRFLOW_ADMIN_PASSWORD .env on the server)
```

## DAGs

| DAG | Schedule | What it does |
|---|---|---|
| `healthcheck` | manual | Smoke test: proves the scheduler can run tasks end to end. |
| _EODHD daily prices → Supabase_ | _planned_ | _Daily end-of-day prices for a watchlist, upserted into Supabase._ |

## Roadmap

- [x] Airflow 3 in Docker with resource limits, reachable via SSH tunnel
- [ ] EODHD daily prices → Supabase pipeline (idempotent upserts, backfill support)
- [ ] GitHub Actions CI: linting (ruff), DAG import test, unit tests
- [ ] Automated deployment from GitHub to the server
