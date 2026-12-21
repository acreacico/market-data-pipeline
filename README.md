# market-data-pipeline

[![CI](https://github.com/acreacico/market-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/acreacico/market-data-pipeline/actions/workflows/ci.yml)

Production ETL for a personal trading research project. **Apache Airflow 3** loads end-of-day and 5-minute
market data from the [EODHD](https://eodhd.com/) API into a self-hosted **PostgreSQL** warehouse. **dbt**
(orchestrated by Astronomer Cosmos) then builds weekly, monthly, 15-minute and hourly bars on top of it.

It runs every night on a single small VPS that it **shares with other production applications**, so many of
the design choices below are about staying inside a fixed resource budget and never disturbing those
applications.

**Scale:** US, XETRA and Paris exchanges plus indices; daily bars from 2022; about 260 million 5-minute bars.

## Architecture

```
  EODHD REST API
       │  bulk EOD per exchange · per-ticker history · 5-minute bars per ticker
       ▼
┌───────────────────────── VPS (Ubuntu 24.04, Docker) ─────────────────────────┐
│                                                                              │
│  Airflow 3 (LocalExecutor)                    trading-db (PostgreSQL)        │
│  ┌──────────────────────────────┐             ┌─────────────────────────┐    │
│  │ eod_bulk_US / _XETRA / _PA   │── raw ─────►│ raw    untouched answers│    │
│  │ eod_history · eod_index      │── clean ───►│ core   system of record │    │
│  │ m5_ticker                    │             │                         │    │
│  │        │ Airflow assets      │             │                         │    │
│  │        ▼                     │             │                         │    │
│  │ dbt_trading (+ _intraday)    │── dbt ─────►│ marts  eod · weekly ·   │    │
│  │   via Cosmos                 │             │        monthly · m5 ·   │    │
│  └──────────────────────────────┘             │        m15 · h1         │    │
│     UI + metadata DB on 127.0.0.1 only        └─────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────────────┘
       ▲ SSH tunnel                                     Telegram ◄── alerts
   developer laptop
```

**Layers**

- **`raw`**: every API answer is stored untouched (JSONB) before it is parsed. A retry or a re-run reuses the
  stored answer instead of spending API calls again, and a bad load can be traced back to exactly what the
  API returned. Kept 1 week to 1 month, depending on the source.
- **`core`**: cleaned, typed facts (`tradingeodfact`, `tradingm5fact`), the company universe (`companyref`)
  and per-company load state (`companytffact`). Loads are idempotent upserts that write only changed rows,
  and every row carries an `updatetime`.
- **`marts`**: the consumption layer, built by dbt. Aggregated models are incremental and rebuild only the
  periods whose source bars changed (found through `updatetime`).

## Pipelines

| DAG | Trigger | What it does |
|---|---|---|
| `eod_bulk_US`, `eod_bulk_XETRA`, `eod_bulk_PA` | 02:00 UTC Tue–Sat | One bulk call per exchange and day. Checks format and coverage: below 5 % of active companies is recorded as an exchange holiday, 5–90 % fails as incomplete. Registers new listings that pass price and turnover thresholds, then upserts the day's bars. Built from one factory function, and `depends_on_past` keeps days in order. |
| `eod_history` | Asset: after any bulk load | Loads full daily history for companies that don't have it yet (new listings, or a forced reload), in batches of 500, newest first. |
| `eod_index` | 02:00 UTC Tue–Sat | Indices are not in the bulk answers, so they are reloaded per ticker every night. Warns when an index goes stale. |
| `m5_ticker` | 03:00 UTC daily | 5-minute bars. One **state-driven work queue** serves new companies, the weekly refresh and the history backfill, so none of them needs separate logic. Uses dynamic task mapping over chunks, each chunk committed separately, so a failure costs one chunk and a re-run continues from the saved state. |
| `dbt_trading` | Asset: after EOD loads | dbt models `eod`, `weekly`, `monthly`: one Airflow task per model, with its tests right after it. |
| `dbt_trading_intraday` | Asset: after `m5_ticker` | dbt models `m5` → `m15` → `h1`. Hourly bars are aligned to each exchange's session in local time (e.g. 09:30 New York). |
| `healthcheck` | manual | Smoke test for the scheduler. |

DAGs are chained with **Airflow assets** (data-aware scheduling) rather than fixed times: dbt runs as soon as the
data it reads has been loaded.

## Reliability and data quality

- **Validate before loading.** Every answer is checked for expected fields and JSON types: missing ones fail the
  run, new ones only warn. Bulk answers are also checked for coverage before they are loaded.
- **Separate error types.** Transient errors (HTTP 429/5xx) are retried. Permanent ones (bad data, API quota used
  up) fail fast with `AirflowFailException`, so retries don't re-check the same stored answer or burn quota.
- **Alerting.** Failures, holidays and tickers that return no data go to Telegram. Sending an alert is
  best-effort and can never fail a task, and the bot token is kept out of the logs.
- **dbt tests** on sources and models: `not_null`, `unique`, `relationships`, source freshness, and custom
  generic tests (`is_on_grid`, `is_period_start`, bar-size checks). On the large intraday tables, tests read only
  the recently rebuilt bars.
- **Cleaning of vendor quirks found in the data:** repeated timestamps, NULL or zero padding before a ticker's
  real history, and off-grid single prints between 5-minute bars.

## CI/CD

GitHub Actions on every push and pull request:

1. Start a throwaway PostgreSQL service and create a **stub of the warehouse** (`ci/trading_db_stub.sql`).
2. `dbt parse` and a full `dbt build`, models and tests included.
3. Change one daily bar and one 5-minute bar, then run `dbt build` again, incrementally.
4. **Assert that the incremental result equals a fresh full aggregation** (`ci/check_incremental.sql`).
5. Compile the dbt analyses; `ruff` on the DAG code.

Deployment (`scripts/deploy.sh`, run on the server): `git pull`, then prebuild the dbt manifest so Cosmos renders
the dbt DAGs from it instead of running `dbt ls` on every parse (about 10 s, close to the import timeout), then
re-serialize the DAGs and show any import errors.

## Design decisions

| Decision | Why |
|---|---|
| **Airflow 3.4, LocalExecutor** | A handful of nightly batch jobs doesn't need Celery or Redis. Tasks run inside the scheduler, which saves about 1 GB of RAM and two containers compared with the official compose file. |
| **Hard memory/CPU limit on every container, no swap** | The server also hosts other production apps. Airflow's total budget is 2.9 GB of RAM and 2.5 CPUs, and it cannot grow beyond that. |
| **`oom_score_adj: 500`** | If the server ever runs out of memory, the kernel kills Airflow first, not the other applications. |
| **dbt in its own virtualenv inside a custom image** | dbt and Airflow pin conflicting libraries. Cosmos is installed against the official Airflow constraints and calls dbt from `/opt/airflow/dbt_venv`, so each can be upgraded on its own. The dbt project is mounted, not baked in: a model change only needs a `git pull`. |
| **Raw layer before parsing** | Lets you re-run without new API calls, debug against the exact answer, and keep within the API's daily limits. |
| **State-driven queues instead of date-driven backfills** | `eod_history` and `m5_ticker` work out what to fetch from the current state in the database, so new companies, refreshes, backfills and re-runs after failures all go through the same code path. |
| **Least-privilege database roles** | `trading_owner` owns the schemas, loads run as `etl_writer`, dbt as `dbt_runner` (owner of `marts`), and `analyst_ro` only reads. The schema is in `ddl/baseline_schema.sql`, later changes are dated scripts next to it, run by the owner role. |
| **BRIN index on `updatetime`** | The incremental intraday models filter on it. A BRIN index takes about 1 MB, compared with about 7 GB for a B-tree on a table of 260 million rows. |
| **UI and metadata DB on `127.0.0.1`, reached through an SSH tunnel** | No new firewall port. Only someone who can already SSH into the server can reach them. |
| **No default credentials** | Every secret comes from a server-only `.env`, generated randomly by `scripts/generate-env.sh`. API keys are stored as Airflow connections. |
| **Container log rotation** | Docker logs are capped at 3 × 10 MB per container, so they can't fill the disk. |

## Repository layout

```
dags/                       DAGs (one file each); etl_common/ holds shared helpers (DB, API, alerts, assets)
dags/sql/<dag>/             SQL run by the DAGs: format checks, loads, state queries
dags/dbt/trading/           dbt project: sources, marts models, macros, generic and singular tests, analyses
ci/                         stub warehouse and the incremental-equals-full check used by GitHub Actions
ddl/                        baseline_schema.sql (raw, staging, core, marts + roles) and dated, re-runnable changes since
docker-compose.yml          Airflow stack (api-server, scheduler, dag-processor, metadata Postgres)
Dockerfile                  Airflow + Cosmos image with an isolated dbt virtualenv
scripts/                    generate-env.sh (random secrets), deploy.sh
```

## Run it

Requirements: Docker with Compose v2, about 3 GB of free RAM, and a PostgreSQL database for the trading data,
reached on the external Docker network `data-net` as host `trading-db`. That database's stack is not part of this
repository.

```bash
git clone https://github.com/acreacico/market-data-pipeline.git
cd market-data-pipeline
./scripts/generate-env.sh          # creates .env with random secrets
docker compose build               # Airflow + Cosmos + dbt image
docker compose up -d               # first start: migrates the metadata DB and creates the admin user
docker compose ps                  # all services should become "healthy"
```

Then create the Airflow connections `eodhd_api`, `trading_pg`, `trading_pg_dbt` and `telegram_alerts`. Open the
UI through an SSH tunnel:

```bash
ssh -L 8080:127.0.0.1:8080 <user>@<server>
# browse to http://localhost:8080 and log in as "admin"
# (password: grep AIRFLOW_ADMIN_PASSWORD .env on the server)
```

## Tech stack

Apache Airflow 3.4 · dbt-core 1.12 (dbt-postgres) · Astronomer Cosmos 1.16 · PostgreSQL · Python 3.13 (httpx,
psycopg 3) · Docker Compose · GitHub Actions · Ubuntu 24.04
