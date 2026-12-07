# NYC Taxi Data Platform (Airflow learning project)

An end-to-end batch data pipeline built on the public **NYC Yellow Taxi trip records**
(Jan–Jun 2024, about 3M rows per month). Apache Airflow 3 orchestrates every step: it downloads
each month of data into a Google Cloud Storage data lake, cleans it with PySpark, loads it into
ClickHouse, models it with dbt, and serves the results to Power BI dashboards.

The whole stack runs locally with Docker Compose and can be moved to a GCP VM.

👉 For the full step-by-step walkthrough, see **[GUIDE.md](GUIDE.md)**.

---

## Architecture

```
NYC TLC website (monthly parquet files)
        │  download                                   ┌──────────────────────────────┐
        ▼                                             │  Airflow 3 (Docker Compose)  │
GCS bucket  raw/yellow_tripdata/month=YYYY-MM/        │  api-server · scheduler      │
        │  PySpark: clean + validate                  │  dag-processor · triggerer   │
        ▼                                             │  CeleryExecutor → 2 workers  │
GCS bucket  curated/yellow_trips/month=YYYY-MM/       │  PostgreSQL (metadata)       │
        │  ClickHouse s3() table function             │  Redis (Celery broker)       │
        ▼                                             └──────────────────────────────┘
ClickHouse  raw.yellow_trips   (partitioned by month)
        │  dbt build
        ▼
ClickHouse  analytics.*        (staging views → mart tables)
        │
        ▼
Power BI dashboards
```

## How it works

### DAG 1: `nyc_taxi_ingest` (monthly), [`dags/nyc_taxi_ingest.py`](dags/nyc_taxi_ingest.py)

Each run processes one calendar month:

1. **`resolve_month`**: picks the month to process:
   - the `month` param, if set;
   - for **scheduled** runs, the month 2 months before the data interval, because TLC publishes about 2 months late (the 1 December run loads September);
   - for **backfill and manual** runs, the data interval's own month.
2. **`wait_for_tlc_file`** (`HttpSensor`): sends a `HEAD` request every hour until NYC TLC has published
   the month's file (TLC releases data about 2 months late). It runs in `reschedule` mode, so it doesn't hold a worker slot while it waits.
3. **`upload_raw_to_gcs`**: downloads the month's parquet file from NYC TLC into the GCS `raw/` zone.
4. **`spark_transform`**: runs [`spark/transform_trips.py`](spark/transform_trips.py) with `spark-submit`
   on the `spark` queue (worker-2 only). The script cleans and validates the trips and writes them to `curated/`.
5. **`load_to_clickhouse`**: drops that month's partition in `raw.yellow_trips`, then reloads it from
   the curated parquet. When it finishes, it updates an Airflow **Asset**.

Every task is idempotent, so re-running a month overwrites it cleanly.

### DAG 2: `dbt_transform` (data-aware), [`dags/dbt_transform.py`](dags/dbt_transform.py)

This DAG is triggered automatically by the `clickhouse_raw_yellow_trips` Asset. It runs `dbt debug`,
then `dbt build`, which loads the seeds, builds the models and runs the tests in dependency order.

### dbt models ([`dbt/`](dbt/)), built in the `analytics` database

| Layer | Models | Materialization |
|---|---|---|
| Seed | `taxi_zone_lookup` (TLC zone CSV) | table |
| Staging | `stg_yellow_trips`, `stg_taxi_zones` | view |
| Marts | `dim_zones`, `fct_daily_zone_trips`, `agg_hourly_demand` | table |

Data tests are defined in the `_*.yml` files: `unique`, `not_null`, `relationships` and `accepted_values`.
There is also a custom singular test, [`tests/assert_revenue_not_negative.sql`](dbt/tests/assert_revenue_not_negative.sql).

## Tools used

| Tool | Role in this project |
|---|---|
| **Docker Compose** | Runs every service locally, or on a VM |
| **Apache Airflow 3.4** | Orchestration: scheduling, retries, backfills, Asset-triggered DAGs |
| **CeleryExecutor + Flower** | Spreads tasks over 2 workers (worker-2 also takes the heavy `spark` queue); Flower monitors them |
| **PostgreSQL 16** | Airflow metadata database |
| **Redis 7.2** | Celery message broker |
| **Google Cloud Storage** | Data lake (`raw/` and `curated/` zones), playing the role of "S3" |
| **PySpark 4.3** + GCS connector | Cleans and validates each month of trips; reads and writes `gs://` directly |
| **ClickHouse 26.8** | Analytical warehouse; reads GCS through its S3-compatible API (named collection `gcs_lake`) |
| **dbt-core + dbt-clickhouse 1.10** | SQL transformations, tests and docs (installed in its own virtualenv inside the image) |
| **clickhouse-connect** | Python client the Airflow tasks use to talk to ClickHouse |
| **Power BI** | Dashboards on the mart tables, over ClickHouse's HTTP port 8123 |
| **GCP Compute Engine VM** | Optional cloud deployment of the same stack (GUIDE.md Phase 8) |

## Repo layout

```
docker-compose.yaml   all services
Dockerfile            Airflow image + Java + PySpark + GCS connector + dbt
.env.example          template for secrets (copy to .env, never commit)
dags/                 nyc_taxi_ingest.py, dbt_transform.py, sql/ (ClickHouse DDL)
spark/                transform_trips.py (PySpark job)
dbt/                  dbt project (models, tests, seeds, profiles.yml)
clickhouse/           ClickHouse config (GCS named collection + user rights)
config/               airflow.cfg
keys/                 GCP service-account key (gitignored)
GUIDE.md              step-by-step build guide
docs/cheatsheets/     dbt and Airflow DAG quick references for this project
.github/workflows/    CI/CD: check + deploy to the GCP VM on every push to dev
```

**Cheatsheets:** [dbt](docs/cheatsheets/dbt.md) · [Airflow DAGs](docs/cheatsheets/airflow-dags.md)

## CI/CD

Every push to `dev` runs [`.github/workflows/deploy.yml`](.github/workflows/deploy.yml):

1. **`ci`**: compiles the DAGs and the Spark job, then runs `dbt parse`. If either fails, nothing is deployed.
2. **`deploy`**: logs in to GCP with **Workload Identity Federation**. GitHub's short-lived OIDC token is
   exchanged for the `github-deployer` service account, so no GCP key is stored in GitHub. It then SSHes to
   `airflow-vm` and runs `git pull --ff-only` and `docker compose up -d --build`, and lists any DAG import errors.

If the VM is stopped, the deploy step is skipped with a warning. Start the VM, then use
**Actions → CI/CD → Run workflow** to deploy.

## Quick start

1. `cp .env.example .env` and fill in the values: GCP project, bucket, HMAC key, ClickHouse and Airflow credentials.
2. Put your GCP service-account JSON key at `keys/gcp-sa.json`.
3. `docker compose up -d --build`
4. Open the UIs:
   - Airflow: http://localhost:8080
   - Flower (Celery workers): http://localhost:5555
   - ClickHouse SQL console: http://localhost:8123/play (native protocol on port 9000)
5. Unpause `nyc_taxi_ingest` and `dbt_transform` in Airflow, or trigger a single month by hand.

For setup details, backfills, Power BI and VM deployment, follow **[GUIDE.md](GUIDE.md)**.
