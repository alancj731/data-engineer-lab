# NYC Taxi Data Platform — Step-by-Step Guide

You will build this, one layer at a time:

```
Docker Compose ──► Airflow (api-server, scheduler, dag-processor, triggerer)
                   PostgreSQL (Airflow metadata)   Redis (Celery broker)
                        │
                  CeleryExecutor
                   ┌────┴────┐
               worker-1   worker-2 (also runs the "spark" queue)
                        │
          GCS bucket = our "S3" data lake  (raw/ → curated/)
                        │
                     PySpark   (clean + validate one month of trips)
                        │
                    ClickHouse (raw.yellow_trips)
                        │
                       dbt     (analytics.dim_zones, fct_daily_zone_trips, ...)
                        │
                     Power BI
```

**Data:** the public NYC Yellow Taxi trip records (about 3M rows and 50 MB per month), Jan–Jun 2024.

**Why GCS instead of S3?** You have a GCP account. Google Cloud Storage is GCP's version of S3: the same
idea (buckets and objects), and it even speaks the S3 API. ClickHouse reads it through that S3 API.

**Where it runs:** build and learn on your laptop first (Phases 0–7). Then move the same stack to a
GCP VM (Phase 8). The data lake is in GCS from day one.

Each phase ends with a ✅ check. Don't move on until the check passes.

---

## Phase 0 — Concepts (read once, 15 min)

| Term | Meaning |
|---|---|
| **DAG** | A Python file describing tasks and their order. Lives in `dags/`. |
| **Task** | One step (a Python function, a bash command...). |
| **Scheduler** | Decides *when* each task should run. |
| **Executor** | Decides *where* tasks run. `CeleryExecutor` sends them through Redis to workers. |
| **Worker** | A process that actually runs tasks. You will have two. |
| **Queue** | A label that sends tasks to certain workers. Spark tasks go to queue `spark` → worker-2 only. |
| **Data interval** | The time slice a run processes. Here, one calendar month. |
| **Catchup / backfill** | Creating runs for past intervals automatically. |
| **Connection** | Stored credentials (`google_cloud_default`, `clickhouse_default`). |
| **Asset** | A piece of data a task produces. Another DAG can be scheduled to run when it updates. |
| **Idempotent** | Re-running a task gives the same result. Every task here is idempotent. |

Project layout:

```
docker-compose.yaml   all services
Dockerfile            Airflow image + Java + PySpark + GCS connector + dbt
.env                  your secrets (copied from .env.example, never commit)
dags/                 nyc_taxi_ingest.py, dbt_transform.py, sql/
spark/                transform_trips.py (PySpark job)
dbt/                  dbt project (models, tests, seeds)
clickhouse/           ClickHouse config (GCS named collection + user rights)
keys/                 GCP service-account key (gitignored)
```

---

## Phase 1 — Set up GCP (30 min)

Your free trial gives you $300 of credit for 90 days. This project uses very little of it locally:
GCS storage for about 1 GB costs pennies. Set a budget alert anyway.

```bash
gcloud auth login
```

```bash
export PROJECT_ID=nyc-taxi-de-$RANDOM   # must be globally unique; note it down
gcloud projects create $PROJECT_ID --name="NYC Taxi DE"
gcloud config set project $PROJECT_ID
```

Link billing (free-trial billing account): **Console → Billing → Link a billing account**, or:

```bash
gcloud billing accounts list
```

```bash
gcloud billing projects link $PROJECT_ID --billing-account=XXXXXX-XXXXXX-XXXXXX
```

Set a budget alert: **Console → Billing → Budgets & alerts → Create budget** ($10, alerts at 50/90/100%).

Enable the storage API, then create the bucket (the data lake):

```bash
gcloud services enable storage.googleapis.com
```

```bash
export BUCKET=${PROJECT_ID}-nyc-taxi-lake
gcloud storage buckets create gs://$BUCKET --location=us-central1 --uniform-bucket-level-access
```

Create a **service account**. This is the identity your pipeline uses, so it doesn't use your personal login:

```bash
gcloud iam service-accounts create airflow-pipeline --display-name="Airflow pipeline"
export SA=airflow-pipeline@${PROJECT_ID}.iam.gserviceaccount.com
gcloud storage buckets add-iam-policy-binding gs://$BUCKET --member=serviceAccount:$SA --role=roles/storage.objectAdmin
```

Create two credentials for it:

```bash
# 1) JSON key: used by Airflow (GCSHook) and Spark (GCS connector)
gcloud iam service-accounts keys create keys/gcp-sa.json --iam-account=$SA
```

```bash
# 2) HMAC key: used by ClickHouse to read GCS through the S3-compatible API
gcloud storage hmac create $SA
```

The HMAC command prints an `accessId` and a `secret`. **The secret is only shown once.**

✅ `gcloud storage ls gs://$BUCKET` runs without an error, and `keys/gcp-sa.json` exists.

> **If key creation fails with `iam.disableServiceAccountKeyCreation`:** newer GCP accounts come with an
> organization whose "secure by default" policies block key files. As the org's admin, you can lift it for this project only:
>
> ```bash
> ORG_ID=$(gcloud projects get-ancestors $PROJECT_ID --format="value(id)" | tail -1)
> gcloud organizations add-iam-policy-binding $ORG_ID \
>   --member="user:$(gcloud config get-value account)" --role=roles/orgpolicy.policyAdmin
> gcloud resource-manager org-policies disable-enforce iam.disableServiceAccountKeyCreation --project=$PROJECT_ID
> ```
>
> Wait 1–2 minutes, create the key again, then turn the policy back on (your existing key keeps working):
>
> ```bash
> gcloud resource-manager org-policies enable-enforce iam.disableServiceAccountKeyCreation --project=$PROJECT_ID
> ```

---

## Phase 2 — Configure the project (10 min)

```bash
cp .env.example .env
```

Fill in `.env`:

- `AIRFLOW_UID` → output of `id -u`
- `FERNET_KEY` → `python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"`
- `AIRFLOW__API_AUTH__JWT_SECRET` → `python3 -c "import secrets; print(secrets.token_urlsafe(32))"`
- `GCP_PROJECT_ID`, `GCS_BUCKET` → from Phase 1
- `GCS_HMAC_KEY`, `GCS_HMAC_SECRET` → the HMAC accessId and secret
- `CLICKHOUSE_PASSWORD` → anything strong

Download the taxi-zone lookup table. It becomes a dbt **seed** (a small CSV dbt loads as a table):

```bash
curl -fsSL -o dbt/seeds/taxi_zone_lookup.csv https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
```

✅ `docker compose config --quiet` prints nothing (no errors).

---

## Phase 3 — Start the platform (20 min, mostly waiting)

**Learn first:** open [docker-compose.yaml](docker-compose.yaml) and find each box from the diagram:
`postgres`, `redis`, `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-worker-1`,
`airflow-worker-2`, `clickhouse`. Note the `x-airflow-common` anchor. Every Airflow service shares it.

```bash
docker compose build          # first build takes about 5–10 min (Java, PySpark, dbt)
```

```bash
docker compose up airflow-init   # creates the metadata DB and the admin user, then exits
```

```bash
docker compose up -d
```

```bash
docker compose ps             # wait until everything is "healthy"
```

Open http://localhost:8080 (log in as `airflow` / `airflow`, or whatever you set in `.env`).
You should see two paused DAGs: `nyc_taxi_ingest` and `dbt_transform`.

Look at the Celery workers in Flower:

```bash
docker compose --profile flower up -d flower
```

Open http://localhost:5555. You should see `celery@worker-1` and `celery@worker-2`, and which queues each one consumes.

✅ Both DAGs show up with no import errors. Flower shows 2 workers.

> **RAM:** the whole stack needs about 6–8 GB. If it gets slow, stop Flower and close other apps.

---

## Phase 4 — Run one month by hand (45 min)

**Learn first:** read [dags/nyc_taxi_ingest.py](dags/nyc_taxi_ingest.py) from top to bottom. Notice:
- `@task` (TaskFlow API): return values pass between tasks automatically (XCom)
- `@task.bash(queue="spark")`: this task can only run on worker-2
- `CronDataIntervalTimetable`: one run = one month
- `outlets=[RAW_TRIPS]`: finishing this task "updates" an Asset

Run it:

1. Unpause `dbt_transform` (so the ingest can trigger it later through the Asset).
2. In the UI, click `nyc_taxi_ingest` → **Trigger**, and set the param `month` = `2024-01`.
3. Unpause `nyc_taxi_ingest`. Your run starts within a few seconds. (The scheduler also adds a run for
   the latest month, which TLC hasn't published yet; mark it failed.)
4. Watch the **Grid** view. Click each task → **Logs**.
5. In the `spark_transform` log, find "Raw rows" and "Clean rows". How many rows did cleaning drop?

Check each layer yourself:

```bash
gcloud storage ls -r gs://$BUCKET/      # raw/ and curated/ files
```

```bash
docker compose exec clickhouse clickhouse-client --user analytics --password 'YOUR_PASSWORD' \
  --query "SELECT source_month, count(), round(sum(total_amount)) FROM raw.yellow_trips GROUP BY 1"
```

✅ ClickHouse shows about 2.9M rows for `2024-01`. The `dbt_transform` DAG was triggered by the Asset
(it may fail until Phase 6, which is fine).

**Experiments (this is where you learn):**
- Trigger `2024-01` again. The row count stays the same. Why? (Look at `DROP PARTITION`.) That is idempotency.
- Break something on purpose, e.g. `month` = `2030-01`. Watch the retries and the failure, then read the log.
- Run a Spark job by hand:
  `docker compose exec airflow-worker-2 bash -c 'spark-submit /opt/airflow/spark/transform_trips.py --month 2024-01 --bucket $GCS_BUCKET'`

---

## Phase 5 — Backfill the other months (20 min)

Create one run per month for Feb–Jun 2024. `max_active_runs=1` runs them one at a time.

```bash
docker compose exec airflow-scheduler airflow backfill create --dag-id nyc_taxi_ingest \
  --from-date 2024-02-01 --to-date 2024-06-01
```

Or in the UI (with the timezone set to UTC in the user menu): `nyc_taxi_ingest` → **Trigger** →
**Backfill**, From `Feb 01, 2024`, To `Jun 01, 2024`, leave `month` empty. It should say
"5 runs will be triggered".

Watch in Flower: `spark_transform` only ever runs on worker-2, and the other tasks spread across both workers.

✅ `SELECT source_month, count() FROM raw.yellow_trips GROUP BY 1 ORDER BY 1` shows 6 months.

**Experiment:** change worker-2's `--concurrency` or remove the `spark` queue from it.
What happens to `spark_transform`? (It waits forever in "queued": no worker listens to that queue.)

---

## Phase 6 — dbt models (45 min)

**Learn first:** open [dbt/](dbt/):
- `models/staging/`: light cleanup, renaming, decoding codes (views)
- `models/marts/`: business tables for BI (tables)
- `_*.yml` files: documentation + **tests** (unique, not_null, accepted_values, relationships)
- `seeds/taxi_zone_lookup.csv`: a reference table loaded by `dbt seed`

Run dbt by hand first (it's faster to learn than going through Airflow):

```bash
docker compose exec airflow-worker-1 bash
```

Then, inside the container:

```bash
cd /opt/airflow/dbt
/opt/dbt-venv/bin/dbt debug --profiles-dir .      # connection OK?
/opt/dbt-venv/bin/dbt build --profiles-dir .      # seed + run + test
/opt/dbt-venv/bin/dbt docs generate --profiles-dir .
```

Then trigger the `dbt_transform` DAG in the UI (or let the next ingest run trigger it through the Asset).

✅ `SELECT * FROM analytics.fct_daily_zone_trips ORDER BY trips DESC LIMIT 10` returns rows, and all dbt tests pass.

**Experiments:**
- Add a model `marts/agg_payment_methods.sql` (trips and revenue per payment method per month).
- Add a test that `avg_duration_min` is between 1 and 240.
- Look at the Asset graph in the Airflow UI (**Assets** menu).

---

## Phase 7 — Power BI (30 min)

Power BI Desktop runs **only on Windows**. You're on Fedora, so pick one:
- a Windows PC/laptop on the same network (use your Fedora machine's IP instead of `localhost`), or
- a Windows VM (VirtualBox/GNOME Boxes), or
- on Linux, use **Apache Superset** or **Metabase** instead. Same idea, and they connect to ClickHouse natively.

On Windows:
1. Install the **ClickHouse ODBC driver** (github.com/ClickHouse/clickhouse-odbc, releases page).
2. In Power BI Desktop: **Get Data → ClickHouse** (the ClickHouse connector). Server = your host, port `8123`,
   database `analytics`, user/password from `.env`. Choose **DirectQuery** or **Import**.
3. Load `fct_daily_zone_trips`, `dim_zones`, `agg_hourly_demand`.
4. Build a report:
   - Line chart: `trips` by `pickup_date`
   - Bar chart: `revenue` by `pickup_borough`
   - Matrix heatmap: `agg_hourly_demand` (rows = weekday, columns = hour, values = avg trips)
   - Card visuals: total trips, total revenue, avg tip %

✅ A dashboard built from ClickHouse data.

---

## Phase 8 — Move it to a GCP VM (1 hour)

Your laptop proved it works. Now run the same `docker compose` on Compute Engine.

> The *always-free* `e2-micro` (1 GB RAM) is far too small. Use trial credit on an `e2-highmem-4`
> (4 vCPU / 32 GB, about $0.18/hour). **Stop the VM when you're not using it.** A stopped VM costs only its disk
> (about $13/month for 128 GB).

```bash
gcloud services enable compute.googleapis.com
```

```bash
gcloud compute instances create airflow-vm \
  --zone=us-central1-a --machine-type=e2-highmem-4 \
  --image-family=debian-13 --image-project=debian-cloud \
  --boot-disk-size=128GB
```

```bash
gcloud compute ssh airflow-vm --zone=us-central1-a
```

On the VM:

```bash
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker $USER && exit      # log out and back in so the group applies
```

Copy the project to the VM. A git repo is best: push to a **private** GitHub repo (`.env` and `keys/` are gitignored)
and clone it on the VM. Copy the secrets separately:

```bash
gcloud compute scp .env keys/gcp-sa.json airflow-vm:~/ --zone=us-central1-a
```

On the VM, put `.env` in the project folder and the key in `keys/`, set `AIRFLOW_UID` to `id -u`,
and run Phase 3's commands again.

**Reach the UIs safely through an SSH tunnel** (don't open ports 8080/8123 to the internet):

```bash
gcloud compute ssh airflow-vm --zone=us-central1-a -- -L 8080:localhost:8080 -L 8123:localhost:8123 -L 5555:localhost:5555
```

Now http://localhost:8080 on your laptop is Airflow on the VM.

For Power BI against the VM, either keep that tunnel open on the Windows machine, or add a firewall rule
for port 8123 that allows **only your IP**:

```bash
gcloud compute firewall-rules create allow-clickhouse-myip --allow=tcp:8123 --source-ranges=$(curl -4 -s ifconfig.me)/32
```

Stop and start the VM:

```bash
gcloud compute instances stop airflow-vm --zone=us-central1-a
```

```bash
gcloud compute instances start airflow-vm --zone=us-central1-a
```

✅ The DAGs run on the VM, and Power BI shows data from the VM's ClickHouse.

---

## Phase 9 — Level up (pick any)

- **Extend the data:** backfill 2025 months (Phase 5 with new dates), or add green taxis as a second DAG.
- **Sensors:** add an `HttpSensor` that waits until the month's file exists before downloading.
- **Alerts:** an `on_failure_callback` that posts to a Discord/Slack webhook.
- **Incremental dbt:** make a `fct_trips` model `materialized='incremental'` partitioned by month.
- **Cosmos:** use `astronomer-cosmos` to show every dbt model as its own Airflow task.
- **Spark cluster:** replace `local[2]` with a `spark-master` + `spark-worker` in Compose.
- **No key files on the VM:** attach the service account to the VM and use its built-in credentials.
- **CI/CD:** ✅ done. [`.github/workflows/deploy.yml`](.github/workflows/deploy.yml) runs `py_compile` and
  `dbt parse` on every push to `dev`, then deploys to the VM (see README "CI/CD").

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| DAG doesn't appear | `docker compose logs airflow-dag-processor`, or UI → **Import errors** |
| Task stuck in "queued" | No worker on that queue: `docker compose ps`, check Flower |
| `Permission denied` in `logs/` | `AIRFLOW_UID` in `.env` must equal `id -u`; then `docker compose up airflow-init` |
| Spark `403` / `401` on gs:// | The service account lacks `storage.objectAdmin` on the bucket, or `keys/gcp-sa.json` is missing |
| ClickHouse `Access Denied` / `403` reading s3 | Wrong `GCS_HMAC_KEY/SECRET` in `.env`; recreate the container: `docker compose up -d clickhouse` |
| Spark `OutOfMemoryError` | Lower `--driver-memory` or give Docker more RAM |
| Bind-mount errors on Fedora (SELinux) | Add `:z` to the volume lines in `docker-compose.yaml` |
| Reset everything | `docker compose down -v` (deletes the Postgres and ClickHouse data) |
