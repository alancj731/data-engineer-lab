# Airflow DAG cheatsheet (this project)

Version: **Airflow 3.4** (Task SDK: import from `airflow.sdk`). DAGs: [`dags/`](../../dags/).
Full docs: <https://airflow.apache.org/docs/apache-airflow/stable/>

---

## 1. Running the CLI here

```bash
docker compose exec airflow-scheduler airflow <command>
alias af='docker compose exec airflow-scheduler airflow'    # then: af dags list
```

UI: <http://localhost:8080> (on the VM: SSH tunnel, see the README).
Flower (Celery workers): <http://localhost:5555>.

---

## 2. DAG skeleton (TaskFlow)

```python
import pendulum
from airflow.sdk import Asset, Param, dag, task, get_current_context

@dag(
    dag_id="my_dag",
    schedule="0 6 * * *",                       # see §3
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,                              # True = create runs for every missed interval
    max_active_runs=1,                          # runs of THIS dag allowed at once
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=2)},
    params={"month": Param(None, type=["null", "string"])},   # form fields on "Trigger"
    tags=["example"],
)
def my_dag():

    @task
    def extract() -> str:
        return "data"                           # return value = XCom

    @task
    def load(data: str):                        # passing it in = XCom pull + dependency
        print(data)

    load(extract())

my_dag()                                        # don't forget: registers the DAG
```

The file must be in `dags/`. The dag-processor finds **new** files within 5 min (`refresh_interval=300`) and re-reads
**edited** files every 30 s. Force it now with `af dags reserialize`. Check for errors with `af dags list-import-errors`.

---

## 3. Schedules

| `schedule=` | Runs |
|---|---|
| `None` | Only when triggered by hand / API |
| `"@daily"`, `"@hourly"`, `"@weekly"`, `"@monthly"` | Presets |
| `"0 6 * * *"` | Cron string. In Airflow 3 this runs **at** 06:00 (`CronTriggerTimetable`, no data interval) |
| `CronDataIntervalTimetable("0 0 1 * *", timezone="UTC")` | Runs at the **end** of each interval, with `data_interval_start/end` set. `nyc_taxi_ingest` uses this: the Feb 1 run processes January |
| `[my_asset]` | When `my_asset` is updated (see §7) |
| `pendulum.duration(hours=6)` | Every 6 hours |

Cron fields: `minute hour day-of-month month day-of-week` → <https://crontab.guru>

---

## 4. Tasks

```python
@task                                   # Python function
@task(queue="spark", retries=0)         # per-task settings (queue = which workers run it)
@task.bash                              # return a shell command string
@task.sensor(poke_interval=300, timeout=3600, mode="reschedule")   # return True when ready
@task(outlets=[my_asset])               # marks the asset updated on success
@task(trigger_rule="all_done")          # see §5
```

Classic operators still work, e.g. `HttpSensor(task_id=..., ...)` from `airflow.providers.http.sensors.http`.

**Inside a task:**

```python
ctx = get_current_context()
ctx["params"]["month"]             # trigger form / --conf values
ctx["data_interval_start"]         # pendulum datetime (None for runs without a logical date)
ctx["dag_run"].run_type            # "scheduled", "manual", "backfill", "asset_triggered"
ctx["ti"].xcom_pull(task_ids="resolve_month")
```

**Templates** (in operator args like `endpoint=`, `bash_command=`):
`{{ ds }}` (YYYY-MM-DD), `{{ data_interval_start }}`, `{{ params.month }}`, `{{ ti.xcom_pull(task_ids='x') }}`.

---

## 5. Dependencies and trigger rules

```python
a >> b >> c              # a then b then c
a >> [b, c] >> d         # b and c in parallel, d after both
from airflow.sdk import chain
chain(a, [b, c], d)      # same as above
```

A task starts when its upstream tasks are done **and** its `trigger_rule` is met:

| `trigger_rule` | Runs when upstream… |
|---|---|
| `all_success` (default) | all succeeded |
| `all_done` | all finished, any state (cleanup tasks) |
| `all_failed` / `one_failed` | all / any failed (alert tasks) |
| `one_success` | at least one succeeded |
| `none_failed` | none failed (skips are OK) |
| `none_failed_min_one_success` | none failed and at least one succeeded (after branches) |
| `always` | regardless of upstream |

---

## 6. Sensors

| Setting | Meaning |
|---|---|
| `mode="poke"` | Keeps a worker slot the whole time. OK for short waits |
| `mode="reschedule"` | Frees the worker between checks (state `up_for_reschedule`). Use for long waits |
| `poke_interval` | Seconds between checks |
| `timeout` | Give up after this many seconds → task **failed** |
| `soft_fail=True` | On timeout → **skipped** instead of failed |

The run **stays active** while its sensor waits, so it still counts toward `max_active_runs`.

Example (from `nyc_taxi_ingest`):

```python
HttpSensor(
    task_id="wait_for_tlc_file", http_conn_id="tlc_http", method="HEAD",
    endpoint="trip-data/yellow_tripdata_{{ ti.xcom_pull(task_ids='resolve_month') }}.parquet",
    response_check=lambda r: r.status_code == 200,
    response_error_codes_allowlist=["403", "404"],   # not published yet → poke again
    mode="reschedule", poke_interval=3600, timeout=3 * 24 * 3600, retries=0,
)
```

---

## 7. Assets (data-aware scheduling)

```python
RAW_TRIPS = Asset(name="clickhouse_raw_yellow_trips", uri="clickhouse://clickhouse/raw/yellow_trips")

@task(outlets=[RAW_TRIPS])          # producer DAG: success → asset event
def load_to_clickhouse(): ...

@dag(schedule=[RAW_TRIPS], ...)     # consumer DAG: runs after each asset event
def dbt_transform(): ...
```

- The `Asset` definition (name + uri) must match in both files. The uri is only an ID; Airflow never connects to it.
- `schedule=[a, b]` waits for **both**. Use `a | b` for either.
- Several events can be combined into one consumer run.

---

## 8. Connections and variables

```yaml
# docker-compose.yaml: connection from an env var  AIRFLOW_CONN_<CONN_ID upper-case>
AIRFLOW_CONN_TLC_HTTP: '{"conn_type": "http", "host": "https://d37ci6vzurychx.cloudfront.net"}'
```

```python
from airflow.sdk import BaseHook, Variable
conn = BaseHook.get_connection("clickhouse_default")   # conn.host, .port, .login, .password, .extra
Variable.get("my_var", default=None)                   # env var form: AIRFLOW_VAR_MY_VAR
```

After changing env vars in `docker-compose.yaml`, run `docker compose up -d` to **recreate** the containers.
Check with `af connections get tlc_http`.

---

## 9. CLI

| Command | What it does |
|---|---|
| `af dags list` | All DAGs + paused state |
| `af dags list-import-errors` | Why a DAG doesn't show up |
| `af dags trigger nyc_taxi_ingest --conf '{"month": "2024-03"}'` | Manual run with params |
| `af dags pause nyc_taxi_ingest` / `unpause` | Stop / resume **scheduling** (doesn't stop active runs) |
| `af dags list-runs nyc_taxi_ingest` | Recent runs and states |
| `af dags next-execution nyc_taxi_ingest` | When the next scheduled run fires |
| `af dags test nyc_taxi_ingest 2024-02-01` | Run the whole DAG once in one process (no scheduler; for debugging) |
| `af tasks test nyc_taxi_ingest resolve_month 2024-02-01` | Run one task, without saving state |
| `af tasks states-for-dag-run nyc_taxi_ingest <run_id>` | Task states in a run |
| `af tasks clear nyc_taxi_ingest -t wait_for_tlc_file --downstream` | Re-run tasks (asks to confirm) |
| `af backfill create --dag-id nyc_taxi_ingest --from-date 2024-01-01 --to-date 2024-06-30` | Create runs for past intervals |
| ↳ `--reprocess-behavior failed` / `completed`, `--max-active-runs 2`, `--dry-run` | Re-run failed or all; parallelism; preview |
| `af connections get tlc_http` | Show a connection |

---

## 10. UI actions

| Goal | Do this |
|---|---|
| Re-run a failed run | Run → **Clear** → "Only failed tasks" |
| Re-run from one task on | Task → **Clear** + tick **Downstream** |
| Skip a step | Task → **Mark as success** (downstream continues) |
| Kill an active run | Run → **Mark as failed** (running tasks are stopped), or **Delete** |
| Stop new scheduled runs | **Pause** toggle (active runs keep going) |
| Run with params | **Trigger** (▶) → fill the param form |

**Queued run never starts?** Another run of the same DAG is active and `max_active_runs` is reached,
or the DAG is paused. Check `af dags list-runs <dag>`.

---

## 11. Task states

| State | Meaning |
|---|---|
| *no status* | Not reached yet |
| `scheduled` → `queued` → `running` | Waiting for its dependencies → waiting for a worker → executing |
| `success` / `failed` | Done |
| `up_for_retry` | Failed, will retry after `retry_delay` |
| `up_for_reschedule` | Sensor in reschedule mode, waiting for the next poke |
| `deferred` | Waiting in the triggerer (deferrable operators) |
| `upstream_failed` | Not run because an upstream task failed |
| `skipped` | Not run on purpose (branching, soft_fail, …) |

---

## 12. Gotchas seen in this project

| Symptom | Cause / fix |
|---|---|
| Workers / API server stuck in `Created` | Port 8080 used by another container. Stop it, or map Airflow to `8081:8080` |
| `The conn_id 'x' isn't defined` | New `AIRFLOW_CONN_*` env var but containers not recreated → `docker compose up -d` |
| Manual run stuck in **Queued** | A sensor in another run is waiting and `max_active_runs=1` |
| Scheduled run's sensor never succeeds | Data not published yet (TLC is ~2 months late) → `resolve_month` uses a 2-month lag for scheduled runs |
| DAG change not visible | Wait for the dag-processor (~30 s) and check `list-import-errors`. On the VM, push to `dev` (CI/CD deploys) |
