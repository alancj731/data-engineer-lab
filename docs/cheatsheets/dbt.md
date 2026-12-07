# dbt cheatsheet (this project)

Versions: **dbt-core 1.12** + **dbt-clickhouse 1.10**. Project: [`dbt/`](../../dbt/). Full docs: <https://docs.getdbt.com>

---

## 1. Running dbt here

dbt is installed only **inside the Airflow image**, in its own virtualenv. Run it in a worker container:

```bash
docker compose exec airflow-worker-1 bash -c "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt build --profiles-dir ."
```

A shell alias saves typing (add to `~/.bashrc`, run from the repo folder):

```bash
alias dbtx='docker compose exec airflow-worker-1 /opt/dbt-venv/bin/dbt --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt'
dbtx build -s marts
```

`./dbt` is mounted into the containers, so files dbt writes (`target/`, `logs/`) show up in your repo folder.

---

## 2. Commands

| Command | What it does |
|---|---|
| `dbt debug` | Checks config + the ClickHouse connection |
| `dbt parse` | Reads the project and reports errors, without touching the database (used in CI) |
| `dbt seed` | Loads CSVs from `seeds/` into tables |
| `dbt run` | Builds models (creates views/tables) |
| `dbt test` | Runs data tests |
| `dbt build` | **seed + run + test (+ snapshot)** in dependency order, testing each model right after it's built |
| `dbt compile` | Writes the final SQL to `target/compiled/` without running it |
| `dbt show -s my_model` | Runs a model's query and prints a preview (`--limit 20`) |
| `dbt show --inline "select 1"` | Runs ad-hoc SQL (Jinja allowed) |
| `dbt ls -s marts` | Lists what a selector matches (also `dbt list`) |
| `dbt retry` | Re-runs only what failed in the previous command |
| `dbt clean` | Deletes `clean-targets` (default: `target/`) |
| `dbt deps` | Installs packages from `packages.yml` |
| `dbt docs generate` | Builds the docs site into `target/` |
| `dbt docs serve --port 8001` | Serves the docs (the port must be published from the container to open it in a browser) |

Useful flags: `--full-refresh` (rebuild incremental models from scratch), `--fail-fast`, `--threads 4`,
`--vars '{"key": "value"}'`, `--target prod`, `--empty` (build with 0 rows: a fast schema check).

---

## 3. Selecting what to run (`-s` / `--select`)

| Selector | Matches |
|---|---|
| `-s fct_daily_zone_trips` | One model |
| `-s +fct_daily_zone_trips` | The model **and everything upstream** (parents) |
| `-s fct_daily_zone_trips+` | The model **and everything downstream** (children) |
| `-s +model+` | Both directions |
| `-s @dim_zones` | The model, its children, and all parents of those children |
| `-s marts` / `-s path:models/marts` | Every model in a folder |
| `-s tag:daily` | Models with `tags: ['daily']` |
| `-s resource_type:seed` | Only seeds (also `model`, `test`, `source`, …) |
| `-s source:raw+` | Everything built from the `raw` source |
| `-s state:modified+ --state path/` | Changed models + downstream (needs a saved `manifest.json`) |
| `-s a b` | a **or** b (space = union) |
| `-s "marts,tag:daily"` | marts **and** tagged daily (comma = intersection) |
| `--exclude stg_taxi_zones` | Remove from the selection |

---

## 4. Jinja you'll use

```sql
select * from {{ ref('stg_yellow_trips') }}          -- another model/seed (builds the dependency graph)
select * from {{ source('raw', 'yellow_trips') }}    -- a table dbt doesn't build (declared in _sources.yml)

{{ config(materialized='table', order_by='(pickup_date, pu_location_id)') }}   -- per-model config

where pickup_date >= '{{ var("start_date", "2024-01-01") }}'   -- --vars '{"start_date": "2024-03-01"}'
'{{ env_var("CLICKHOUSE_USER") }}'                              -- environment variable (profiles.yml uses this)

{% if is_incremental() %}                             -- true only on incremental re-runs
  where pickup_at > (select max(pickup_at) from {{ this }})    -- {{ this }} = the model's own table
{% endif %}
```

Never hard-code `analytics.some_table`: use `ref()` / `source()` so dbt knows the build order.

---

## 5. Materializations

| Materialization | Creates | Use for | This project |
|---|---|---|---|
| `view` | A saved query, re-run on every read | Light cleanup read by other models | `models/staging/` |
| `table` | A stored table, rebuilt every run | Marts queried by BI tools; heavy queries | `models/marts/` |
| `incremental` | A table where each run adds only new rows | Large facts where a full rebuild is slow | not yet |
| `ephemeral` | Nothing: inlined as a CTE into the models that use it | Small reusable steps | not used |
| `seed` | Table loaded from a CSV | Small static lookups | `taxi_zone_lookup` |

**Where config comes from** (most specific wins):
`{{ config() }}` in the .sql file → `config:` in the model's .yml → folder in `dbt_project.yml` (`+materialized`) → default (`view`).

Check what was built in ClickHouse: `SELECT name, engine FROM system.tables WHERE database = 'analytics'`
(`View` = view, `MergeTree` = table).

---

## 6. ClickHouse-specific config

```sql
{{ config(
    materialized='incremental',
    engine='MergeTree()',                 -- default MergeTree; ReplacingMergeTree(ver) to dedupe
    order_by='(pickup_date, pu_location_id)',   -- ClickHouse sort key (required for MergeTree)
    partition_by='toYYYYMM(pickup_date)',       -- one partition per month
    incremental_strategy='delete+insert',       -- also: append, insert_overwrite (replace partitions)
    unique_key='trip_id'
) }}

select ...
from {{ ref('stg_yellow_trips') }}
{% if is_incremental() %}
where pickup_date > (select max(pickup_date) from {{ this }})
{% endif %}
```

`dbt build -s my_model --full-refresh` drops it and rebuilds from scratch.

---

## 7. Tests

**Generic tests** go in a model's `.yml` (this project: `_staging.yml`, `_marts.yml`):

```yaml
models:
  - name: fct_daily_zone_trips
    columns:
      - name: pu_location_id
        data_tests:
          - not_null
          - relationships:                 # foreign key check
              arguments:                   # dbt ≥1.10 style: test arguments under `arguments:`
                to: ref('dim_zones')
                field: location_id
      - name: payment_method
        data_tests:
          - accepted_values:
              arguments:
                values: ['Credit card', 'Cash', 'No charge', 'Dispute', 'Other']
              config:
                severity: warn             # report but don't fail the build
```

Built-in: `unique`, `not_null`, `accepted_values`, `relationships`.

**Singular tests** are `.sql` files in `tests/` that return the **bad rows**. 0 rows means the test passes.
Example: [`tests/assert_revenue_not_negative.sql`](../../dbt/tests/assert_revenue_not_negative.sql).

| Command | |
|---|---|
| `dbt test -s fct_daily_zone_trips` | Tests for one model |
| `dbt test -s test_type:singular` | Only singular tests (`test_type:generic` for the others) |
| `dbt test --store-failures` | Saves failing rows to a table so you can query them |

---

## 8. Project files

| File | Holds |
|---|---|
| `dbt_project.yml` | Project name, folder paths, folder-level config (`+materialized`), seed column types |
| `profiles.yml` | Connection: ClickHouse host/port/user, target schema `analytics` |
| `models/staging/_sources.yml` | Tables dbt reads but doesn't build (`raw.yellow_trips`) |
| `models/**/_*.yml` | Descriptions + tests for models (optional; the .sql files define the models) |
| `models/**/*.sql` | One model per file; **file name = table/view name** |
| `seeds/*.csv` | Static data loaded by `dbt seed` |
| `tests/*.sql` | Singular tests |
| `target/` | Generated: compiled SQL, run results, manifest, docs (safe to delete) |
| `logs/dbt.log` | Detailed log of every run |

---

## 9. Debugging

| Problem | Look at |
|---|---|
| "What SQL did dbt run?" | `target/compiled/nyc_taxi/models/...` (the select) and `target/run/...` (the full CREATE/INSERT) |
| Model fails with a SQL error | Copy the compiled SQL into the ClickHouse console (`http://localhost:8123/play`) and fix it there |
| Preview a model without building it | `dbt show -s my_model --limit 10` |
| Test fails | `dbt test -s my_model --store-failures`, then query the failures table it reports |
| `Env var required but not provided` | `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` not set in the container (check `.env`) |
| `Could not find profile named 'nyc_taxi'` | You forgot `--profiles-dir .` (or ran outside `/opt/airflow/dbt`) |
| Model appears in yml but "not found" | The yml `name:` must match the `.sql` file name exactly |
| Stale/orphan objects in ClickHouse | dbt never drops models you deleted: `DROP` them by hand, then `dbt clean` |
