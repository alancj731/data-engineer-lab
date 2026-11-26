"""
DAG 2 — dbt_transform (data-aware: runs whenever raw.yellow_trips is updated)

    dbt_build  (seeds + models + tests in dependency order)
"""

import pendulum
from airflow.sdk import Asset, dag, task

RAW_TRIPS = Asset(name="clickhouse_raw_yellow_trips", uri="clickhouse://clickhouse/raw/yellow_trips")

DBT = "/opt/dbt-venv/bin/dbt"
DBT_DIR = "/opt/airflow/dbt"


@dag(
    dag_id="dbt_transform",
    description="Build dbt models in ClickHouse after new raw data lands",
    schedule=[RAW_TRIPS],
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["nyc-taxi", "dbt"],
)
def dbt_transform():

    @task.bash
    def dbt_debug() -> str:
        return f"cd {DBT_DIR} && {DBT} debug --profiles-dir ."

    @task.bash
    def dbt_build() -> str:
        return f"cd {DBT_DIR} && {DBT} build --profiles-dir ."

    dbt_debug() >> dbt_build()


dbt_transform()
