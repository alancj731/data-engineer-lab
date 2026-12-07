"""
DAG 1 — nyc_taxi_ingest (runs monthly, one run per month of data)

    resolve_month -> wait_for_tlc_file -> upload_raw_to_gcs -> spark_transform -> load_to_clickhouse
                     (HttpSensor)                             (queue: spark)     (emits Asset)

TLC releases data ~2 months late, so scheduled runs process the month 2 months before
their data interval (backfills and manual runs process their own month).
wait_for_tlc_file then checks the file is really published before downloading it.

When load_to_clickhouse succeeds it updates the RAW_TRIPS asset, which triggers
DAG 2 (dbt_transform). Every task is idempotent: re-running a month overwrites it.
"""

import os
import tempfile
from pathlib import Path

import pendulum
import requests
from airflow.providers.http.sensors.http import HttpSensor
from airflow.sdk import Asset, Param, dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

GCS_BUCKET = os.environ["GCS_BUCKET"]
TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
SQL_DIR = Path(__file__).parent / "sql"

RAW_TRIPS = Asset(name="clickhouse_raw_yellow_trips", uri="clickhouse://clickhouse/raw/yellow_trips")

# NYC TLC publishes each month's file about 2 months late. Scheduled runs therefore
# process the month this many months before their data interval (the 2026-12-01 run
# loads 2026-09), so the file is already out when the run starts.
TLC_PUBLISH_LAG_MONTHS = 2


def months_before(year: int, month: int, lag: int) -> str:
    """Return the YYYY-MM that is `lag` months before year-month."""
    index = year * 12 + (month - 1) - lag
    return f"{index // 12:04d}-{index % 12 + 1:02d}"


@dag(
    dag_id="nyc_taxi_ingest",
    description="Download NYC taxi data -> GCS -> PySpark -> ClickHouse",
    # Data interval = one calendar month (start=1st of month, end=1st of next month)
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    # end_date=pendulum.datetime(2024, 6, 1, tz="UTC"),
    catchup=False,          # don't create runs for past months; load them with a backfill
    max_active_runs=1,     # process one month at a time (easy on RAM)
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=2)},
    params={
        "month": Param(None, type=["null", "string"], pattern=r"^\d{4}-\d{2}$",
                       description="Optional YYYY-MM override for manual runs"),
    },
    tags=["nyc-taxi", "ingest"],
)
def nyc_taxi_ingest():

    @task
    def resolve_month() -> str:
        """Which month does this run process?

        1. The 'month' param, if set.
        2. Scheduled runs: the data interval's month minus TLC_PUBLISH_LAG_MONTHS
           (the latest month TLC has already published).
        3. Backfill / manual runs: the data interval's month itself.
        """
        ctx = get_current_context()
        if ctx["params"].get("month"):
            return ctx["params"]["month"]
        start = ctx.get("data_interval_start")
        if start is None:
            raise ValueError("Manual run without a logical date: set the 'month' param, e.g. 2024-01")
        run_type = ctx["dag_run"].run_type
        if getattr(run_type, "value", run_type) == "scheduled":
            return months_before(start.year, start.month, TLC_PUBLISH_LAG_MONTHS)
        return start.strftime("%Y-%m")

    @task
    def upload_raw_to_gcs(month: str) -> str:
        """Download the month's parquet file from NYC TLC and upload it to the raw zone."""
        from airflow.providers.google.cloud.hooks.gcs import GCSHook

        object_name = f"raw/yellow_tripdata/month={month}/yellow_tripdata_{month}.parquet"
        with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
            with requests.get(TLC_URL.format(month=month), stream=True, timeout=120) as r:
                r.raise_for_status()
                for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                    tmp.write(chunk)
            tmp.flush()
            GCSHook(gcp_conn_id="google_cloud_default").upload(
                bucket_name=GCS_BUCKET, object_name=object_name, filename=tmp.name
            )
        print(f"Uploaded gs://{GCS_BUCKET}/{object_name}")
        return object_name

    @task.bash(queue="spark")  # only worker-2 listens on the "spark" queue
    def spark_transform(month: str) -> str:
        return (
            "spark-submit --master 'local[2]' --driver-memory 2g "
            f"/opt/airflow/spark/transform_trips.py --month {month} --bucket {GCS_BUCKET}"
        )

    @task(outlets=[RAW_TRIPS])
    def load_to_clickhouse(month: str) -> int:
        """Replace this month's partition in raw.yellow_trips with the curated parquet."""
        import clickhouse_connect
        from airflow.sdk import BaseHook

        conn = BaseHook.get_connection("clickhouse_default")
        client = clickhouse_connect.get_client(
            host=conn.host, port=conn.port, username=conn.login, password=conn.password
        )
        client.command("CREATE DATABASE IF NOT EXISTS raw")
        client.command((SQL_DIR / "create_raw_tables.sql").read_text())

        partition = month.replace("-", "")  # 2024-01 -> 202401 (toYYYYMM)
        client.command(f"ALTER TABLE raw.yellow_trips DROP PARTITION {partition}")
        client.command(f"""
            INSERT INTO raw.yellow_trips
            SELECT
                vendor_id, pickup_at, dropoff_at, passenger_count, trip_distance,
                ratecode_id, store_and_fwd_flag, pu_location_id, do_location_id,
                payment_type, fare_amount, extra, mta_tax, tip_amount, tolls_amount,
                improvement_surcharge, total_amount, congestion_surcharge, airport_fee,
                trip_duration_min, source_month, now()
            FROM s3(gcs_lake, filename = 'curated/yellow_trips/month={month}/*.parquet', format = 'Parquet')
        """)
        rows = client.query(
            f"SELECT count() FROM raw.yellow_trips WHERE toYYYYMM(pickup_at) = {partition}"
        ).result_rows[0][0]
        print(f"Loaded {rows:,} rows for {month}")
        if rows == 0:
            raise ValueError(f"No rows loaded for {month}")
        return rows

    month = resolve_month()

    # Wait until TLC has published this month's file (connection: AIRFLOW_CONN_TLC_HTTP).
    wait_for_tlc_file = HttpSensor(
        task_id="wait_for_tlc_file",
        http_conn_id="tlc_http",
        method="HEAD",  # only check the file exists; don't download it
        endpoint="trip-data/yellow_tripdata_{{ ti.xcom_pull(task_ids='resolve_month') }}.parquet",
        response_check=lambda response: response.status_code == 200,
        # CloudFront returns 403 (sometimes 404) for a file that isn't published yet:
        # treat it as "not ready, poke again" instead of failing the task.
        response_error_codes_allowlist=["403", "404"],
        mode="reschedule",  # free the worker slot between pokes
        poke_interval=60 * 60,  # check hourly
        timeout=60 * 60 * 24 * 3,  # give up after 3 days
        retries=0,  # a sensor timeout is final; retries would only repeat the wait
    )

    uploaded = upload_raw_to_gcs(month)
    transformed = spark_transform(month)
    month >> wait_for_tlc_file >> uploaded
    uploaded >> transformed >> load_to_clickhouse(month)


nyc_taxi_ingest()
