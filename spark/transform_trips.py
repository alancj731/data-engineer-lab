"""
PySpark job: clean one month of raw NYC yellow-taxi trips.

  reads : gs://<bucket>/raw/yellow_tripdata/month=YYYY-MM/*.parquet
  writes: gs://<bucket>/curated/yellow_trips/month=YYYY-MM/   (overwrite -> safe to re-run)

Run by Airflow via spark-submit, but you can also run it by hand inside a worker:
  docker compose exec airflow-worker-2 spark-submit /opt/airflow/spark/transform_trips.py \
      --month 2024-01 --bucket $GCS_BUCKET
"""

import argparse
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark(keyfile: str) -> SparkSession:
    return (
        SparkSession.builder.appName("transform_yellow_trips")
        # Treat all timestamps as plain wall-clock time; no timezone shifting.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        # GCS connector (jar is baked into the image) + service-account auth
        .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
        .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
        # Hadoop 3.5's core-default.xml ships fs.gs.* defaults for its *own* GCS connector,
        # e.g. fs.gs.block.size=64m and fs.gs.auth.type=COMPUTE_ENGINE. Google's gcs-connector
        # reads sizes as plain numbers and would pick up COMPUTE_ENGINE auth, so override them.
        .config("spark.hadoop.fs.gs.auth.type", "SERVICE_ACCOUNT_JSON_KEYFILE")
        .config("spark.hadoop.fs.gs.auth.service.account.json.keyfile", keyfile)
        .config("spark.hadoop.fs.gs.block.size", str(64 * 1024**2))
        .config("spark.hadoop.fs.gs.rewrite.max.chunk.size", str(512 * 1024**2))
        .config("spark.hadoop.fs.gs.outputstream.buffer.size", str(8 * 1024**2))
        .config("spark.hadoop.fs.gs.inputstream.inplace.seek.limit", str(8 * 1024**2))
        .config("spark.hadoop.fs.gs.inputstream.min.range.request.size", str(2 * 1024**2))
        .getOrCreate()
    )


def month_bounds(month: str) -> tuple[date, date]:
    year, mon = (int(x) for x in month.split("-"))
    start = date(year, mon, 1)
    end = date(year + 1, 1, 1) if mon == 12 else date(year, mon + 1, 1)
    return start, end


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True, help="YYYY-MM")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--keyfile", default="/opt/airflow/keys/gcp-sa.json")
    args = parser.parse_args()

    spark = build_spark(args.keyfile)
    src = f"gs://{args.bucket}/raw/yellow_tripdata/month={args.month}/"
    dst = f"gs://{args.bucket}/curated/yellow_trips/month={args.month}/"
    start, end = month_bounds(args.month)

    raw = spark.read.parquet(src)
    print(f"Raw rows: {raw.count():,}")

    # Column names are resolved case-insensitively, so "airport_fee" matches "Airport_fee".
    trips = raw.select(
        F.col("VendorID").cast("int").alias("vendor_id"),
        F.col("tpep_pickup_datetime").cast("timestamp").alias("pickup_at"),
        F.col("tpep_dropoff_datetime").cast("timestamp").alias("dropoff_at"),
        F.col("passenger_count").cast("int").alias("passenger_count"),
        F.col("trip_distance").cast("double").alias("trip_distance"),
        F.col("RatecodeID").cast("int").alias("ratecode_id"),
        F.col("store_and_fwd_flag").alias("store_and_fwd_flag"),
        F.col("PULocationID").cast("int").alias("pu_location_id"),
        F.col("DOLocationID").cast("int").alias("do_location_id"),
        F.col("payment_type").cast("int").alias("payment_type"),
        F.col("fare_amount").cast("double").alias("fare_amount"),
        F.col("extra").cast("double").alias("extra"),
        F.col("mta_tax").cast("double").alias("mta_tax"),
        F.col("tip_amount").cast("double").alias("tip_amount"),
        F.col("tolls_amount").cast("double").alias("tolls_amount"),
        F.col("improvement_surcharge").cast("double").alias("improvement_surcharge"),
        F.col("total_amount").cast("double").alias("total_amount"),
        F.col("congestion_surcharge").cast("double").alias("congestion_surcharge"),
        F.col("airport_fee").cast("double").alias("airport_fee"),
    )

    cleaned = (
        trips
        .withColumn(
            "trip_duration_min",
            (F.unix_timestamp("dropoff_at") - F.unix_timestamp("pickup_at")) / 60.0,
        )
        # Data-quality rules: drop rows that are obviously wrong.
        .filter((F.col("pickup_at") >= F.lit(start)) & (F.col("pickup_at") < F.lit(end)))
        .filter(F.col("trip_distance").between(0.01, 200))
        .filter(F.col("trip_duration_min").between(1, 240))
        .filter(F.col("fare_amount") >= 0)
        .filter(F.col("total_amount") >= 0)
        .withColumn("source_month", F.lit(args.month))
    )

    cleaned.coalesce(4).write.mode("overwrite").parquet(dst)
    print(f"Clean rows written to {dst}: {spark.read.parquet(dst).count():,}")
    spark.stop()


if __name__ == "__main__":
    main()
