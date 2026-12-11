"""EMR Serverless entrypoint: raw scan Parquet -> Iceberg star schema.

    spark-submit job_curate.py --warehouse s3://<bucket>/curated \
        --raw s3://<bucket>/raw/scan_events --database lastmile_lake \
        --service-day 2026-12-11 --evidence s3://<bucket>/evidence

The job is safe to re-run for a service day it has already published: every
table is written with MERGE on its grain key, so a second run of the same
partition changes nothing. That is what makes late-arriving scans a non-event.
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F

from lastmile import transforms as X
from lastmile.quality import Gate

MERGE_KEYS = {
    "dim_package": ["package_id"],
    "dim_route": ["route_id", "service_day"],
    "fct_delivery_attempt": ["package_id", "attempt_number"],
    "fct_package_delivery": ["package_id"],
    "mart_route_day": ["route_id", "service_day"],
}
PARTITION_BY = {
    "dim_route": "service_day",
    "fct_delivery_attempt": "service_day",
    "fct_package_delivery": "service_day",
    "mart_route_day": "service_day",
}


def build_spark(warehouse: str) -> SparkSession:
    return (
        SparkSession.builder.appName("lastmile-curate")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.glue", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.glue.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.glue.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.glue.warehouse", warehouse)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def merge(spark: SparkSession, df: DataFrame, database: str, table: str) -> int:
    """Create-if-absent then MERGE on the table's grain key. Returns row count."""
    fq = f"glue.{database}.{table}"
    keys = MERGE_KEYS[table]
    part = PARTITION_BY.get(table)

    df = df.persist()
    count = df.count()

    try:
        exists = spark.catalog.tableExists(fq)
    except Exception:  # some catalog impls raise instead of returning False
        exists = False

    if not exists:
        writer = df.writeTo(fq).using("iceberg").tableProperty("format-version", "2")
        if part:
            writer = writer.partitionedBy(F.col(part))
        writer.create()
        df.unpersist()
        return count

    df.createOrReplaceTempView("_src")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"""
        MERGE INTO {fq} t
        USING _src s ON {on}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    df.unpersist()
    return count


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw", required=True, help="s3:// prefix holding Firehose Parquet output")
    ap.add_argument("--warehouse", required=True, help="s3:// prefix for Iceberg table data")
    ap.add_argument("--database", required=True, help="Glue database name")
    ap.add_argument("--service-day", default=str(date.today()), help="YYYY-MM-DD partition to curate")
    ap.add_argument("--evidence", default="", help="optional s3:// or local prefix for the run record")
    args = ap.parse_args()

    started = time.monotonic()
    spark = build_spark(args.warehouse)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS glue.{args.database}")

    # No explicit schema here: the Parquet written by Firehose already carries
    # the Glue table's types, and letting Spark discover dt/hr gives us
    # partition pruning. X.RAW_SCHEMA stays the contract used by the tests.
    raw = spark.read.option("basePath", args.raw).parquet(args.raw)
    if "dt" in raw.columns:
        # dt is the Firehose landing partition; pruning here is what keeps the
        # job reading one day instead of the whole lake.
        raw = raw.filter(F.col("dt") == args.service_day)
    raw_count = raw.count()

    scans = X.dedupe_scans(raw).filter(F.col("service_day") == F.lit(args.service_day).cast("date"))
    scans = scans.persist()

    packages = X.dim_package(scans)
    routes = X.dim_route(scans)
    attempts = X.fct_delivery_attempt(scans)
    deliveries = X.fct_package_delivery(attempts, packages)
    route_day = X.mart_route_day(deliveries, routes)

    gate = (
        Gate()
        .unique(packages, ["package_id"], name="dim_package_grain")
        .unique(attempts, ["package_id", "attempt_number"], name="fct_attempt_grain")
        .unique(route_day, ["route_id", "service_day"], name="mart_route_day_grain")
        .not_null(attempts, ["package_id", "route_id", "attempted_at"], name="fct_attempt_not_null")
        .referential(attempts, packages, "package_id", name="attempt_package_fk")
        .accepted_values(scans, "scan_type", X.SCAN_TYPES, name="scan_type_domain")
        .bounded(route_day, "on_time_delivery_rate", 0.0, 1.0, name="otd_rate_bounds")
    )
    report = gate.report()
    for row in report:
        print(f"[gate] {row['status']:<4} {row['check']:<26} violations={row['violations']}")
    gate.raise_for_status()  # publish happens only past this line

    written = {name: merge(spark, df, args.database, name) for name, df in (
        ("dim_package", packages),
        ("dim_route", routes),
        ("fct_delivery_attempt", attempts),
        ("fct_package_delivery", deliveries),
        ("mart_route_day", route_day),
    )}

    headline = (
        deliveries.agg(
            F.count("*").alias("packages"),
            F.round(F.avg(F.col("is_on_time").cast("double")), 4).alias("on_time_delivery_rate"),
            F.round(F.avg("attempt_count"), 3).alias("attempts_per_package"),
            F.round(F.avg(F.col("needs_concession").cast("double")), 4).alias("concession_rate"),
        ).collect()[0].asDict()
    )

    record = {
        "run_at": datetime.now(timezone.utc).isoformat(),
        "service_day": args.service_day,
        "raw_rows_read": raw_count,
        "scans_after_dedupe": scans.count(),
        "rows_written": written,
        "headline_metrics": headline,
        "quality_gate": report,
        "runtime_seconds": round(time.monotonic() - started, 1),
    }
    blob = json.dumps(record, indent=2, default=str)
    print(blob)
    if args.evidence:
        path = f"{args.evidence.rstrip('/')}/run-{args.service_day}"
        spark.createDataFrame([(blob,)], "record string").coalesce(1).write.mode("overwrite").text(path)
    scans.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
