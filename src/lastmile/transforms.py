"""Raw scans to a last-mile star schema.

Grain, stated once and enforced by the gate in quality.py:

    dim_package            one row per package_id
    dim_route              one row per route_id per service day
    fct_delivery_attempt   one row per package_id + attempt_number
    fct_package_delivery   one row per package_id (the delivery outcome)
    mart_route_day         one row per route_id + service day

Every function here is a pure DataFrame -> DataFrame transform so the same code
runs on EMR Serverless and in CI on a local SparkSession.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F, types as T

SCAN_TYPES = ["INDUCT", "SORT", "LOAD", "OUT", "ATTEMPT", "RETURN"]

RAW_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("ingested_ts", T.StringType()),
    T.StructField("scan_type", T.StringType()),
    T.StructField("package_id", T.StringType()),
    T.StructField("shipment_id", T.StringType()),
    T.StructField("route_id", T.StringType()),
    T.StructField("stop_id", T.StringType()),
    T.StructField("driver_id", T.StringType()),
    T.StructField("station_code", T.StringType()),
    T.StructField("dsp_id", T.StringType()),
    T.StructField("promised_ts", T.StringType()),
    T.StructField("attempt_number", T.IntegerType()),
    T.StructField("success", T.BooleanType()),
    T.StructField("failure_reason", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("source_lsn", T.LongType()),
])


def _ts(col: str):
    return F.to_timestamp(F.col(col))


def dedupe_scans(raw: DataFrame) -> DataFrame:
    """Collapse at-least-once delivery to one row per event_id.

    The producer can re-send a record with an older ``source_lsn``; keeping the
    highest LSN per event makes the whole pipeline idempotent, which is what
    lets a partition be reprocessed without changing a single downstream number.
    """
    window = Window.partitionBy("event_id").orderBy(F.col("source_lsn").desc(), F.col("ingested_ts").desc())
    return (
        raw.withColumn("_rank", F.row_number().over(window))
           .filter(F.col("_rank") == 1)
           .drop("_rank")
           .withColumn("event_time", _ts("event_ts"))
           .withColumn("promised_time", _ts("promised_ts"))
           .withColumn("service_day", F.to_date("event_time"))
    )


def dim_package(scans: DataFrame) -> DataFrame:
    first = Window.partitionBy("package_id").orderBy("event_time")
    return (
        scans.withColumn("_r", F.row_number().over(first))
             .filter(F.col("_r") == 1)
             .select(
                 "package_id",
                 "shipment_id",
                 "station_code",
                 "dsp_id",
                 F.col("event_time").alias("first_seen_at"),
                 F.col("promised_time").alias("promised_at"),
                 F.to_date("promised_time").alias("promised_day"),
             )
    )


def dim_route(scans: DataFrame) -> DataFrame:
    return (
        scans.groupBy("route_id", "service_day")
             .agg(
                 F.first("station_code", ignorenulls=True).alias("station_code"),
                 F.first("dsp_id", ignorenulls=True).alias("dsp_id"),
                 F.countDistinct("driver_id").alias("driver_count"),
                 F.countDistinct("stop_id").alias("stop_count"),
                 F.countDistinct("package_id").alias("package_count"),
                 F.min("event_time").alias("route_start_at"),
                 F.max("event_time").alias("route_end_at"),
             )
             .withColumn("packages_per_stop",
                         F.round(F.col("package_count") / F.greatest(F.col("stop_count"), F.lit(1)), 3))
    )


def fct_delivery_attempt(scans: DataFrame) -> DataFrame:
    """One row per package_id + attempt_number.

    Late-arriving scans are handled by the LSN order, not by arrival order, so
    re-running yesterday's partition tomorrow produces the same rows.
    """
    attempts = scans.filter(F.col("scan_type") == "ATTEMPT")
    window = Window.partitionBy("package_id", "attempt_number").orderBy(F.col("source_lsn").desc())
    return (
        attempts.withColumn("_r", F.row_number().over(window))
                .filter(F.col("_r") == 1)
                .select(
                    "package_id", "shipment_id", "route_id", "stop_id", "driver_id",
                    "station_code", "dsp_id", "service_day", "attempt_number",
                    F.col("event_time").alias("attempted_at"),
                    F.col("promised_time").alias("promised_at"),
                    F.col("success").alias("delivered"),
                    F.when(F.col("success"), F.lit(None).cast("string")).otherwise(F.col("failure_reason")).alias("failure_reason"),
                    F.col("lat"), F.col("lon"),
                    (F.col("event_time") <= F.col("promised_time")).alias("within_promise"),
                    F.col("source_lsn"),
                )
    )


def fct_package_delivery(attempts: DataFrame, packages: DataFrame) -> DataFrame:
    """One row per package: the outcome a business partner actually asks about."""
    delivered = (
        attempts.filter(F.col("delivered"))
                .groupBy("package_id")
                .agg(F.min("attempted_at").alias("delivered_at"))
    )
    rollup = attempts.groupBy("package_id").agg(
        F.max("attempt_number").alias("attempt_count"),
        F.sum(F.when(~F.col("delivered"), 1).otherwise(0)).alias("failed_attempts"),
        F.first("route_id", ignorenulls=True).alias("route_id"),
        F.max("service_day").alias("service_day"),
    )
    return (
        packages.join(rollup, "package_id", "left")
                .join(delivered, "package_id", "left")
                .withColumn("is_delivered", F.col("delivered_at").isNotNull())
                .withColumn("is_on_time", F.col("delivered_at").isNotNull() & (F.col("delivered_at") <= F.col("promised_at")))
                .withColumn("minutes_late",
                            F.when(F.col("delivered_at") > F.col("promised_at"),
                                   F.round((F.col("delivered_at").cast("long") - F.col("promised_at").cast("long")) / 60.0, 1)))
                .withColumn("needs_concession", F.col("is_delivered") & ~F.col("is_on_time"))
                .select("package_id", "shipment_id", "route_id", "dsp_id", "station_code",
                        "service_day", "promised_at", "delivered_at", "attempt_count",
                        "failed_attempts", "is_delivered", "is_on_time", "minutes_late", "needs_concession")
    )


def mart_route_day(deliveries: DataFrame, routes: DataFrame) -> DataFrame:
    """The table a Last Mile ops partner reads: one row per route per day."""
    agg = (
        deliveries.groupBy("route_id", "service_day")
                  .agg(
                      F.count("*").alias("packages"),
                      F.sum(F.col("is_delivered").cast("int")).alias("delivered"),
                      F.sum(F.col("is_on_time").cast("int")).alias("on_time"),
                      F.sum("attempt_count").alias("attempts"),
                      F.sum(F.col("needs_concession").cast("int")).alias("concessions"),
                      F.round(F.avg("minutes_late"), 1).alias("avg_minutes_late"),
                  )
    )
    return (
        agg.join(routes.select("route_id", "service_day", "stop_count", "packages_per_stop", "dsp_id", "station_code"),
                 ["route_id", "service_day"], "left")
           .withColumn("on_time_delivery_rate", F.round(F.col("on_time") / F.greatest(F.col("packages"), F.lit(1)), 4))
           .withColumn("attempts_per_package", F.round(F.col("attempts") / F.greatest(F.col("packages"), F.lit(1)), 3))
           .withColumn("concession_rate", F.round(F.col("concessions") / F.greatest(F.col("packages"), F.lit(1)), 4))
           .withColumn("route_density", F.col("packages_per_stop"))
    )
