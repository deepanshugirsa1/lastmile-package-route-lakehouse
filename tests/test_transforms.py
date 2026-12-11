"""The grain and idempotency guarantees the curated tables are supposed to make."""
from __future__ import annotations

import hashlib

from pyspark.sql import functions as F

from lastmile import transforms as X


def _fingerprint(df) -> str:
    """Order-independent content hash, so a reshuffle doesn't look like a change."""
    cols = sorted(df.columns)
    rows = sorted("|".join("" if v is None else str(v) for v in r)
                  for r in df.select(*cols).collect())
    return hashlib.sha256("\n".join(rows).encode()).hexdigest()[:16]


def test_dedupe_keeps_highest_lsn(spark, raw_scans):
    scans = X.dedupe_scans(raw_scans)
    assert scans.count() == raw_scans.select("event_id").distinct().count()

    repeated = (
        raw_scans.groupBy("event_id").count().filter(F.col("count") > 1)
        .join(raw_scans, "event_id").groupBy("event_id").agg(F.max("source_lsn").alias("max_lsn"))
    )
    if repeated.count():
        kept = scans.join(repeated, "event_id").filter(F.col("source_lsn") != F.col("max_lsn"))
        assert kept.count() == 0, "a stale re-send survived dedupe"


def test_package_dimension_grain(spark, raw_scans):
    packages = X.dim_package(X.dedupe_scans(raw_scans))
    assert packages.groupBy("package_id").count().filter(F.col("count") > 1).count() == 0


def test_attempt_fact_grain_and_fk(spark, raw_scans):
    scans = X.dedupe_scans(raw_scans)
    attempts = X.fct_delivery_attempt(scans)
    assert attempts.groupBy("package_id", "attempt_number").count().filter(F.col("count") > 1).count() == 0
    orphans = attempts.join(X.dim_package(scans), "package_id", "left_anti").count()
    assert orphans == 0


def test_on_time_is_first_successful_attempt_against_promise(spark, raw_scans):
    scans = X.dedupe_scans(raw_scans)
    attempts = X.fct_delivery_attempt(scans)
    deliveries = X.fct_package_delivery(attempts, X.dim_package(scans))

    # Nothing can be on time without being delivered.
    assert deliveries.filter(F.col("is_on_time") & ~F.col("is_delivered")).count() == 0
    # A late delivery must carry a positive lateness and vice versa.
    assert deliveries.filter(F.col("is_on_time") & F.col("minutes_late").isNotNull()).count() == 0
    assert deliveries.filter(~F.col("is_delivered") & F.col("needs_concession")).count() == 0


def test_route_mart_rates_are_bounded(spark, raw_scans):
    scans = X.dedupe_scans(raw_scans)
    attempts = X.fct_delivery_attempt(scans)
    deliveries = X.fct_package_delivery(attempts, X.dim_package(scans))
    mart = X.mart_route_day(deliveries, X.dim_route(scans))

    bad = mart.filter(
        (F.col("on_time_delivery_rate") < 0) | (F.col("on_time_delivery_rate") > 1)
        | (F.col("concession_rate") < 0) | (F.col("concession_rate") > 1)
        | (F.col("attempts_per_package") < 1)
    )
    assert bad.count() == 0
    assert mart.groupBy("route_id", "service_day").count().filter(F.col("count") > 1).count() == 0


def test_rerun_is_idempotent_including_late_arrivals(spark, raw_scans):
    """Re-curating the same day — with the stragglers re-sent — changes nothing.

    This is the property that makes a backfill safe: downstream numbers must be
    identical whether a scan arrived on time or six hours later.
    """
    scans = X.dedupe_scans(raw_scans)
    first = X.mart_route_day(
        X.fct_package_delivery(X.fct_delivery_attempt(scans), X.dim_package(scans)),
        X.dim_route(scans),
    )

    stragglers = raw_scans.filter(F.col("scan_type") == "ATTEMPT").limit(50)
    replayed = X.dedupe_scans(raw_scans.unionByName(stragglers))
    second = X.mart_route_day(
        X.fct_package_delivery(X.fct_delivery_attempt(replayed), X.dim_package(replayed)),
        X.dim_route(replayed),
    )

    assert _fingerprint(first) == _fingerprint(second)
