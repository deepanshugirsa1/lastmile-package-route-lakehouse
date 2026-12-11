"""Run the whole curation DAG locally, no AWS account required.

Same transforms, same quality gate and the same evidence record the EMR
Serverless job writes — Parquet on local disk instead of S3, and a Spark
session in local mode instead of a cluster. Used by CI and by anyone who wants
to see the thing work before spending a dollar.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import SparkSession, functions as F  # noqa: E402

from lastmile import transforms as X  # noqa: E402
from lastmile.events import generate_day  # noqa: E402
from lastmile.quality import Gate  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--packages", type=int, default=5000)
    ap.add_argument("--routes", type=int, default=40)
    ap.add_argument("--work", default=str(ROOT / "build" / "local"))
    ap.add_argument("--evidence", default=str(ROOT / "evidence"))
    args = ap.parse_args()

    work = Path(args.work)
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)

    spark = (
        SparkSession.builder.master("local[*]").appName("lastmile-local")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    started = time.monotonic()
    rows = [asdict(e) for e in generate_day(packages=args.packages, routes=args.routes)]
    raw = spark.createDataFrame(rows, schema=X.RAW_SCHEMA)
    raw.write.mode("overwrite").parquet(str(work / "raw"))
    raw = spark.read.parquet(str(work / "raw"))
    ingest_seconds = time.monotonic() - started

    scans = X.dedupe_scans(raw).persist()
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
    for row in gate.report():
        print(f"[gate] {row['status']:<4} {row['check']:<26} violations={row['violations']}")
    gate.raise_for_status()

    for name, df in (("dim_package", packages), ("dim_route", routes),
                     ("fct_delivery_attempt", attempts), ("fct_package_delivery", deliveries),
                     ("mart_route_day", route_day)):
        df.write.mode("overwrite").parquet(str(work / "curated" / name))

    headline = deliveries.agg(
        F.count("*").alias("packages"),
        F.round(F.avg(F.col("is_on_time").cast("double")), 4).alias("on_time_delivery_rate"),
        F.round(F.avg("attempt_count"), 3).alias("attempts_per_package"),
        F.round(F.avg(F.col("needs_concession").cast("double")), 4).alias("concession_rate"),
    ).collect()[0].asDict()

    elapsed = time.monotonic() - started
    record = {
        "mode": "local",
        "run_at": datetime.now(timezone.utc).isoformat(),
        "raw_events": raw.count(),
        "scans_after_dedupe": scans.count(),
        "duplicates_collapsed": raw.count() - scans.count(),
        "rows_written": {
            "dim_package": packages.count(),
            "dim_route": routes.count(),
            "fct_delivery_attempt": attempts.count(),
            "fct_package_delivery": deliveries.count(),
            "mart_route_day": route_day.count(),
        },
        "headline_metrics": headline,
        "quality_gate": gate.report(),
        "ingest_seconds": round(ingest_seconds, 1),
        "total_seconds": round(elapsed, 1),
        "events_per_second": round(raw.count() / max(elapsed, 1e-9)),
    }

    out = Path(args.evidence)
    out.mkdir(parents=True, exist_ok=True)
    (out / "local-run.json").write_text(json.dumps(record, indent=2))
    print(json.dumps(record, indent=2))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
