"""CI proof that the quality gate is load-bearing.

Runs the curation transforms twice over the same generated day:

    clean      -> every blocking check passes, publish is allowed
    corrupted  -> an attempt row is duplicated, exactly the way a re-delivered
                  upstream batch or a bad join would duplicate it, and the gate
                  must raise QualityGateError instead of letting it publish

Exits non-zero if either expectation fails, so a change that weakens the gate
fails the build rather than quietly shipping double-counted deliveries.
"""
from __future__ import annotations

import sys
from dataclasses import asdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import SparkSession  # noqa: E402

from lastmile import transforms as X  # noqa: E402
from lastmile.events import generate_day  # noqa: E402
from lastmile.quality import Gate, QualityGateError  # noqa: E402


def build(raw):
    scans = X.dedupe_scans(raw)
    packages = X.dim_package(scans)
    attempts = X.fct_delivery_attempt(scans)
    return scans, packages, attempts


def gate_for(scans, packages, attempts) -> Gate:
    return (
        Gate()
        .unique(packages, ["package_id"], name="dim_package_grain")
        .unique(attempts, ["package_id", "attempt_number"], name="fct_attempt_grain")
        .not_null(attempts, ["package_id", "route_id", "attempted_at"], name="fct_attempt_not_null")
        .referential(attempts, packages, "package_id", name="attempt_package_fk")
        .accepted_values(scans, "scan_type", X.SCAN_TYPES, name="scan_type_domain")
    )


def main() -> int:
    spark = (
        SparkSession.builder.master("local[2]").appName("assert-gate-blocks")
        .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    raw = spark.createDataFrame([asdict(e) for e in generate_day(packages=800, routes=12, seed=11)],
                                schema=X.RAW_SCHEMA)
    scans, packages, attempts = build(raw)

    clean = gate_for(scans, packages, attempts)
    try:
        clean.raise_for_status()
    except QualityGateError as err:
        print(f"FAIL: clean data was blocked: {err}")
        return 1
    print("[1/2] clean publish allowed")

    corrupted = attempts.unionByName(attempts.limit(17))
    blocked = gate_for(scans, packages, corrupted)
    try:
        blocked.raise_for_status()
    except QualityGateError as err:
        violations = next(r["violations"] for r in blocked.report() if r["check"] == "fct_attempt_grain")
        print(f"[2/2] corrupted publish blocked: {err}")
        if violations != 17:
            print(f"FAIL: expected 17 duplicate-grain violations, counted {violations}")
            return 1
        spark.stop()
        return 0

    print("FAIL: corrupted data published; the gate is not load-bearing")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
