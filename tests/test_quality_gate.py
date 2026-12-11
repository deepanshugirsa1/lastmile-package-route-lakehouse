"""The gate has to actually stop a bad publish, not just report on one.

`test_gate_blocks_duplicate_grain` is the negative test: corrupt the data the
way a real upstream change would, and assert the job raises instead of writing.
"""
from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from lastmile import transforms as X
from lastmile.quality import Gate, QualityGateError


def _tables(raw):
    scans = X.dedupe_scans(raw)
    packages = X.dim_package(scans)
    attempts = X.fct_delivery_attempt(scans)
    return scans, packages, attempts


def test_gate_passes_on_clean_data(spark, raw_scans):
    scans, packages, attempts = _tables(raw_scans)
    gate = (
        Gate()
        .unique(packages, ["package_id"], name="dim_package_grain")
        .unique(attempts, ["package_id", "attempt_number"], name="fct_attempt_grain")
        .not_null(attempts, ["package_id", "route_id", "attempted_at"], name="fct_attempt_not_null")
        .referential(attempts, packages, "package_id", name="attempt_package_fk")
        .accepted_values(scans, "scan_type", X.SCAN_TYPES, name="scan_type_domain")
    )
    gate.raise_for_status()
    assert all(r["status"] == "PASS" for r in gate.report())


def test_gate_blocks_duplicate_grain(spark, raw_scans):
    _, packages, attempts = _tables(raw_scans)
    corrupted = attempts.unionByName(attempts.limit(5))  # a double-counted attempt

    gate = Gate().unique(corrupted, ["package_id", "attempt_number"], name="fct_attempt_grain")
    with pytest.raises(QualityGateError) as err:
        gate.raise_for_status()
    assert "fct_attempt_grain" in str(err.value)
    assert gate.report()[0]["violations"] == 5


def test_gate_blocks_orphan_foreign_key(spark, raw_scans):
    _, packages, attempts = _tables(raw_scans)
    orphaned = attempts.withColumn(
        "package_id",
        F.when(F.col("attempt_number") == 1, F.lit("PKG-DOES-NOT-EXIST")).otherwise(F.col("package_id")),
    )
    gate = Gate().referential(orphaned, packages, "package_id", name="attempt_package_fk")
    with pytest.raises(QualityGateError):
        gate.raise_for_status()


def test_gate_blocks_unknown_scan_type(spark, raw_scans):
    scans, _, _ = _tables(raw_scans)
    drifted = scans.withColumn(
        "scan_type", F.when(F.col("scan_type") == "SORT", F.lit("SORT_V2")).otherwise(F.col("scan_type")))
    gate = Gate().accepted_values(drifted, "scan_type", X.SCAN_TYPES, name="scan_type_domain")
    with pytest.raises(QualityGateError):
        gate.raise_for_status()


def test_non_blocking_check_reports_without_failing(spark, raw_scans):
    _, _, attempts = _tables(raw_scans)
    gate = Gate().unique(attempts.unionByName(attempts.limit(2)), ["package_id", "attempt_number"],
                         name="soft_grain", blocking=False)
    gate.raise_for_status()  # must not raise
    assert gate.report()[0]["status"] == "FAIL"
