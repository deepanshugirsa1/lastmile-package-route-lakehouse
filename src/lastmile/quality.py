"""Data-quality gate.

Each check returns a row count of violations; the gate fails the job when any
blocking check is non-zero. The job is meant to fail — a curated table that is
wrong is worse than one that is late, and this is the line that enforces it.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Sequence

from pyspark.sql import DataFrame, functions as F


@dataclass
class CheckResult:
    name: str
    violations: int
    blocking: bool
    detail: str = ""

    @property
    def passed(self) -> bool:
        return self.violations == 0


class QualityGateError(AssertionError):
    """Raised when a blocking check finds violations."""


@dataclass
class Gate:
    results: list[CheckResult] = field(default_factory=list)

    def unique(self, df: DataFrame, keys: Sequence[str], *, name: str, blocking: bool = True) -> "Gate":
        """Grain assertion: ``keys`` must identify at most one row."""
        dupes = (df.groupBy(*keys).count().filter(F.col("count") > 1).count())
        self.results.append(CheckResult(name, dupes, blocking, f"duplicate {'+'.join(keys)}"))
        return self

    def not_null(self, df: DataFrame, columns: Sequence[str], *, name: str, blocking: bool = True) -> "Gate":
        cond = None
        for c in columns:
            this = F.col(c).isNull()
            cond = this if cond is None else (cond | this)
        self.results.append(CheckResult(name, df.filter(cond).count(), blocking, f"null in {','.join(columns)}"))
        return self

    def referential(self, child: DataFrame, parent: DataFrame, key: str, *, name: str, blocking: bool = True) -> "Gate":
        """Every ``key`` in child must exist in parent."""
        orphans = child.select(key).distinct().join(parent.select(key).distinct(), key, "left_anti").count()
        self.results.append(CheckResult(name, orphans, blocking, f"orphan {key}"))
        return self

    def accepted_values(self, df: DataFrame, column: str, allowed: Sequence[str], *, name: str, blocking: bool = True) -> "Gate":
        bad = df.filter(~F.col(column).isin(list(allowed))).count()
        self.results.append(CheckResult(name, bad, blocking, f"unexpected {column}"))
        return self

    def bounded(self, df: DataFrame, column: str, low: float, high: float, *, name: str, blocking: bool = True) -> "Gate":
        bad = df.filter((F.col(column) < low) | (F.col(column) > high)).count()
        self.results.append(CheckResult(name, bad, blocking, f"{column} outside [{low}, {high}]"))
        return self

    # ------------------------------------------------------------------

    def report(self) -> list[dict]:
        return [
            {"check": r.name, "violations": r.violations, "blocking": r.blocking,
             "status": "PASS" if r.passed else "FAIL", "detail": r.detail}
            for r in self.results
        ]

    def raise_for_status(self) -> None:
        failures = [r for r in self.results if r.blocking and not r.passed]
        if failures:
            lines = "; ".join(f"{r.name}={r.violations} ({r.detail})" for r in failures)
            raise QualityGateError(f"quality gate blocked publish: {lines}")
