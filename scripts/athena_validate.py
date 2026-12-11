"""Run sql/athena/*.sql against the curated tables and fail on a bad answer.

These are the checks a business partner would make by hand: does every route
day have a rate between 0 and 1, does the package count reconcile to the raw
scans, is yesterday's number still the same after a re-run. Exit code is
non-zero if any assertion fails, so this can gate a deploy.
"""
from __future__ import annotations

import argparse
import json
from datetime import date, datetime, timezone
from pathlib import Path

from athena import Athena

ASSERTIONS = {
    "01_grain_mart_route_day.sql": 0,
    "02_otd_rate_bounds.sql": 0,
    "03_attempt_fk_integrity.sql": 0,
    "04_delivery_reconciles_to_scans.sql": 0,
}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--database", required=True)
    ap.add_argument("--workgroup", required=True)
    ap.add_argument("--region", default="us-west-2")
    ap.add_argument("--service-day", default=str(date.today()))
    args = ap.parse_args()

    at = Athena(args.workgroup, args.database, args.region)
    here = Path(__file__).resolve().parent.parent / "sql" / "athena"
    results, failed = [], 0

    for name, expected in ASSERTIONS.items():
        sql = (here / name).read_text().replace("{{service_day}}", args.service_day)
        rows, stats = at.rows(sql)
        actual = int(rows[0][0]) if rows and rows[0] and rows[0][0] else 0
        ok = actual == expected
        failed += 0 if ok else 1
        print(f"[athena] {'PASS' if ok else 'FAIL'} {name:<38} violations={actual} "
              f"scanned={stats['bytes_scanned']:,}B")
        results.append({"assertion": name, "violations": actual, "expected": expected,
                        "status": "PASS" if ok else "FAIL", **stats})

    summary = {"checked_at": datetime.now(timezone.utc).isoformat(),
               "service_day": args.service_day, "failed": failed, "results": results}
    out = Path("evidence")
    out.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    (out / f"athena-validation-{stamp}.json").write_text(json.dumps(summary, indent=2))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
