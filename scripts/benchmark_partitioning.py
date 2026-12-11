"""Measure what the storage layout is worth, in bytes scanned and dollars.

Runs the same business question — on-time delivery rate for one service day —
three ways over the same data:

    1. JSON, no partitions          (what a naive landing zone looks like)
    2. Parquet, no partitions       (columnar, still a full-table read)
    3. Parquet, dt partition pruned (what Firehose actually writes here)

Athena bills on bytes scanned, so the difference between run 1 and run 3 is a
real cost number from a real account, not an estimate. Output goes to
evidence/ as JSON and is the source for any optimization claim made about this
repo.
"""
from __future__ import annotations

import argparse
import json
from datetime import date, datetime, timezone
from pathlib import Path

from athena import Athena

QUESTION = """
SELECT count(*) AS attempts,
       round(avg(CASE WHEN success THEN 1.0 ELSE 0.0 END), 4) AS success_rate
FROM {table}
WHERE scan_type = 'ATTEMPT'{predicate}
"""


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--database", required=True)
    ap.add_argument("--workgroup", required=True)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--region", default="us-west-2")
    ap.add_argument("--service-day", default=str(date.today()))
    ap.add_argument("--price-per-tb", type=float, default=5.00)
    ap.add_argument("--keep", action="store_true", help="keep the benchmark copies instead of dropping them")
    args = ap.parse_args()

    at = Athena(args.workgroup, args.database, args.region)
    base = f"s3://{args.bucket}/bench"

    print("building benchmark copies (CTAS) ...")
    at.run(f"DROP TABLE IF EXISTS bench_json")
    at.run(f"DROP TABLE IF EXISTS bench_parquet")
    at.run(f"""
        CREATE TABLE bench_json
        WITH (format = 'JSON', external_location = '{base}/json/')
        AS SELECT event_id, event_ts, scan_type, package_id, route_id,
                  attempt_number, success, promised_ts
           FROM scan_events_raw
    """)
    at.run(f"""
        CREATE TABLE bench_parquet
        WITH (format = 'PARQUET', parquet_compression = 'SNAPPY', external_location = '{base}/parquet/')
        AS SELECT event_id, event_ts, scan_type, package_id, route_id,
                  attempt_number, success, promised_ts
           FROM scan_events_raw
    """)

    runs = {
        "json_unpartitioned": at.run(QUESTION.format(table="bench_json", predicate="")),
        "parquet_unpartitioned": at.run(QUESTION.format(table="bench_parquet", predicate="")),
        "parquet_partition_pruned": at.run(
            QUESTION.format(table="scan_events_raw", predicate=f" AND dt = '{args.service_day}'")
        ),
    }

    worst = runs["json_unpartitioned"]["bytes_scanned"]
    best = runs["parquet_partition_pruned"]["bytes_scanned"]
    for name, run in runs.items():
        run["cost_usd_per_1000_queries"] = round(run["bytes_scanned"] / 1024**4 * args.price_per_tb * 1000, 4)

    record = {
        "collected_at": datetime.now(timezone.utc).isoformat(),
        "service_day": args.service_day,
        "price_per_tb_usd": args.price_per_tb,
        "runs": runs,
        "reduction": {
            "bytes_scanned_ratio": round(worst / max(best, 1), 1),
            "bytes_saved": worst - best,
            "percent_less_scanned": round((1 - best / max(worst, 1)) * 100, 2),
            "usd_saved_per_1000_queries": round(
                (worst - best) / 1024**4 * args.price_per_tb * 1000, 4),
        },
    }

    if not args.keep:
        at.run("DROP TABLE IF EXISTS bench_json")
        at.run("DROP TABLE IF EXISTS bench_parquet")

    out = Path("evidence")
    out.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    (out / f"partitioning-benchmark-{stamp}.json").write_text(json.dumps(record, indent=2))
    print(json.dumps(record, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
