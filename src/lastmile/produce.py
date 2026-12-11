"""Publish generated scan events to the Kinesis stream.

Batches of 500 (the PutRecords ceiling), partition key = package_id so every
scan for one package lands on the same shard and arrives in order. Throughput
is reported at the end so the number in evidence/ is measured, not assumed.
"""
from __future__ import annotations

import argparse
import time

import boto3
from botocore.config import Config

from lastmile.events import generate_day

BATCH = 500


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--stream", required=True)
    ap.add_argument("--region", default="us-west-2")
    ap.add_argument("--packages", type=int, default=5000)
    ap.add_argument("--routes", type=int, default=40)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--rate", type=float, default=0.0,
                    help="Optional ceiling in records/sec; 0 means as fast as the shard allows.")
    args = ap.parse_args()

    client = boto3.client("kinesis", region_name=args.region,
                          config=Config(retries={"max_attempts": 10, "mode": "adaptive"}))

    sent = failed = 0
    batch: list[dict] = []
    started = time.monotonic()

    def flush() -> None:
        nonlocal sent, failed, batch
        if not batch:
            return
        attempt = batch
        for _ in range(5):
            resp = client.put_records(StreamName=args.stream, Records=attempt)
            n_failed = resp.get("FailedRecordCount", 0)
            if not n_failed:
                sent += len(attempt)
                batch = []
                return
            # Retry only the records that actually failed; resending the whole
            # batch is how duplicates get manufactured.
            attempt = [r for r, out in zip(attempt, resp["Records"]) if out.get("ErrorCode")]
            sent += len(batch) - len(attempt)
            time.sleep(0.5)
        failed += len(attempt)
        batch = []

    for event in generate_day(packages=args.packages, routes=args.routes, seed=args.seed):
        batch.append({"Data": (event.to_json() + "\n").encode(), "PartitionKey": event.package_id})
        if len(batch) >= BATCH:
            flush()
            if args.rate:
                time.sleep(max(0.0, BATCH / args.rate - (time.monotonic() - started) % 1))
    flush()

    elapsed = time.monotonic() - started
    print(f"sent={sent} failed={failed} seconds={elapsed:.1f} records_per_sec={sent / max(elapsed, 1e-9):.0f}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
