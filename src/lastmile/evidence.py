"""Collect a run record from AWS and write it to evidence/.

Everything here is read-only: CloudWatch counters for the stream and the
delivery stream, Athena query stats for the validation suite, S3 object counts
and bytes. The point is that the numbers quoted anywhere else in this repo can
be regenerated with one command instead of remembered.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3

ATHENA_PRICE_PER_TB = 5.00  # us-west-2 on-demand, Dec 2026; override with --price


def _sum_metric(cw, namespace: str, metric: str, dimensions: list[dict], minutes: int) -> float:
    end = datetime.now(timezone.utc)
    resp = cw.get_metric_statistics(
        Namespace=namespace, MetricName=metric, Dimensions=dimensions,
        StartTime=end - timedelta(minutes=minutes), EndTime=end,
        Period=60, Statistics=["Sum"],
    )
    return float(sum(p["Sum"] for p in resp.get("Datapoints", [])))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--region", default="us-west-2")
    ap.add_argument("--stream", required=True)
    ap.add_argument("--firehose", required=True)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--minutes", type=int, default=120)
    ap.add_argument("--price", type=float, default=ATHENA_PRICE_PER_TB)
    ap.add_argument("--out", default="evidence")
    args = ap.parse_args()

    cw = boto3.client("cloudwatch", region_name=args.region)
    s3 = boto3.client("s3", region_name=args.region)

    record = {
        "collected_at": datetime.now(timezone.utc).isoformat(),
        "region": args.region,
        "window_minutes": args.minutes,
        "kinesis": {
            "incoming_records": _sum_metric(cw, "AWS/Kinesis", "IncomingRecords",
                                            [{"Name": "StreamName", "Value": args.stream}], args.minutes),
            "incoming_bytes": _sum_metric(cw, "AWS/Kinesis", "IncomingBytes",
                                          [{"Name": "StreamName", "Value": args.stream}], args.minutes),
            "write_throughput_exceeded": _sum_metric(cw, "AWS/Kinesis", "WriteProvisionedThroughputExceeded",
                                                     [{"Name": "StreamName", "Value": args.stream}], args.minutes),
        },
        "firehose": {
            "delivery_to_s3_records": _sum_metric(cw, "AWS/Firehose", "DeliveryToS3.Records",
                                                  [{"Name": "DeliveryStreamName", "Value": args.firehose}], args.minutes),
            "delivery_to_s3_bytes": _sum_metric(cw, "AWS/Firehose", "DeliveryToS3.Bytes",
                                                [{"Name": "DeliveryStreamName", "Value": args.firehose}], args.minutes),
            "format_conversion_failed": _sum_metric(cw, "AWS/Firehose", "FailedConversion.Records",
                                                    [{"Name": "DeliveryStreamName", "Value": args.firehose}], args.minutes),
        },
        "s3": {},
    }

    for prefix in ("raw/scan_events/", "curated/"):
        objects = bytes_ = 0
        token = None
        while True:
            kwargs = {"Bucket": args.bucket, "Prefix": prefix, "MaxKeys": 1000}
            if token:
                kwargs["ContinuationToken"] = token
            page = s3.list_objects_v2(**kwargs)
            for obj in page.get("Contents", []):
                objects += 1
                bytes_ += obj["Size"]
            token = page.get("NextContinuationToken")
            if not token:
                break
        record["s3"][prefix] = {"objects": objects, "bytes": bytes_,
                                "avg_object_kb": round(bytes_ / max(objects, 1) / 1024, 1)}

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = out / f"aws-run-{stamp}.json"
    path.write_text(json.dumps(record, indent=2))
    print(json.dumps(record, indent=2))
    print(f"\nwrote {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
