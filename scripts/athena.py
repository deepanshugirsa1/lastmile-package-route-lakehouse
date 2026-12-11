"""Minimal Athena helper shared by the validation and benchmark scripts."""
from __future__ import annotations

import time

import boto3


class Athena:
    def __init__(self, workgroup: str, database: str, region: str) -> None:
        self.client = boto3.client("athena", region_name=region)
        self.workgroup = workgroup
        self.database = database

    def run(self, sql: str, *, timeout: int = 300) -> dict:
        qid = self.client.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={"Database": self.database},
            WorkGroup=self.workgroup,
        )["QueryExecutionId"]

        deadline = time.monotonic() + timeout
        while True:
            info = self.client.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
            state = info["Status"]["State"]
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            if time.monotonic() > deadline:
                self.client.stop_query_execution(QueryExecutionId=qid)
                raise TimeoutError(f"athena query {qid} exceeded {timeout}s")
            time.sleep(1)

        if state != "SUCCEEDED":
            raise RuntimeError(f"{state}: {info['Status'].get('StateChangeReason', '')}\n{sql}")

        stats = info["Statistics"]
        return {
            "query_execution_id": qid,
            "bytes_scanned": stats.get("DataScannedInBytes", 0),
            "runtime_ms": stats.get("TotalExecutionTimeInMillis", 0),
            "sql": " ".join(sql.split()),
        }

    def rows(self, sql: str, *, timeout: int = 300) -> tuple[list[list[str]], dict]:
        stats = self.run(sql, timeout=timeout)
        page = self.client.get_query_results(QueryExecutionId=stats["query_execution_id"], MaxResults=100)
        out = []
        for i, row in enumerate(page["ResultSet"]["Rows"]):
            if i == 0:
                continue  # header
            out.append([c.get("VarCharValue", "") for c in row["Data"]])
        return out, stats
