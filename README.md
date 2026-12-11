# Last-Mile Package & Route Lakehouse

Scan events from a parcel delivery network, turned into the four tables an operations
partner actually reads — on-time delivery rate, attempts per package, concession rate and
route density — on an AWS-native path, with a quality gate that refuses to publish wrong
numbers.

```
producer ──► Kinesis Data Stream ──► Firehose (JSON ➜ Parquet, Glue schema)
                                        │
                                        ▼
                     S3  raw/scan_events/dt=YYYY-MM-DD/hr=HH/
                                        │
                     EMR Serverless (PySpark)  ──  quality gate  ──  MERGE
                                        │
                     Iceberg tables in the Glue Data Catalog ──► Athena
```

## Why this shape

A last-mile network emits one row per **physical scan**: induct, sort, load, out for
delivery, delivery attempt, return. Two properties of that feed drive every design choice
here:

- **Corrections arrive as later scans, never as edits.** The raw layer is append-only and
  every record carries a `source_lsn`. Dedupe keeps the highest LSN per `event_id`, so an
  at-least-once producer re-sending a record changes nothing downstream.
- **Scans arrive late.** A delivery attempt at 19:40 can land after that service day's
  partition was already curated. Every curated table is written with `MERGE` on its grain
  key, so re-running a day is a no-op when nothing changed and a correction when something
  did. `test_rerun_is_idempotent_including_late_arrivals` holds that line.

## The model

Grain is declared once and enforced by the gate — not left to a naming convention.

| Table | Grain | What it answers |
|---|---|---|
| `dim_package` | one row per `package_id` | what was promised, by whom, from which station |
| `dim_route` | `route_id` + service day | stops, drivers, packages, route density |
| `fct_delivery_attempt` | `package_id` + `attempt_number` | every attempt, success or failure reason |
| `fct_package_delivery` | one row per `package_id` | delivered, on time, minutes late, concession |
| `mart_route_day` | `route_id` + service day | the operations table: OTD, attempts/package, concession rate |

**On time** means the first successful attempt happened at or before `promised_ts`. Every
metric in the marts reduces to that sentence, which is why it is stated here and in
`transforms.py` rather than implied by a column name.

## The quality gate

`src/lastmile/quality.py` runs before the publish, not after it. Blocking checks:

| Check | Catches |
|---|---|
| grain uniqueness on three tables | double-counted deliveries from a re-delivered batch or a fan-out join |
| not-null on attempt keys | a producer change that drops `route_id` |
| attempt ➜ package referential integrity | orphaned attempts after a partial load |
| `scan_type` accepted values | a new scan type shipped upstream without a model change |
| OTD rate bounded 0–1 | an aggregation bug that would otherwise reach the mart |

A failing blocking check raises `QualityGateError` and the job exits **before** the MERGE.
A curated table that is wrong is worse than one that is late.

CI proves the gate is load-bearing rather than decorative: `scripts/assert_gate_blocks.py`
publishes clean data, then duplicates 17 attempt rows and asserts the job refuses to
publish and counts exactly 17 violations. If someone weakens the gate, the build fails.

## What has actually been run

Honesty matters more than the diagram, so:

| Path | Status |
|---|---|
| Local curation DAG (`make local`) | **Run.** 26,284 raw scans ➜ 126 duplicates collapsed ➜ 5,000 packages, 5,850 attempts, 46 route-days in 21.6 s (1,214 events/sec, local Spark, single machine) |
| Unit tests (`make test`) | **Run.** 11 passing, including three gate negative tests and the re-run idempotency test |
| Gate proof (`make gate`) | **Run.** Corrupted publish blocked, 17/17 violations counted |
| Terraform (`make fmt`, `make plan`) | Validated. Kinesis, Firehose, Glue database and raw table with partition projection, S3 with lifecycle rules, EMR Serverless application, Athena workgroup, two least-privilege IAM roles |
| `make aws-up` ➜ `produce` ➜ `curate` ➜ `validate` ➜ `benchmark` | **Not yet run in an account.** Nothing in `evidence/` claims otherwise |

`evidence/local-run.json` is written by the run itself; it is not hand-edited.

### Headline metrics from the local run

| Metric | Value |
|---|---|
| Packages | 5,000 |
| On-time delivery rate | 87.36% |
| Attempts per package | 1.17 |
| Concession rate | 6.48% |

The generator injects 4% late-arriving scans and 2% re-sent records on purpose; handling
those is the point of the job, so they are in the data by default rather than in a
"future work" section.

## Running it

```bash
make install
make test          # 11 tests
make local         # full DAG on generated data, writes evidence/local-run.json
make gate          # prove the gate blocks a corrupted publish
```

On AWS (costs money; `make destroy` removes everything):

```bash
make aws-up        # terraform apply
make produce       # a day of scans into Kinesis
make curate        # EMR Serverless PySpark job -> Iceberg in Glue
make validate      # Athena assertions against the published tables
make benchmark     # bytes scanned and dollars: JSON vs Parquet vs partition-pruned
make destroy
```

`make benchmark` runs the same business question three ways over the same data — raw JSON
with no partitions, Parquet with no partitions, and Parquet with `dt` pruned — and reports
bytes scanned and the Athena cost of each. That is where a cost-per-query number comes
from in this repo: measured, with the query that produced it.

## Known limits

- The producer is a generator, not a real network feed. Volumes are chosen to be runnable
  on one machine and are not Amazon-scale.
- 1,214 events/sec is local Spark on one box. It measures the transform, not a cluster.
- Firehose buffering is set low (60 s) so the demo is quick; a real deployment would trade
  that against file size and small-file pressure on the lake.
- `scripts/athena_validate.py` and the benchmark require an AWS account and have not been
  exercised against one in this repository's history.
- No compaction schedule on the Iceberg tables yet; with MERGE on every run that is the
  next thing this repo needs.
