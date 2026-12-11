# ---------------------------------------------------------------------------
# Last-mile package & route lakehouse — AWS-native ingestion and curation.
#
#   producer -> Kinesis Data Stream -> Firehose (JSON -> Parquet via Glue
#   schema) -> S3 raw (hive-partitioned) -> EMR Serverless PySpark -> Iceberg
#   tables in the Glue Data Catalog -> Athena.
#
# Every resource here is pay-per-use except the Kinesis shard. `make destroy`
# removes the lot; see README "Cost" before running.
# ---------------------------------------------------------------------------

data "aws_caller_identity" "current" {}

resource "random_id" "suffix" {
  byte_length = 3
}

locals {
  name    = "${var.name_prefix}-${random_id.suffix.hex}"
  bucket  = "${local.name}-lake"
  raw     = "raw/scan_events"
  curated = "curated"
}

# --------------------------------------------------------------------- lake

resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Raw scan events are replayable from the stream for 24h and from S3 forever;
# 30 days is enough history for a demo and keeps storage cost near zero.
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "expire-raw"
    status = "Enabled"
    filter { prefix = "${local.raw}/" }
    expiration { days = 30 }
  }
  rule {
    id     = "abort-multipart"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 3 }
  }
}

# ------------------------------------------------------------------- stream

resource "aws_kinesis_stream" "scans" {
  name             = "${local.name}-scan-events"
  retention_period = 24

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
  shard_count = var.kinesis_shard_count
}

# ------------------------------------------------------- glue catalog (raw)

resource "aws_glue_catalog_database" "lake" {
  name = replace("${local.name}_lake", "-", "_")
}

# Firehose converts JSON to Parquet against this schema. The column list is the
# contract between the producer and the lake: a new field has to be added here
# before Firehose will write it.
resource "aws_glue_catalog_table" "scan_events_raw" {
  name          = "scan_events_raw"
  database_name = aws_glue_catalog_database.lake.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    classification                = "parquet"
    "projection.enabled"          = "true"
    "projection.dt.type"          = "date"
    "projection.dt.format"        = "yyyy-MM-dd"
    "projection.dt.range"         = "2026-01-01,NOW"
    "projection.dt.interval"      = "1"
    "projection.dt.interval.unit" = "DAYS"
    "projection.hr.type"          = "integer"
    "projection.hr.range"         = "0,23"
    "projection.hr.digits"        = "2"
    "storage.location.template"   = "s3://${aws_s3_bucket.lake.bucket}/${local.raw}/dt=$${dt}/hr=$${hr}/"
  }

  partition_keys {
    name = "dt"
    type = "string"
  }
  partition_keys {
    name = "hr"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.bucket}/${local.raw}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "event_id"
      type = "string"
    }
    columns {
      name = "event_ts"
      type = "string"
    }
    columns {
      name = "ingested_ts"
      type = "string"
    }
    columns {
      name = "scan_type"
      type = "string"
    }
    columns {
      name = "package_id"
      type = "string"
    }
    columns {
      name = "shipment_id"
      type = "string"
    }
    columns {
      name = "route_id"
      type = "string"
    }
    columns {
      name = "stop_id"
      type = "string"
    }
    columns {
      name = "driver_id"
      type = "string"
    }
    columns {
      name = "station_code"
      type = "string"
    }
    columns {
      name = "dsp_id"
      type = "string"
    }
    columns {
      name = "promised_ts"
      type = "string"
    }
    columns {
      name = "attempt_number"
      type = "int"
    }
    columns {
      name = "success"
      type = "boolean"
    }
    columns {
      name = "failure_reason"
      type = "string"
    }
    columns {
      name = "lat"
      type = "double"
    }
    columns {
      name = "lon"
      type = "double"
    }
    columns {
      name = "source_lsn"
      type = "bigint"
    }
  }
}

# ----------------------------------------------------------------- firehose

data "aws_iam_policy_document" "firehose_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["firehose.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "firehose" {
  name               = "${local.name}-firehose"
  assume_role_policy = data.aws_iam_policy_document.firehose_assume.json
}

data "aws_iam_policy_document" "firehose" {
  statement {
    actions   = ["s3:AbortMultipartUpload", "s3:GetBucketLocation", "s3:GetObject", "s3:ListBucket", "s3:ListBucketMultipartUploads", "s3:PutObject"]
    resources = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    actions   = ["kinesis:DescribeStream", "kinesis:GetShardIterator", "kinesis:GetRecords", "kinesis:ListShards"]
    resources = [aws_kinesis_stream.scans.arn]
  }
  statement {
    actions   = ["glue:GetTable", "glue:GetTableVersion", "glue:GetTableVersions", "glue:GetDatabase"]
    resources = ["*"]
  }
  statement {
    actions   = ["logs:PutLogEvents", "logs:CreateLogStream"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "firehose" {
  role   = aws_iam_role.firehose.id
  policy = data.aws_iam_policy_document.firehose.json
}

resource "aws_kinesis_firehose_delivery_stream" "scans" {
  name        = "${local.name}-scans-to-s3"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.scans.arn
    role_arn           = aws_iam_role.firehose.arn
  }

  extended_s3_configuration {
    role_arn   = aws_iam_role.firehose.arn
    bucket_arn = aws_s3_bucket.lake.arn

    # Hive-style partitions are what make the Athena bytes-scanned benchmark
    # in scripts/benchmark_partitioning.py meaningful.
    prefix              = "${local.raw}/dt=!{timestamp:yyyy-MM-dd}/hr=!{timestamp:HH}/"
    error_output_prefix = "raw/_errors/!{firehose:error-output-type}/dt=!{timestamp:yyyy-MM-dd}/"

    buffering_interval = var.firehose_buffer_seconds
    buffering_size     = var.firehose_buffer_mb
    compression_format = "UNCOMPRESSED" # required when format conversion is on

    data_format_conversion_configuration {
      input_format_configuration {
        deserializer {
          open_x_json_ser_de {}
        }
      }
      output_format_configuration {
        serializer {
          parquet_ser_de {
            compression = "SNAPPY"
          }
        }
      }
      schema_configuration {
        database_name = aws_glue_catalog_database.lake.name
        table_name    = aws_glue_catalog_table.scan_events_raw.name
        role_arn      = aws_iam_role.firehose.arn
        region        = var.region
      }
    }
  }
}

# ----------------------------------------------------------- emr serverless

data "aws_iam_policy_document" "emr_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "emr_job" {
  name               = "${local.name}-emr-job"
  assume_role_policy = data.aws_iam_policy_document.emr_assume.json
}

data "aws_iam_policy_document" "emr_job" {
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
  }
  # Iceberg writes go through the Glue Data Catalog, so the job role needs
  # table create/update as well as read.
  statement {
    actions = [
      "glue:GetDatabase", "glue:GetDatabases", "glue:CreateDatabase",
      "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable",
      "glue:GetPartition", "glue:GetPartitions", "glue:BatchCreatePartition", "glue:CreatePartition", "glue:UpdatePartition"
    ]
    resources = ["*"]
  }
  statement {
    actions   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents", "logs:DescribeLogStreams"]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "emr_job" {
  role   = aws_iam_role.emr_job.id
  policy = data.aws_iam_policy_document.emr_job.json
}

resource "aws_emrserverless_application" "spark" {
  name          = "${local.name}-spark"
  release_label = "emr-7.2.0"
  type          = "SPARK"

  maximum_capacity {
    cpu    = "${var.emr_max_vcpu} vCPU"
    memory = "${var.emr_max_vcpu * 4} GB"
  }

  auto_start_configuration {
    enabled = true
  }

  # Idle shutdown is the difference between a few cents and a standing bill.
  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 5
  }
}

# ------------------------------------------------------------------- athena

resource "aws_athena_workgroup" "lake" {
  name          = "${local.name}-wg"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
    }

    # A hard scan ceiling: a mistyped query cannot scan more than 2 GB.
    bytes_scanned_cutoff_per_query = 2147483648
  }
}
