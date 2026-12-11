variable "region" {
  description = "AWS region for every resource in this stack."
  type        = string
  default     = "us-west-2"
}

variable "owner" {
  description = "Tag value written on every resource so the bill is attributable."
  type        = string
  default     = "deepanshu"
}

variable "name_prefix" {
  description = "Prefix for resource names; keeps two concurrent stacks from colliding."
  type        = string
  default     = "lastmile"
}

variable "kinesis_shard_count" {
  description = "Shard count for the scan-event stream. One shard sustains 1 MB/s and 1,000 records/s."
  type        = number
  default     = 1
}

variable "firehose_buffer_seconds" {
  description = "Firehose buffering interval. 60s is the floor and keeps the demo loop short."
  type        = number
  default     = 60
}

variable "firehose_buffer_mb" {
  description = "Firehose buffering size in MiB. 64 is the minimum when Parquet conversion is on."
  type        = number
  default     = 64
}

variable "emr_max_vcpu" {
  description = "Hard ceiling on EMR Serverless vCPU so a runaway job cannot run up the bill."
  type        = number
  default     = 8
}
