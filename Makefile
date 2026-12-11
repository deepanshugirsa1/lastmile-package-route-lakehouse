SHELL := /bin/bash
REGION ?= us-west-2
PACKAGES ?= 5000
ROUTES ?= 40
TF := terraform -chdir=infra/terraform

.PHONY: help install test local gate fmt plan aws-up produce curate validate benchmark outputs destroy

help:
	@grep -E '^[a-z-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[1m%-12s\033[0m %s\n",$$1,$$2}'

install:          ## install python dependencies
	pip install -r requirements.txt

test:             ## unit tests, including the gate negative tests
	pytest -q

local:            ## run the whole curation DAG locally, no AWS account needed
	python scripts/demo_local.py --packages $(PACKAGES) --routes $(ROUTES)

gate:             ## prove the quality gate blocks a corrupted publish
	python scripts/assert_gate_blocks.py

fmt:              ## terraform fmt + validate
	$(TF) fmt -recursive && $(TF) init -backend=false && $(TF) validate

# ------------------------------------------------------------------ on AWS
# Everything below costs money. `make destroy` removes all of it.

plan:             ## terraform plan against your AWS account
	$(TF) init && $(TF) plan -var region=$(REGION)

aws-up:           ## create the lake: Kinesis, Firehose, Glue, S3, EMR Serverless, Athena
	$(TF) init && $(TF) apply -auto-approve -var region=$(REGION)

outputs:
	@$(TF) output -json

produce:          ## publish a day of scan events to the Kinesis stream
	PYTHONPATH=src python -m lastmile.produce \
		--stream $$($(TF) output -raw stream_name) \
		--region $(REGION) --packages $(PACKAGES) --routes $(ROUTES)

curate:           ## submit the PySpark curation job to EMR Serverless
	APPLICATION_ID=$$($(TF) output -raw emr_application) \
	JOB_ROLE_ARN=$$($(TF) output -raw emr_job_role_arn) \
	BUCKET=$$($(TF) output -raw bucket) \
	GLUE_DATABASE=$$($(TF) output -raw glue_database) \
	REGION=$(REGION) bash scripts/run_emr_serverless.sh

validate:         ## run the Athena assertions against the published tables
	python scripts/athena_validate.py \
		--database $$($(TF) output -raw glue_database) \
		--workgroup $$($(TF) output -raw athena_workgroup) \
		--bucket $$($(TF) output -raw bucket) --region $(REGION)

benchmark:        ## measure bytes scanned and dollars: JSON vs Parquet vs pruned
	python scripts/benchmark_partitioning.py \
		--database $$($(TF) output -raw glue_database) \
		--workgroup $$($(TF) output -raw athena_workgroup) \
		--bucket $$($(TF) output -raw bucket) --region $(REGION)

destroy:          ## tear everything down
	$(TF) destroy -auto-approve -var region=$(REGION)
