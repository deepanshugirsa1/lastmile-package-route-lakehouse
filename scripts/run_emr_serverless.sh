#!/usr/bin/env bash
# Package src/ and submit the curation job to EMR Serverless, then wait and
# print the driver log location. Values come from `terraform output`.
set -euo pipefail

: "${APPLICATION_ID:?set APPLICATION_ID}"
: "${JOB_ROLE_ARN:?set JOB_ROLE_ARN}"
: "${BUCKET:?set BUCKET}"
: "${GLUE_DATABASE:?set GLUE_DATABASE}"
REGION="${REGION:-us-west-2}"
SERVICE_DAY="${SERVICE_DAY:-$(date -u +%F)}"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="$ROOT/build"
rm -rf "$BUILD" && mkdir -p "$BUILD"

# EMR Serverless takes one entrypoint file plus a zip of supporting modules.
( cd "$ROOT/src" && zip -qr "$BUILD/lastmile.zip" lastmile -x '*__pycache__*' )
cp "$ROOT/src/lastmile/job_curate.py" "$BUILD/job_curate.py"

aws s3 cp "$BUILD/lastmile.zip" "s3://$BUCKET/code/lastmile.zip" --region "$REGION" --only-show-errors
aws s3 cp "$BUILD/job_curate.py" "s3://$BUCKET/code/job_curate.py" --region "$REGION" --only-show-errors

# Iceberg + Glue catalog support ships with EMR 7.x; these flags switch it on.
SPARK_PARAMS=$(cat <<SPARK
--conf spark.submit.pyFiles=s3://$BUCKET/code/lastmile.zip
--conf spark.jars=/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar
--conf spark.executor.cores=2 --conf spark.executor.memory=4g
--conf spark.driver.cores=2 --conf spark.driver.memory=4g
--conf spark.dynamicAllocation.maxExecutors=4
SPARK
)

JOB_ID=$(aws emr-serverless start-job-run \
  --application-id "$APPLICATION_ID" \
  --execution-role-arn "$JOB_ROLE_ARN" \
  --region "$REGION" \
  --name "curate-$SERVICE_DAY" \
  --job-driver "{\"sparkSubmit\":{\"entryPoint\":\"s3://$BUCKET/code/job_curate.py\",\"entryPointArguments\":[\"--raw\",\"s3://$BUCKET/raw/scan_events\",\"--warehouse\",\"s3://$BUCKET/curated\",\"--database\",\"$GLUE_DATABASE\",\"--service-day\",\"$SERVICE_DAY\",\"--evidence\",\"s3://$BUCKET/evidence\"],\"sparkSubmitParameters\":\"$(echo "$SPARK_PARAMS" | tr '\n' ' ')\"}}" \
  --configuration-overrides "{\"monitoringConfiguration\":{\"s3MonitoringConfiguration\":{\"logUri\":\"s3://$BUCKET/logs/\"}}}" \
  --query 'jobRunId' --output text)

echo "job run: $JOB_ID"
while true; do
  STATE=$(aws emr-serverless get-job-run --application-id "$APPLICATION_ID" --job-run-id "$JOB_ID" \
          --region "$REGION" --query 'jobRun.state' --output text)
  echo "  state=$STATE"
  case "$STATE" in
    SUCCESS) break ;;
    FAILED|CANCELLED)
      aws emr-serverless get-job-run --application-id "$APPLICATION_ID" --job-run-id "$JOB_ID" \
        --region "$REGION" --query 'jobRun.stateDetails' --output text
      echo "driver log: s3://$BUCKET/logs/applications/$APPLICATION_ID/jobs/$JOB_ID/SPARK_DRIVER/stdout.gz"
      exit 1 ;;
  esac
  sleep 15
done

echo "driver log: s3://$BUCKET/logs/applications/$APPLICATION_ID/jobs/$JOB_ID/SPARK_DRIVER/stdout.gz"
