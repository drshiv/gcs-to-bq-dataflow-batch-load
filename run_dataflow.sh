#!/bin/bash
# run_dataflow.sh

# Stop script execution if any command fails
set -e

# Load environment variables from the configuration file
source config.sh

# Generate a unique, timestamped job name
JOB_NAME="batch-etl-multi-table-$(date +%Y%m%d%H%M%S)"

echo "--- Deploying Dataflow Job ---"
echo "Project: ${PROJECT_ID}"
echo "Region: ${REGION}"
echo "Job Name: ${JOB_NAME}"
echo "------------------------------"

python main.py \
  --runner=DataflowRunner \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --staging_location="${STAGING_LOCATION}" \
  --temp_location="${TEMP_LOCATION}" \
  --job_name="${JOB_NAME}" \
  --setup_file=./setup.py \
  --requirements_file=requirements.txt \
  --max_num_workers="${WORKER_MAX_COUNT}" \
  --disk_size_gb="${WORKER_DISK_SIZE_GB}"
  # The --disk_type flag was removed to fix the HttpBadRequestError,
  # relying on the default 'pd-standard' disk type.

echo "--- Dataflow job submission complete! Check Google Cloud Console. ---"