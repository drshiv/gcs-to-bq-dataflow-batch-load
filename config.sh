# config.sh

# --- GCP Configuration ---
export PROJECT_ID="de-project-479112"
export BUCKET_NAME="de-project-source"
export REGION="us-central1"

# --- Apache Beam/Dataflow Settings ---
export STAGING_LOCATION="gs://${BUCKET_NAME}/staging"
export export TEMP_LOCATION="gs://${BUCKET_NAME}/temp"
export WORKER_MAX_COUNT=5        # Max number of VMs for autoscaling
export WORKER_DISK_SIZE_GB=50    # Disk size for worker VMs