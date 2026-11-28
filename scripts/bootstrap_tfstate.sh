#!/usr/bin/env bash
set -euo pipefail

if [[ -z "${GCP_PROJECT_ID:-}" ]]; then
  echo "Error: Environment variable GCP_PROJECT_ID is not set." >&2
  exit 1
fi

BUCKET_NAME="telcopay-tfstate-${GCP_PROJECT_ID}"
REGION="us-central1"

echo "Checking remote state bucket: gs://${BUCKET_NAME}..."
if ! gcloud storage buckets describe "gs://${BUCKET_NAME}" &>/dev/null; then
  echo "Creating versioned remote state bucket in ${REGION}..."
  gcloud storage buckets create "gs://${BUCKET_NAME}" \
    --project="${GCP_PROJECT_ID}" \
    --location="${REGION}" \
    --uniform-bucket-level-access

  gcloud storage buckets update "gs://${BUCKET_NAME}" --versioning
  echo "Terraform state bucket successfully initialized."
else
  echo "Bucket gs://${BUCKET_NAME} already exists. Skipping creation."
fi
