#!/usr/bin/env bash
#
# deploy.sh — package and deploy the Serverless Data Pipeline Lambda.
#
# Usage:
#   bash deploy.sh
#
# Before running, replace the placeholders below (YOUR_ACCOUNT_ID,
# YOUR_S3_BUCKET, YOUR_DYNAMODB_TABLE, and the region if needed) OR export
# them as environment variables — the script picks up env vars if present.
#
# The script is safe to run repeatedly: the first run CREATES the function,
# every later run UPDATES the function code.

set -euo pipefail

# ---------------------------------------------------------------------------
# Configuration — edit these, or override via environment variables.
# ---------------------------------------------------------------------------
FUNCTION_NAME="${FUNCTION_NAME:-serverless-data-pipeline}"
ACCOUNT_ID="${ACCOUNT_ID:-YOUR_ACCOUNT_ID}"
ROLE_NAME="${ROLE_NAME:-data-pipeline-role}"
S3_BUCKET="${S3_BUCKET:-YOUR_S3_BUCKET}"
DYNAMODB_TABLE="${DYNAMODB_TABLE:-YOUR_DYNAMODB_TABLE}"
RUNTIME="python3.11"
ZIP_FILE="pipeline.zip"

ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/${ROLE_NAME}"

echo "==> Deploying '${FUNCTION_NAME}'"

# ---------------------------------------------------------------------------
# Step 1 — Vendor dependencies into the current directory.
# The Lambda runtime already ships boto3, but we install it here so the zip
# is self-contained, exactly as the project spec asks.
# ---------------------------------------------------------------------------
echo "==> [1/4] Installing dependencies locally..."
pip install boto3 -t . --quiet

# ---------------------------------------------------------------------------
# Step 2 — Zip the deployment package.
# Exclude scripts, docs and config files — only code + deps belong in Lambda.
# ---------------------------------------------------------------------------
echo "==> [2/4] Building ${ZIP_FILE}..."
rm -f "${ZIP_FILE}"
zip -r "${ZIP_FILE}" . \
  --exclude "*.sh" \
  --exclude "*.md" \
  --exclude "iam_policy.json" \
  --exclude "__pycache__/*" \
  --exclude "sample_payload.json" \
  >/dev/null
echo "    Created ${ZIP_FILE}"

# ---------------------------------------------------------------------------
# Step 3 — Create the function on first deploy, or update it on later runs.
# We detect existence with `aws lambda get-function`.
# ---------------------------------------------------------------------------
if aws lambda get-function --function-name "${FUNCTION_NAME}" >/dev/null 2>&1; then
  echo "==> [3/4] Function exists — updating code..."
  aws lambda update-function-code \
    --function-name "${FUNCTION_NAME}" \
    --zip-file "fileb://${ZIP_FILE}"

  # Keep environment variables in sync on updates too.
  echo "==> [4/4] Syncing environment variables..."
  aws lambda update-function-configuration \
    --function-name "${FUNCTION_NAME}" \
    --environment "Variables={S3_BUCKET=${S3_BUCKET},DYNAMODB_TABLE=${DYNAMODB_TABLE}}" \
    --timeout 30 \
    --memory-size 256
else
  echo "==> [3/4] Function not found — creating it..."
  aws lambda create-function \
    --function-name "${FUNCTION_NAME}" \
    --runtime "${RUNTIME}" \
    --role "${ROLE_ARN}" \
    --handler lambda_function.lambda_handler \
    --zip-file "fileb://${ZIP_FILE}" \
    --environment "Variables={S3_BUCKET=${S3_BUCKET},DYNAMODB_TABLE=${DYNAMODB_TABLE}}" \
    --timeout 30 \
    --memory-size 256
  echo "==> [4/4] Function created."
fi

echo "==> Done. Next: wire an API Gateway HTTP API POST route to '${FUNCTION_NAME}'."
