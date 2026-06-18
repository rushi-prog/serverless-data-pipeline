"""
Serverless Data Pipeline — Lambda ETL Function
================================================

This function is the heart of an ETL (Extract, Transform, Load) pipeline:

    API Gateway (HTTP POST)  ->  THIS Lambda  ->  S3 data lake + DynamoDB

What it does on every invocation:
    1. Extract   - parse the JSON body delivered by API Gateway
    2. Validate  - reject malformed records with an HTTP 400
    3. Transform - clean/normalise the record (whitespace, email, timestamp)
    4. Load      - write raw + cleaned JSON to S3, and the record to DynamoDB
    5. Respond   - return an HTTP 200 with the record ID

Resource names are supplied via environment variables so nothing is hardcoded:
    S3_BUCKET       - the data lake bucket
    DYNAMODB_TABLE  - the structured-query table (default: user_events)
"""

import json
import os
import re
import uuid
from datetime import datetime, timezone
from decimal import Decimal

# ---------------------------------------------------------------------------
# Configuration (read once at cold start, reused across warm invocations)
# ---------------------------------------------------------------------------
S3_BUCKET = os.environ.get("S3_BUCKET")
DYNAMODB_TABLE = os.environ.get("DYNAMODB_TABLE", "user_events")
PIPELINE_VERSION = "1.0"

# Fields that must be present and non-empty on every incoming record.
REQUIRED_FIELDS = ("user_id", "email", "event_type", "timestamp")

# Boto3 clients are created lazily and cached. Importing boto3 lazily means
# the local test harness (__main__) runs even on a machine without boto3
# installed, since it never touches AWS. In Lambda, boto3 is always present.
_clients = {}


def _s3_client():
    """Return a cached boto3 S3 client, creating it on first use."""
    if "s3" not in _clients:
        import boto3  # imported here so local testing needs no boto3 install

        _clients["s3"] = boto3.client("s3")
    return _clients["s3"]


def _dynamodb_resource():
    """Return a cached boto3 DynamoDB resource, creating it on first use."""
    if "dynamodb" not in _clients:
        import boto3

        _clients["dynamodb"] = boto3.resource("dynamodb")
    return _clients["dynamodb"]


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def _utc_now_iso() -> str:
    """Current time as an ISO8601 UTC string (e.g. 2026-06-16T12:34:56+00:00)."""
    return datetime.now(timezone.utc).isoformat()


def _normalise_timestamp(raw: str) -> str:
    """
    Parse an incoming timestamp and re-emit it as ISO8601 UTC.

    Accepts values ending in 'Z' (common JSON convention) as well as values
    that already carry an offset. Falls back to raising ValueError so the
    caller can return a 400.
    """
    raw = raw.strip()
    # datetime.fromisoformat (Py3.11) does not accept a trailing 'Z',
    # so translate it to the explicit +00:00 offset first.
    candidate = raw.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(candidate)
    # If the value carried no timezone, assume it was already UTC.
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    # Normalise to UTC regardless of the original offset.
    return parsed.astimezone(timezone.utc).isoformat()


class ValidationError(Exception):
    """Raised when an incoming record fails validation -> becomes an HTTP 400."""


# ---------------------------------------------------------------------------
# Extract
# ---------------------------------------------------------------------------
def parse_body(event: dict) -> dict:
    """
    Pull the JSON payload out of an API Gateway event.

    API Gateway (both REST and HTTP API) delivers the request body as a string
    under event["body"]. When invoked directly (e.g. local tests or the AWS
    console "Test" button) the event may already be the payload itself.
    """
    body = event.get("body", event) if isinstance(event, dict) else event

    if isinstance(body, str):
        try:
            return json.loads(body)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"Request body is not valid JSON: {exc}") from exc

    if isinstance(body, dict):
        return body

    raise ValidationError("Unsupported request body type.")


# ---------------------------------------------------------------------------
# Validate
# ---------------------------------------------------------------------------
def validate(record: dict) -> None:
    """Enforce the schema rules. Raises ValidationError on the first problem."""
    # 1. Required fields must be present and non-empty.
    for field in REQUIRED_FIELDS:
        value = record.get(field)
        if value is None or (isinstance(value, str) and value.strip() == ""):
            raise ValidationError(f"Missing required field: '{field}'")

    # 2. Email must look like an email (cheap '@' check per the spec).
    if "@" not in str(record["email"]):
        raise ValidationError("Field 'email' must contain '@'.")

    # 3. amount, if present, must be a number >= 0.
    if "amount" in record and record["amount"] is not None:
        try:
            amount = float(record["amount"])
        except (TypeError, ValueError) as exc:
            raise ValidationError("Field 'amount' must be a number.") from exc
        if amount < 0:
            raise ValidationError("Field 'amount' must be >= 0.")


# ---------------------------------------------------------------------------
# Transform
# ---------------------------------------------------------------------------
def clean(record: dict) -> dict:
    """
    Return a normalised copy of the record.

    - strips whitespace from every string field
    - lowercases the email
    - re-formats the timestamp to ISO8601 UTC
    - adds processed_at and pipeline_version
    """
    cleaned = {}
    for key, value in record.items():
        # Strip whitespace from all string values; copy others as-is.
        cleaned[key] = value.strip() if isinstance(value, str) else value

    cleaned["email"] = cleaned["email"].lower()
    cleaned["timestamp"] = _normalise_timestamp(str(cleaned["timestamp"]))
    cleaned["processed_at"] = _utc_now_iso()
    cleaned["pipeline_version"] = PIPELINE_VERSION
    return cleaned


# ---------------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------------
def _s3_safe(value: str) -> str:
    """Make a string safe to embed in an S3 key (no slashes/colons)."""
    return re.sub(r"[^A-Za-z0-9._-]", "_", value)


def save_to_s3(prefix: str, record: dict, ts: str, record_id: str) -> str:
    """
    Write a JSON object to S3 under '{prefix}/{timestamp}_{id}.json'.

    Returns the key that was written. Skipped entirely (returns "") when no
    bucket is configured — handy for local testing without AWS.
    """
    if not S3_BUCKET:
        print("S3_BUCKET not set — skipping S3 write (local mode).")
        return ""

    key = f"{prefix}/{_s3_safe(ts)}_{_s3_safe(record_id)}.json"
    _s3_client().put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=json.dumps(record, default=str).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Wrote s3://{S3_BUCKET}/{key}")
    return key


def _to_dynamo_friendly(value):
    """DynamoDB rejects float; convert floats to Decimal recursively."""
    if isinstance(value, float):
        # via str() to avoid binary float artefacts (e.g. 0.1)
        return Decimal(str(value))
    if isinstance(value, list):
        return [_to_dynamo_friendly(v) for v in value]
    if isinstance(value, dict):
        return {k: _to_dynamo_friendly(v) for k, v in value.items()}
    return value


def save_to_dynamodb(record: dict) -> None:
    """
    Write the cleaned record to DynamoDB.

    The write is idempotent: PutItem on the same (user_id, timestamp) key
    simply overwrites with identical data, so re-processing is safe.
    """
    if not DYNAMODB_TABLE or os.environ.get("SKIP_DYNAMO") == "1":
        print("DynamoDB write skipped (local mode).")
        return

    table = _dynamodb_resource().Table(DYNAMODB_TABLE)
    table.put_item(Item=_to_dynamo_friendly(record))
    print(f"Wrote record to DynamoDB table '{DYNAMODB_TABLE}'.")


# ---------------------------------------------------------------------------
# HTTP response helper
# ---------------------------------------------------------------------------
def _response(status: int, payload: dict) -> dict:
    """Shape a response that API Gateway (proxy integration) understands."""
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(payload),
    }


# ---------------------------------------------------------------------------
# Lambda entry point
# ---------------------------------------------------------------------------
def lambda_handler(event, context):
    """Orchestrate Extract -> Validate -> Transform -> Load -> Respond."""
    try:
        record = parse_body(event)
        validate(record)
    except ValidationError as exc:
        # Bad input -> 400 so the caller knows to fix their payload.
        print(f"Validation failed: {exc}")
        return _response(400, {"error": str(exc)})

    cleaned = clean(record)

    # A stable record id: prefer an explicit one, else derive from the
    # natural key so re-sends collide (idempotent), else fall back to uuid.
    record_id = (
        record.get("id")
        or f"{cleaned['user_id']}_{cleaned['timestamp']}"
        or uuid.uuid4().hex
    )
    ts = cleaned["timestamp"]

    try:
        raw_key = save_to_s3("raw", record, ts, record_id)
        cleaned_key = save_to_s3("cleaned", cleaned, ts, record_id)
        save_to_dynamodb(cleaned)
    except Exception as exc:  # noqa: BLE001 - surface any AWS error as a 500
        print(f"Load step failed: {exc}")
        return _response(500, {"error": "Failed to persist record.", "detail": str(exc)})

    return _response(
        200,
        {
            "message": "Record processed successfully.",
            "record_id": record_id,
            "s3_raw_key": raw_key,
            "s3_cleaned_key": cleaned_key,
        },
    )


# ---------------------------------------------------------------------------
# Local testing entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    # Run without AWS: `python3 lambda_function.py`
    # S3 writes skip automatically when S3_BUCKET is unset; we set SKIP_DYNAMO
    # here so the DynamoDB write is skipped too (no boto3/credentials needed).
    os.environ["SKIP_DYNAMO"] = "1"

    print("== Local test: valid payload ==")
    valid_event = {
        "body": json.dumps(
            {
                "user_id": "  u123 ",
                "email": "  Test@Example.COM ",
                "event_type": " purchase ",
                "amount": 49.99,
                "timestamp": "2026-06-16T09:30:00Z",
                "metadata": {"source": "web", "campaign": "summer"},
            }
        )
    }
    print(json.dumps(lambda_handler(valid_event, None), indent=2))

    print("\n== Local test: invalid payload (missing email) ==")
    invalid_event = {
        "body": json.dumps(
            {
                "user_id": "u999",
                "event_type": "page_view",
                "timestamp": "2026-06-16T09:30:00Z",
            }
        )
    }
    print(json.dumps(lambda_handler(invalid_event, None), indent=2))
