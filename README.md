# Serverless Data Pipeline (ETL on AWS)

A fully serverless **ETL pipeline**: an HTTP endpoint receives JSON user-event
records, a Lambda function **cleans and validates** them, and the results are
loaded into **S3** (a raw + cleaned data lake) and **DynamoDB** (for fast,
structured queries). No servers to manage — you only pay per request.

---

## What this does

**ETL** stands for **Extract, Transform, Load** — the backbone pattern of data
engineering:

- **Extract** — pull raw data from a source (here, an HTTP POST body).
- **Transform** — validate and clean it (strip whitespace, normalise emails and
  timestamps, reject bad records).
- **Load** — write it to durable storage for analytics and querying.

This matters because real-world data is messy. A pipeline that validates and
normalises *at ingestion* keeps your downstream tables and dashboards clean and
trustworthy. Storing the **raw** copy in S3 means you can always re-process if
your transformation logic changes, while the **DynamoDB** table gives you
low-latency lookups by user.

---

## Architecture

```
        HTTP POST (JSON record)
                 |
                 v
        ┌─────────────────────┐
        │     API Gateway     │   receives raw JSON
        │     (HTTP API)      │
        └─────────┬───────────┘
                  |
                  v
        ┌─────────────────────┐
        │   Lambda ETL func   │   validate + clean
        │  lambda_function.py │
        └───┬─────────────┬───┘
            |             |
            v             v
   ┌────────────────┐  ┌────────────────────┐
   │   S3 bucket    │  │   DynamoDB table   │
   │  (data lake)   │  │   (user_events)    │
   │  raw/  +       │  │  pk: user_id       │
   │  cleaned/      │  │  sk: timestamp     │
   └────────────────┘  └────────────────────┘
```

---

## Prerequisites

- An **AWS account** with permissions to create Lambda, S3, DynamoDB, IAM, and
  API Gateway resources.
- The **AWS CLI** installed and configured (`aws configure`).
- **Python 3.x** locally (for packaging and the local test harness).

---

## AWS Resources to create manually

These are intentionally **not** automated — create them once in the console:

| # | Resource | Details |
|---|----------|---------|
| 1 | **S3 bucket** | Your data lake. Any globally-unique name, e.g. `my-org-data-lake`. |
| 2 | **DynamoDB table** | Name: `user_events`, partition key: `user_id` (String), sort key: `timestamp` (String). |
| 3 | **IAM role** | Name e.g. `data-pipeline-role`. Trust policy: Lambda. Attach the permissions from [`iam_policy.json`](./iam_policy.json) (replace the placeholders first). |
| 4 | **API Gateway** | An **HTTP API** with a `POST` route integrated with the Lambda (Lambda proxy integration). |

> In `iam_policy.json`, replace `YOUR_ACCOUNT_ID`, `YOUR_REGION`,
> `YOUR_S3_BUCKET`, and `YOUR_DYNAMODB_TABLE` with your real values.

---

## Deployment steps

1. **Fill in your values** in `deploy.sh` (or export them as env vars):
   `ACCOUNT_ID`, `S3_BUCKET`, `DYNAMODB_TABLE`, and the role name if you changed it.

2. **Deploy the Lambda:**
   ```bash
   bash deploy.sh
   ```
   The first run *creates* the function; later runs *update* its code and config.

3. **Wire API Gateway:** in the console, create an HTTP API, add a `POST`
   route (e.g. `/events`), and set the integration target to your
   `serverless-data-pipeline` Lambda. Deploy the API and copy its invoke URL.

---

## Testing

1. Put your API invoke URL into `test_pipeline.sh` (or export it):
   ```bash
   export API_ENDPOINT="https://abc123.execute-api.us-east-1.amazonaws.com/events"
   bash test_pipeline.sh
   ```
   Test 1 sends a valid record (expects **200**); Test 2 sends a record missing
   `email` (expects **400**).

2. **Verify the data landed:**
   - In **S3**, look under `raw/` and `cleaned/` for `*.json` objects.
   - In **DynamoDB**, open the `user_events` table → *Explore items*.

3. **Local testing (no AWS needed):**
   ```bash
   python3 lambda_function.py
   ```
   This runs a valid and an invalid payload through the handler. S3/DynamoDB
   writes are skipped automatically when the env vars are unset.

   See [`sample_payload.json`](./sample_payload.json) for example records.

---

## What to explore next

- **Query DynamoDB** by `user_id` to fetch a user's full event history, or add a
  Global Secondary Index on `event_type` to slice by event.
- **Analyse the S3 data lake with Amazon Athena** — point a table at the
  `cleaned/` prefix and run SQL over millions of JSON records, no servers.
- Add a **dead-letter queue** (SQS) for records that fail the load step.
- Stream new DynamoDB writes to analytics via **DynamoDB Streams**.

---

## Cleanup

To avoid ongoing charges, delete everything you created:

```bash
# Lambda
aws lambda delete-function --function-name serverless-data-pipeline

# DynamoDB table
aws dynamodb delete-table --table-name user_events

# S3 bucket (must be emptied first)
aws s3 rm s3://YOUR_S3_BUCKET --recursive
aws s3api delete-bucket --bucket YOUR_S3_BUCKET
```

Then, in the console, delete the **API Gateway** HTTP API and the
**IAM role** (`data-pipeline-role`).

---

*Built as an internship portfolio project — a real-world ETL pattern used by
data engineering teams everywhere.*
