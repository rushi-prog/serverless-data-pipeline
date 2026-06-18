#!/usr/bin/env bash
#
# test_pipeline.sh — smoke-test the deployed pipeline end to end.
#
# Replace YOUR_API_ENDPOINT with your API Gateway invoke URL (the POST route),
# or export it:  export API_ENDPOINT="https://abc123.execute-api.us-east-1.amazonaws.com/events"
#
# Test 1 sends a valid record and expects HTTP 200.
# Test 2 sends a record missing 'email' and expects HTTP 400.

set -uo pipefail

API_ENDPOINT="${API_ENDPOINT:-YOUR_API_ENDPOINT}"

if [[ "${API_ENDPOINT}" == "YOUR_API_ENDPOINT" ]]; then
  echo "ERROR: set your endpoint first — edit this file or run:"
  echo "       export API_ENDPOINT='https://...execute-api...amazonaws.com/events'"
  exit 1
fi

pass=0
fail=0

# ---------------------------------------------------------------------------
# Test 1 — valid payload, expect 200
# ---------------------------------------------------------------------------
echo "==> Test 1: valid payload (expect HTTP 200)"
status=$(curl -s -o /tmp/pipeline_resp1.json -w "%{http_code}" \
  -X POST "${API_ENDPOINT}" \
  -H "Content-Type: application/json" \
  -d '{
        "user_id": "u123",
        "email": "Jane.Doe@Example.com",
        "event_type": "purchase",
        "amount": 49.99,
        "timestamp": "2026-06-16T09:30:00Z",
        "metadata": {"source": "web", "campaign": "summer_sale"}
      }')

echo "    HTTP ${status}"
echo "    Response: $(cat /tmp/pipeline_resp1.json)"
if [[ "${status}" == "200" ]]; then
  echo "    PASS ✅"
  pass=$((pass + 1))
else
  echo "    FAIL ❌ (expected 200)"
  fail=$((fail + 1))
fi

echo

# ---------------------------------------------------------------------------
# Test 2 — invalid payload (missing email), expect 400
# ---------------------------------------------------------------------------
echo "==> Test 2: invalid payload, missing 'email' (expect HTTP 400)"
status=$(curl -s -o /tmp/pipeline_resp2.json -w "%{http_code}" \
  -X POST "${API_ENDPOINT}" \
  -H "Content-Type: application/json" \
  -d '{
        "user_id": "u999",
        "event_type": "page_view",
        "timestamp": "2026-06-16T09:31:00Z"
      }')

echo "    HTTP ${status}"
echo "    Response: $(cat /tmp/pipeline_resp2.json)"
if [[ "${status}" == "400" ]]; then
  echo "    PASS ✅"
  pass=$((pass + 1))
else
  echo "    FAIL ❌ (expected 400)"
  fail=$((fail + 1))
fi

echo
echo "==> Results: ${pass} passed, ${fail} failed"
[[ "${fail}" -eq 0 ]] && exit 0 || exit 1
