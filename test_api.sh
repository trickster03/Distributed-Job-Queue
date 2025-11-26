#!/bin/bash

# Simple API test script

API_URL="${API_URL:-http://localhost:8000}"

echo "🧪 Testing Task Queue API at $API_URL"
echo ""

# 1. Health Check
echo "1️⃣ Health Check..."
curl -s "$API_URL/health" | python -m json.tool
echo ""
echo ""

# 2. Submit Job
echo "2️⃣ Submitting a job..."
JOB_RESPONSE=$(curl -s -X POST "$API_URL/jobs" \
  -H "Content-Type: application/json" \
  -H "X-User-ID: test-user" \
  -d '{
    "payload": {"task": "test_job", "value": 123},
    "idempotency_key": "test-key-'$(date +%s)'"
  }')

echo "$JOB_RESPONSE" | python -m json.tool
JOB_ID=$(echo "$JOB_RESPONSE" | python -c "import sys, json; print(json.load(sys.stdin)['job_id'])")
echo ""
echo "Job ID: $JOB_ID"
echo ""

# 3. Check Job Status
echo "3️⃣ Checking job status..."
sleep 2
curl -s "$API_URL/jobs/$JOB_ID" | python -m json.tool
echo ""
echo ""

# 4. Dashboard Data
echo "4️⃣ Dashboard statistics..."
curl -s "$API_URL/dashboard/data" | python -c "import sys, json; data = json.load(sys.stdin); print(json.dumps(data['stats'], indent=2))"
echo ""
echo ""

echo "✅ Test complete! Visit $API_URL for the dashboard"
