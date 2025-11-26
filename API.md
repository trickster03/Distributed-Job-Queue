# API Documentation

Complete REST API documentation for the Distributed Task Queue System.

---

## Base URL

```
http://localhost:8000
```

When deployed, replace with your domain (e.g., `https://your-app.railway.app`)

---

## Authentication

Currently uses header-based user identification. For production, implement JWT or OAuth2.

**Required Headers:**
- `X-User-ID` - User/tenant identifier (defaults to `"default"`)
- `Content-Type: application/json` - For POST requests

**Optional Headers:**
- `X-Trace-ID` - Custom trace ID for distributed tracing (auto-generated if not provided)

---

## Endpoints

### 1. Submit Job

Create and enqueue a new job for processing.

**Request:**
```http
POST /jobs
Content-Type: application/json
X-User-ID: user123
```

**Body:**
```json
{
    "payload": {
        "task": "process_data",
        "value": 42,
        "nested": {
            "key": "value"
        }
    },
    "idempotency_key": "unique-key-123",
    "priority": "normal"
}
```

**Parameters:**

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `payload` | object | Yes | Arbitrary JSON data for job processing |
| `idempotency_key` | string | No | Unique key to prevent duplicate submissions (24h TTL) |
| `priority` | string | No | Job priority: `"low"`, `"normal"`, `"high"` (default: `"normal"`) |

**Response (201 Created):**
```json
{
    "job_id": "550e8400-e29b-41d4-a716-446655440000",
    "status": "pending",
    "trace_id": "trace-123",
    "message": "Job submitted successfully"
}
```

**Error Responses:**

| Code | Description | Example |
|------|-------------|---------|
| `422` | Invalid payload (empty or malformed) | `{"error": "Validation error", "detail": "Payload cannot be empty"}` |
| `429` | Rate limit exceeded (>10 jobs/min) | `{"error": "Rate limit exceeded", "detail": "too many jobs per minute"}` |
| `429` | Concurrency limit exceeded (>5 concurrent) | `{"error": "Concurrency limit exceeded", "detail": "too many active jobs"}` |

**Example with curl:**
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-User-ID: user123" \
  -d '{
    "payload": {"task": "process_data", "value": 42},
    "idempotency_key": "unique-key-123"
  }'
```

---

### 2. Get Job Status

Retrieve the current status and details of a specific job.

**Request:**
```http
GET /jobs/{job_id}
```

**Path Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `job_id` | string (UUID) | Unique job identifier returned from job submission |

**Response (200 OK):**
```json
{
    "job_id": "550e8400-e29b-41d4-a716-446655440000",
    "status": "completed",
    "payload": {
        "task": "process_data",
        "value": 42
    },
    "result": "{\"status\": \"completed\", \"duration\": 30}",
    "error": null,
    "retries": 0,
    "created_at": "2025-01-26T10:00:00",
    "started_at": "2025-01-26T10:00:05",
    "completed_at": "2025-01-26T10:00:35",
    "trace_id": "trace-123"
}
```

**Response Fields:**

| Field | Type | Description |
|-------|------|-------------|
| `job_id` | string | Unique job identifier |
| `status` | string | Job status: `"pending"`, `"running"`, `"completed"`, `"failed"` |
| `payload` | object | Original job data submitted |
| `result` | string \| null | Job result (JSON string) if completed |
| `error` | string \| null | Error message if failed |
| `retries` | integer | Number of retry attempts |
| `created_at` | string (ISO 8601) | Job creation timestamp |
| `started_at` | string (ISO 8601) \| null | Job start timestamp |
| `completed_at` | string (ISO 8601) \| null | Job completion timestamp |
| `trace_id` | string | Trace ID for distributed tracing |

**Error Responses:**

| Code | Description | Example |
|------|-------------|---------|
| `404` | Job not found | `{"error": "Job not found", "detail": "Job 123-abc not found"}` |

**Example with curl:**
```bash
curl http://localhost:8000/jobs/550e8400-e29b-41d4-a716-446655440000
```

---

### 3. Health Check

Check API and Redis connectivity status.

**Request:**
```http
GET /health
```

**Response (200 OK):**
```json
{
    "status": "healthy",
    "redis_connected": true,
    "timestamp": "2025-01-26T10:00:00",
    "version": "0.1.0"
}
```

**Response Fields:**

| Field | Type | Description |
|-------|------|-------------|
| `status` | string | Overall health status: `"healthy"` or `"unhealthy"` |
| `redis_connected` | boolean | Redis connection status |
| `timestamp` | string (ISO 8601) | Current server time |
| `version` | string | API version |

**Error Responses:**

| Code | Description | Example |
|------|-------------|---------|
| `503` | Service unavailable (Redis connection failed) | `{"error": "Service unavailable", "detail": "Redis connection failed"}` |

**Example with curl:**
```bash
curl http://localhost:8000/health
```

---

### 4. Get Dashboard Data

Retrieve aggregated statistics and recent jobs for the dashboard UI.

**Request:**
```http
GET /dashboard/data
```

**Response (200 OK):**
```json
{
    "stats": {
        "pending": 5,
        "running": 2,
        "completed": 150,
        "failed": 3,
        "total": 160,
        "dlq_count": 3
    },
    "recent_jobs": [
        {
            "job_id": "550e8400-...",
            "status": "completed",
            "payload": {"task": "process_data"},
            "result": "{\"status\": \"completed\"}",
            "error": null,
            "retries": 0,
            "created_at": "2025-01-26T10:00:00",
            "started_at": "2025-01-26T10:00:05",
            "completed_at": "2025-01-26T10:00:35",
            "trace_id": "trace-123"
        }
    ],
    "timestamp": "2025-01-26T10:00:00"
}
```

**Response Fields:**

| Field | Type | Description |
|-------|------|-------------|
| `stats.pending` | integer | Number of jobs waiting to be processed |
| `stats.running` | integer | Number of jobs currently being processed |
| `stats.completed` | integer | Number of successfully completed jobs |
| `stats.failed` | integer | Number of failed jobs |
| `stats.total` | integer | Total number of jobs in the system |
| `stats.dlq_count` | integer | Number of jobs in Dead Letter Queue |
| `recent_jobs` | array | Last 20 jobs (sorted by creation time, newest first) |
| `timestamp` | string (ISO 8601) | Response generation time |

**Example with curl:**
```bash
curl http://localhost:8000/dashboard/data
```

---

### 5. Dashboard UI

Access the interactive web dashboard.

**Request:**
```http
GET /
```

**Response:** HTML page with real-time job statistics

Opens in browser at: [http://localhost:8000](http://localhost:8000)

---

## Job Status Lifecycle

Jobs progress through the following states:

```
PENDING → RUNNING → COMPLETED
                 ↓
                FAILED (→ DLQ if retries exhausted)
```

### State Descriptions

| Status | Description | Next State |
|--------|-------------|------------|
| `pending` | Job queued, waiting for worker | `running` |
| `running` | Job currently being processed by worker | `completed` or `failed` |
| `completed` | Job finished successfully | Terminal state |
| `failed` | Job failed and retries exhausted | Terminal state (moved to DLQ) |

---

## Rate Limiting

### Limits

- **Rate limit**: 10 jobs per minute per user
- **Concurrency limit**: 5 concurrent jobs per user

### Response

When limits are exceeded, the API returns:

```json
{
    "error": "Rate limit exceeded",
    "detail": "Rate limit exceeded: too many jobs per minute",
    "trace_id": "trace-123"
}
```

**Status Code:** `429 Too Many Requests`

### How It Works

1. **Rate Limiting**: Sliding window counter per user
   - Counter increments on each job submission
   - Counter resets after 60 seconds
   - Rejects jobs if counter > 10

2. **Concurrency Limiting**: Active job tracking
   - Tracks running jobs per user in Redis set
   - Rejects new jobs if active count >= 5
   - Cleans up on job completion/failure

---

## Idempotency

### Purpose

Prevents duplicate job submissions when the same request is made multiple times.

### Usage

Include an `idempotency_key` in the job submission:

```json
{
    "payload": {"task": "critical_operation"},
    "idempotency_key": "order-123-payment"
}
```

### Behavior

- First request with key: Creates new job, returns `job_id`
- Subsequent requests with same key (within 24 hours): Returns same `job_id`, does not create duplicate
- After 24 hours: Key expires, new job can be created

**Example:**
```bash
# First request
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-User-ID: user123" \
  -d '{"payload": {"task": "payment"}, "idempotency_key": "pay-123"}'
# Response: {"job_id": "abc-123", "status": "pending"}

# Duplicate request (within 24 hours)
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-User-ID": "user123" \
  -d '{"payload": {"task": "payment"}, "idempotency_key": "pay-123"}'
# Response: {"job_id": "abc-123", "status": "pending", "message": "Job already submitted (idempotent)"}
```

---

## Trace IDs

### Purpose

Unique identifiers for distributed tracing and log correlation.

### Automatic Generation

If not provided, a UUID is auto-generated:
```json
{
    "trace_id": "550e8400-e29b-41d4-a716-446655440000"
}
```

### Custom Trace IDs

Provide your own trace ID via header:

```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-Trace-ID: my-custom-trace-123" \
  -H "X-User-ID: user123" \
  -d '{"payload": {"task": "test"}}'
```

### Log Correlation

All logs include the trace ID:
```json
{
    "timestamp": "2025-01-26T10:00:00",
    "message": "Job submitted",
    "trace_id": "my-custom-trace-123",
    "job_id": "abc-123"
}
```

---

## Error Handling

### Standard Error Response

```json
{
    "error": "Error type",
    "detail": "Detailed error message",
    "trace_id": "trace-123"
}
```

### HTTP Status Codes

| Code | Meaning | Common Causes |
|------|---------|---------------|
| `200` | OK | Successful GET request |
| `201` | Created | Successful job submission |
| `404` | Not Found | Job ID doesn't exist |
| `422` | Unprocessable Entity | Invalid payload (empty/malformed) |
| `429` | Too Many Requests | Rate or concurrency limit exceeded |
| `500` | Internal Server Error | Unexpected server error |
| `503` | Service Unavailable | Redis connection failed |

---

## Examples

### Complete Job Submission Flow

```bash
# 1. Submit job
JOB_RESPONSE=$(curl -s -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-User-ID: user123" \
  -d '{"payload": {"task": "process_data", "value": 42}}')

# Extract job ID
JOB_ID=$(echo $JOB_RESPONSE | jq -r '.job_id')
echo "Job ID: $JOB_ID"

# 2. Poll job status
while true; do
  STATUS=$(curl -s http://localhost:8000/jobs/$JOB_ID | jq -r '.status')
  echo "Status: $STATUS"

  if [ "$STATUS" = "completed" ] || [ "$STATUS" = "failed" ]; then
    break
  fi

  sleep 5
done

# 3. Get final result
curl -s http://localhost:8000/jobs/$JOB_ID | jq
```

### Test Rate Limiting

```bash
# Submit 15 jobs rapidly (limit is 10/min)
for i in {1..15}; do
  RESPONSE=$(curl -s -w "\n%{http_code}" -X POST http://localhost:8000/jobs \
    -H "Content-Type: application/json" \
    -H "X-User-ID: rate_test_user" \
    -d "{\"payload\": {\"task\": \"test_$i\"}}")

  HTTP_CODE=$(echo "$RESPONSE" | tail -n 1)
  echo "Request $i: HTTP $HTTP_CODE"
done

# Expected: First 10 return 201, remaining 5 return 429
```

### Test Idempotency

```bash
# Submit same job twice with idempotency key
KEY="idempotent-test-$(date +%s)"

JOB1=$(curl -s -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-User-ID: user123" \
  -d "{\"payload\": {\"task\": \"test\"}, \"idempotency_key\": \"$KEY\"}")

sleep 1

JOB2=$(curl -s -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "X-User-ID: user123" \
  -d "{\"payload\": {\"task\": \"test\"}, \"idempotency_key\": \"$KEY\"}")

# Both should return same job_id
echo "Job 1 ID: $(echo $JOB1 | jq -r '.job_id')"
echo "Job 2 ID: $(echo $JOB2 | jq -r '.job_id')"
```

---

## Python Client Example

```python
import requests
import time
from typing import Dict, Any

class TaskQueueClient:
    def __init__(self, base_url: str, user_id: str):
        self.base_url = base_url
        self.user_id = user_id

    def submit_job(self, payload: Dict[str, Any], idempotency_key: str = None) -> Dict:
        """Submit a new job."""
        headers = {
            "Content-Type": "application/json",
            "X-User-ID": self.user_id
        }

        data = {"payload": payload}
        if idempotency_key:
            data["idempotency_key"] = idempotency_key

        response = requests.post(
            f"{self.base_url}/jobs",
            json=data,
            headers=headers
        )
        response.raise_for_status()
        return response.json()

    def get_job_status(self, job_id: str) -> Dict:
        """Get job status."""
        response = requests.get(f"{self.base_url}/jobs/{job_id}")
        response.raise_for_status()
        return response.json()

    def wait_for_completion(self, job_id: str, timeout: int = 300) -> Dict:
        """Poll job until completed or failed."""
        start_time = time.time()

        while time.time() - start_time < timeout:
            job = self.get_job_status(job_id)

            if job["status"] in ["completed", "failed"]:
                return job

            time.sleep(5)

        raise TimeoutError(f"Job {job_id} did not complete within {timeout}s")


# Usage
client = TaskQueueClient("http://localhost:8000", "user123")

# Submit job
job = client.submit_job({"task": "process_data", "value": 42})
print(f"Job submitted: {job['job_id']}")

# Wait for completion
result = client.wait_for_completion(job["job_id"])
print(f"Job completed: {result['status']}")
print(f"Result: {result.get('result')}")
```

---

## Testing

### Automated Test Script

Run the comprehensive E2E test (creates multiple jobs via API for workers to process):

```bash
python tests/test_e2e.py
```

This validates all API endpoints, rate limiting, concurrency control, idempotency, and creates 50+ jobs for workers to process in the background.

### Interactive Testing

Use the API documentation UI (if OpenAPI/Swagger enabled):

```
http://localhost:8000/docs
```

Or access the Redoc documentation:

```
http://localhost:8000/redoc
```

---

## Support

For issues or questions:
- Check the main [README.md](README.md) for system overview
- Run `python tests/test_e2e.py` to validate your setup
- Review Docker logs: `docker-compose logs -f api`

---

## Version History

- **v0.1.0** (2025-01-26): Initial release
  - REST API with job submission and status endpoints
  - Rate limiting and concurrency control
  - Idempotency support
  - Dashboard data endpoint
  - Health check endpoint
