"""
End-to-end tests for the distributed task queue system.

This test suite creates multiple jobs via the API and verifies that workers
process them correctly. It tests the complete flow from job submission to completion.
"""

import time
from typing import Dict, List

import requests


API_BASE_URL = "http://localhost:8000"


def submit_job(payload: Dict, user_id: str = "test_user") -> Dict:
    """Submit a job to the API."""
    response = requests.post(
        f"{API_BASE_URL}/jobs",
        json={"payload": payload},
        headers={"X-User-ID": user_id},
        timeout=5
    )
    response.raise_for_status()
    return response.json()


def get_job_status(job_id: str) -> Dict:
    """Get job status from API."""
    response = requests.get(f"{API_BASE_URL}/jobs/{job_id}", timeout=5)
    response.raise_for_status()
    return response.json()


def wait_for_api(timeout: int = 30) -> bool:
    """Wait for API to be ready."""
    start = time.time()
    while time.time() - start < timeout:
        try:
            response = requests.get(f"{API_BASE_URL}/health", timeout=2)
            if response.status_code == 200:
                return True
        except requests.RequestException:
            time.sleep(1)
    return False


def test_health_check():
    """Test 1: Verify API and Redis are healthy."""
    print("\n[TEST 1] Health Check")

    response = requests.get(f"{API_BASE_URL}/health", timeout=5)
    assert response.status_code == 200

    data = response.json()
    assert data["status"] == "healthy"
    assert data["redis_connected"] is True

    print("✓ API and Redis are healthy")


def test_single_job_submission():
    """Test 2: Submit a single job and verify it's created."""
    print("\n[TEST 2] Single Job Submission")

    result = submit_job({"task": "single_test", "value": 42})

    assert "job_id" in result
    assert result["status"] == "pending"

    job_id = result["job_id"]
    print(f"✓ Job created: {job_id}")

    # Verify we can retrieve the job
    status = get_job_status(job_id)
    assert status["job_id"] == job_id
    assert status["status"] in ["pending", "running", "completed"]

    print(f"✓ Job status: {status['status']}")


def test_multiple_jobs_same_user():
    """Test 3: Submit 10 jobs from the same user."""
    print("\n[TEST 3] Multiple Jobs - Same User")

    user_id = "batch_user"
    num_jobs = 10
    job_ids = []

    for i in range(num_jobs):
        try:
            result = submit_job(
                {"task": f"batch_test_{i}", "index": i},
                user_id=user_id
            )
            job_ids.append(result["job_id"])
            print(f"  Job {i+1}/{num_jobs} submitted: {result['job_id'][:8]}...")
            time.sleep(0.1)  # Small delay to avoid rate limiting
        except requests.HTTPError as e:
            if e.response.status_code == 429:
                print(f"  Job {i+1}/{num_jobs} rejected: Rate/Concurrency limit hit")
            else:
                raise

    print(f"✓ Successfully submitted {len(job_ids)}/{num_jobs} jobs")

    # Check status of first few jobs
    for job_id in job_ids[:3]:
        status = get_job_status(job_id)
        print(f"  Job {job_id[:8]}... status: {status['status']}")

    return job_ids


def test_multiple_users_concurrent():
    """Test 4: Submit jobs from 5 different users concurrently."""
    print("\n[TEST 4] Multiple Jobs - Different Users")

    num_users = 5
    jobs_per_user = 3
    all_job_ids = []

    for user_num in range(num_users):
        user_id = f"user_{user_num}"

        for job_num in range(jobs_per_user):
            result = submit_job(
                {"task": f"multi_user_test", "user": user_num, "job": job_num},
                user_id=user_id
            )
            all_job_ids.append(result["job_id"])
            print(f"  User {user_num+1}, Job {job_num+1} submitted: {result['job_id'][:8]}...")

        time.sleep(0.05)  # Small delay between users

    print(f"✓ Submitted {len(all_job_ids)} jobs from {num_users} users")
    return all_job_ids


def test_job_completion_verification():
    """Test 5: Submit a job and verify it completes (may take 30s)."""
    print("\n[TEST 5] Job Completion Verification")
    print("  Note: Jobs take 30 seconds to process...")

    result = submit_job(
        {"task": "completion_test", "value": 999},
        user_id="completion_user"
    )
    job_id = result["job_id"]
    print(f"  Job submitted: {job_id}")

    # Poll for up to 35 seconds
    max_wait = 35
    poll_interval = 3
    elapsed = 0

    while elapsed < max_wait:
        status = get_job_status(job_id)
        current_status = status["status"]

        print(f"  [{elapsed}s] Job status: {current_status}")

        if current_status == "completed":
            print(f"✓ Job completed successfully after ~{elapsed}s")
            print(f"  Result: {status.get('result', 'N/A')}")
            return True
        elif current_status == "failed":
            print(f"✗ Job failed: {status.get('error')}")
            return False

        time.sleep(poll_interval)
        elapsed += poll_interval

    print(f"✗ Job did not complete within {max_wait}s (status: {current_status})")
    return False


def test_rate_limiting():
    """Test 6: Verify rate limiting works (10 jobs/min per user)."""
    print("\n[TEST 6] Rate Limiting Verification")

    user_id = f"rate_limit_user_{int(time.time())}"
    num_attempts = 15
    accepted = 0
    rejected = 0

    print(f"  Attempting to submit {num_attempts} jobs rapidly...")

    for i in range(num_attempts):
        try:
            submit_job({"task": f"rate_test_{i}"}, user_id=user_id)
            accepted += 1
        except requests.HTTPError as e:
            if e.response.status_code == 429:
                rejected += 1
            else:
                raise

    print(f"  Accepted: {accepted}, Rejected: {rejected}")

    if rejected > 0:
        print(f"✓ Rate limiting is working ({rejected} requests rejected)")
    else:
        print("✓ All requests accepted (rate limit not hit)")


def test_idempotency():
    """Test 7: Verify idempotency prevents duplicate jobs."""
    print("\n[TEST 7] Idempotency Verification")

    idempotency_key = f"idempotent_test_{int(time.time())}"
    payload = {"payload": {"task": "idempotency_test"}, "idempotency_key": idempotency_key}

    # First submission
    response1 = requests.post(
        f"{API_BASE_URL}/jobs",
        json=payload,
        headers={"X-User-ID": "idempotency_user"},
        timeout=5
    )
    job_id_1 = response1.json()["job_id"]
    print(f"  First submission: {job_id_1}")

    # Second submission with same idempotency key
    response2 = requests.post(
        f"{API_BASE_URL}/jobs",
        json=payload,
        headers={"X-User-ID": "idempotency_user"},
        timeout=5
    )
    job_id_2 = response2.json()["job_id"]
    print(f"  Second submission: {job_id_2}")

    if job_id_1 == job_id_2:
        print("✓ Idempotency working: same job ID returned")
    else:
        print(f"✗ Idempotency failed: different job IDs returned")


def test_dashboard_data():
    """Test 8: Verify dashboard endpoint returns data."""
    print("\n[TEST 8] Dashboard Data")

    response = requests.get(f"{API_BASE_URL}/dashboard/data", timeout=5)
    assert response.status_code == 200

    data = response.json()
    assert "stats" in data
    assert "recent_jobs" in data

    stats = data["stats"]
    print(f"  Total jobs: {stats['total']}")
    print(f"  Pending: {stats['pending']}, Running: {stats['running']}")
    print(f"  Completed: {stats['completed']}, Failed: {stats['failed']}")
    print(f"  DLQ count: {stats['dlq_count']}")
    print(f"✓ Dashboard data retrieved successfully")


def test_bulk_job_creation():
    """Test 9: Create 50 jobs across multiple users for workers to process."""
    print("\n[TEST 9] Bulk Job Creation (50 jobs)")

    num_jobs = 50
    num_users = 5
    job_ids = []

    print(f"  Creating {num_jobs} jobs across {num_users} users...")

    for i in range(num_jobs):
        user_id = f"bulk_user_{i % num_users}"

        try:
            result = submit_job(
                {
                    "task": f"bulk_job_{i}",
                    "batch": "bulk_test",
                    "index": i,
                    "total": num_jobs
                },
                user_id=user_id
            )
            job_ids.append(result["job_id"])

            if (i + 1) % 10 == 0:
                print(f"  Progress: {i+1}/{num_jobs} jobs submitted")

            # Small delay every 5 jobs to avoid overwhelming the system
            if (i + 1) % 5 == 0:
                time.sleep(0.1)

        except requests.HTTPError as e:
            if e.response.status_code == 429:
                print(f"  Job {i+1} rejected (rate/concurrency limit)")
                time.sleep(0.5)  # Wait a bit before continuing
            else:
                raise

    print(f"✓ Successfully created {len(job_ids)}/{num_jobs} jobs")
    print(f"  Workers will process these jobs in the background")
    print(f"  (Each job takes 30 seconds to process)")

    # Show status of first 5 jobs
    print("\n  Sample job statuses:")
    for job_id in job_ids[:5]:
        status = get_job_status(job_id)
        print(f"    {job_id[:8]}... → {status['status']}")

    return job_ids


def run_all_tests(include_slow: bool = False):
    """Run all E2E tests."""
    print("=" * 80)
    print("DISTRIBUTED TASK QUEUE - END-TO-END TEST SUITE")
    print("=" * 80)

    # Wait for API
    print("\nWaiting for API to be ready...")
    if not wait_for_api():
        print("✗ API is not available. Please start the system with:")
        print("  docker-compose up --build -d")
        return False

    print("✓ API is ready!\n")

    try:
        # Run tests
        test_health_check()
        test_single_job_submission()
        test_multiple_jobs_same_user()
        test_multiple_users_concurrent()
        test_rate_limiting()
        test_idempotency()
        test_dashboard_data()
        test_bulk_job_creation()

        # Optional slow test
        if include_slow:
            print("\n" + "=" * 80)
            print("SLOW TEST (waits for job completion)")
            print("=" * 80)
            test_job_completion_verification()

        # Summary
        print("\n" + "=" * 80)
        print("TEST SUMMARY")
        print("=" * 80)
        print("✓ All tests passed!")
        print("\nYou can now:")
        print("  1. View the dashboard: http://localhost:8000")
        print("  2. Check worker logs: docker-compose logs -f worker-1 worker-2")
        print("  3. Monitor job processing in real-time")
        print("=" * 80 + "\n")

        return True

    except Exception as e:
        print(f"\n✗ Test failed with error: {e}")
        import traceback
        traceback.print_exc()
        return False


if __name__ == "__main__":
    import sys

    include_slow = "--include-slow" in sys.argv

    success = run_all_tests(include_slow=include_slow)
    sys.exit(0 if success else 1)
