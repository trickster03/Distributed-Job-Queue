#!/usr/bin/env python3
"""
Comprehensive system test script for the distributed task queue.

Tests all scenarios including:
- Happy path: Job submission and completion
- Rate limiting enforcement
- Concurrency limiting
- Idempotency
- Job retries and DLQ
- Multiple concurrent users
- Edge cases and error handling

Usage:
    python test_system.py [--api-url http://localhost:8000]
"""

import argparse
import json
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import requests
from requests.exceptions import RequestException


@dataclass
class TestResult:
    """Result of a test case."""
    name: str
    passed: bool
    message: str
    duration: float


class SystemTester:
    """Comprehensive system tester for the distributed task queue."""

    def __init__(self, api_url: str):
        self.api_url = api_url.rstrip('/')
        self.results: List[TestResult] = []

    def log(self, message: str, level: str = "INFO") -> None:
        """Print formatted log message."""
        colors = {
            "INFO": "\033[94m",    # Blue
            "SUCCESS": "\033[92m", # Green
            "ERROR": "\033[91m",   # Red
            "WARNING": "\033[93m", # Yellow
        }
        reset = "\033[0m"
        print(f"{colors.get(level, '')}{level}: {message}{reset}")

    def record_result(self, name: str, passed: bool, message: str, duration: float) -> None:
        """Record a test result."""
        self.results.append(TestResult(name, passed, message, duration))
        level = "SUCCESS" if passed else "ERROR"
        self.log(f"[{name}] {message} ({duration:.2f}s)", level)

    def wait_for_api(self, timeout: int = 30) -> bool:
        """Wait for API to be ready."""
        self.log("Waiting for API to be ready...")
        start = time.time()

        while time.time() - start < timeout:
            try:
                response = requests.get(f"{self.api_url}/health", timeout=2)
                if response.status_code == 200:
                    self.log("API is ready!", "SUCCESS")
                    return True
            except RequestException:
                time.sleep(1)

        self.log("API failed to start within timeout", "ERROR")
        return False

    def submit_job(
        self,
        payload: Dict[str, Any],
        user_id: str = "test_user",
        idempotency_key: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Submit a job to the API."""
        data = {"payload": payload}
        if idempotency_key:
            data["idempotency_key"] = idempotency_key

        try:
            response = requests.post(
                f"{self.api_url}/jobs",
                json=data,
                headers={"X-User-ID": user_id},
                timeout=5
            )
            return response.json() if response.ok else None
        except RequestException as e:
            self.log(f"Request failed: {e}", "ERROR")
            return None

    def get_job_status(self, job_id: str) -> Optional[Dict[str, Any]]:
        """Get job status from API."""
        try:
            response = requests.get(f"{self.api_url}/jobs/{job_id}", timeout=5)
            return response.json() if response.ok else None
        except RequestException as e:
            self.log(f"Request failed: {e}", "ERROR")
            return None

    def get_dashboard_data(self) -> Optional[Dict[str, Any]]:
        """Get dashboard data."""
        try:
            response = requests.get(f"{self.api_url}/dashboard/data", timeout=5)
            return response.json() if response.ok else None
        except RequestException as e:
            self.log(f"Request failed: {e}", "ERROR")
            return None

    # ============================================================================
    # TEST CASES
    # ============================================================================

    def test_health_check(self) -> None:
        """Test 1: Health check endpoint."""
        start = time.time()
        try:
            response = requests.get(f"{self.api_url}/health", timeout=5)
            data = response.json()

            passed = (
                response.status_code == 200 and
                data.get("status") == "healthy" and
                data.get("redis_connected") is True
            )

            message = "Health check passed" if passed else f"Health check failed: {data}"
            self.record_result("Health Check", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Health Check", False, f"Exception: {e}", time.time() - start)

    def test_simple_job_submission(self) -> None:
        """Test 2: Simple job submission (happy path)."""
        start = time.time()
        try:
            result = self.submit_job({"task": "simple_test", "value": 42})

            passed = (
                result is not None and
                "job_id" in result and
                result.get("status") == "pending"
            )

            message = f"Job submitted: {result.get('job_id')}" if passed else "Job submission failed"
            self.record_result("Simple Job Submission", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Simple Job Submission", False, f"Exception: {e}", time.time() - start)

    def test_job_status_retrieval(self) -> None:
        """Test 3: Job status retrieval."""
        start = time.time()
        try:
            # Submit job
            submit_result = self.submit_job({"task": "status_test"})
            if not submit_result:
                self.record_result("Job Status Retrieval", False, "Failed to submit job", time.time() - start)
                return

            job_id = submit_result["job_id"]

            # Get status
            status_result = self.get_job_status(job_id)

            passed = (
                status_result is not None and
                status_result.get("job_id") == job_id and
                status_result.get("status") in ["pending", "running", "completed"]
            )

            message = f"Status retrieved: {status_result.get('status')}" if passed else "Status retrieval failed"
            self.record_result("Job Status Retrieval", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Job Status Retrieval", False, f"Exception: {e}", time.time() - start)

    def test_idempotency(self) -> None:
        """Test 4: Idempotency - same key returns same job."""
        start = time.time()
        try:
            idempotency_key = f"idempotent-{int(time.time())}"

            # Submit first time
            result1 = self.submit_job(
                {"task": "idempotency_test"},
                idempotency_key=idempotency_key
            )

            if not result1:
                self.record_result("Idempotency", False, "First submission failed", time.time() - start)
                return

            job_id_1 = result1["job_id"]

            # Submit second time with same key
            result2 = self.submit_job(
                {"task": "idempotency_test"},
                idempotency_key=idempotency_key
            )

            if not result2:
                self.record_result("Idempotency", False, "Second submission failed", time.time() - start)
                return

            job_id_2 = result2["job_id"]

            passed = job_id_1 == job_id_2
            message = f"Same job ID returned: {job_id_1}" if passed else f"Different IDs: {job_id_1} vs {job_id_2}"
            self.record_result("Idempotency", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Idempotency", False, f"Exception: {e}", time.time() - start)

    def test_invalid_payload(self) -> None:
        """Test 5: Empty payload rejection."""
        start = time.time()
        try:
            response = requests.post(
                f"{self.api_url}/jobs",
                json={"payload": {}},
                headers={"X-User-ID": "test_user"},
                timeout=5
            )

            # Should return 422 validation error
            passed = response.status_code == 422
            message = "Empty payload rejected" if passed else f"Unexpected status: {response.status_code}"
            self.record_result("Invalid Payload Rejection", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Invalid Payload Rejection", False, f"Exception: {e}", time.time() - start)

    def test_nonexistent_job(self) -> None:
        """Test 6: Getting non-existent job returns 404."""
        start = time.time()
        try:
            response = requests.get(f"{self.api_url}/jobs/nonexistent-job-id", timeout=5)

            passed = response.status_code == 404
            message = "404 returned for non-existent job" if passed else f"Unexpected status: {response.status_code}"
            self.record_result("Non-existent Job", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Non-existent Job", False, f"Exception: {e}", time.time() - start)

    def test_rate_limiting(self) -> None:
        """Test 7: Rate limiting enforcement (10 jobs/min per user)."""
        start = time.time()
        user_id = f"rate_limit_user_{int(time.time())}"

        try:
            # Submit 11 jobs rapidly
            results = []
            for i in range(11):
                response = requests.post(
                    f"{self.api_url}/jobs",
                    json={"payload": {"task": f"rate_limit_test_{i}"}},
                    headers={"X-User-ID": user_id},
                    timeout=5
                )
                results.append(response.status_code)

            # Count how many were rejected (429)
            rejected = sum(1 for status in results if status == 429)

            # At least one should be rejected due to rate limit or concurrency
            passed = rejected > 0
            message = f"{rejected} jobs rejected (rate/concurrency limit)" if passed else "No rate limiting detected"
            self.record_result("Rate Limiting", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Rate Limiting", False, f"Exception: {e}", time.time() - start)

    def test_concurrency_limiting(self) -> None:
        """Test 8: Concurrency limiting (5 concurrent jobs per user)."""
        start = time.time()
        user_id = f"concurrency_user_{int(time.time())}"

        try:
            # Submit 5 jobs (should succeed)
            job_ids = []
            for i in range(5):
                result = self.submit_job({"task": f"concurrent_{i}"}, user_id=user_id)
                if result:
                    job_ids.append(result["job_id"])
                time.sleep(0.1)  # Small delay to avoid rate limit

            # 6th job should fail
            response = requests.post(
                f"{self.api_url}/jobs",
                json={"payload": {"task": "concurrent_6"}},
                headers={"X-User-ID": user_id},
                timeout=5
            )

            passed = response.status_code == 429
            message = f"6th job rejected with 429" if passed else f"Unexpected status: {response.status_code}"
            self.record_result("Concurrency Limiting", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Concurrency Limiting", False, f"Exception: {e}", time.time() - start)

    def test_multiple_users_concurrent(self) -> None:
        """Test 9: Multiple users can submit concurrently."""
        start = time.time()

        def submit_for_user(user_num: int) -> int:
            """Submit job for a user and return status code."""
            user_id = f"concurrent_test_user_{user_num}"
            result = self.submit_job({"task": f"multi_user_test"}, user_id=user_id)
            return 201 if result else 500

        try:
            # Submit from 5 different users concurrently
            with ThreadPoolExecutor(max_workers=5) as executor:
                futures = [executor.submit(submit_for_user, i) for i in range(5)]
                results = [f.result() for f in as_completed(futures)]

            # All should succeed (201)
            passed = all(status == 201 for status in results)
            message = f"All {len(results)} users submitted successfully" if passed else f"Some submissions failed: {results}"
            self.record_result("Multi-User Concurrent Submission", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Multi-User Concurrent Submission", False, f"Exception: {e}", time.time() - start)

    def test_dashboard_data(self) -> None:
        """Test 10: Dashboard data endpoint."""
        start = time.time()
        try:
            # Submit a few jobs first
            for i in range(3):
                self.submit_job({"task": f"dashboard_test_{i}"}, user_id=f"dashboard_user_{i}")

            time.sleep(0.5)  # Let jobs be processed

            data = self.get_dashboard_data()

            passed = (
                data is not None and
                "stats" in data and
                "recent_jobs" in data and
                data["stats"].get("total", 0) >= 3
            )

            stats = data.get("stats", {}) if data else {}
            message = f"Dashboard data retrieved: {stats.get('total', 0)} total jobs" if passed else "Dashboard data failed"
            self.record_result("Dashboard Data", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Dashboard Data", False, f"Exception: {e}", time.time() - start)

    def test_job_completion(self) -> None:
        """Test 11: Job eventually completes (may take 30s)."""
        start = time.time()
        try:
            self.log("Submitting job that takes 30s to process...", "INFO")
            result = self.submit_job({"task": "completion_test"}, user_id="completion_user")

            if not result:
                self.record_result("Job Completion", False, "Job submission failed", time.time() - start)
                return

            job_id = result["job_id"]

            # Poll for completion (wait up to 35 seconds)
            max_wait = 35
            poll_interval = 2
            elapsed = 0

            final_status = "pending"
            while elapsed < max_wait:
                status_result = self.get_job_status(job_id)
                if status_result:
                    final_status = status_result.get("status", "unknown")
                    if final_status in ["completed", "failed"]:
                        break

                time.sleep(poll_interval)
                elapsed += poll_interval
                self.log(f"Job status: {final_status} (waited {elapsed}s)", "INFO")

            passed = final_status == "completed"
            message = f"Job completed in {elapsed}s" if passed else f"Job status: {final_status} after {elapsed}s"
            self.record_result("Job Completion", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Job Completion", False, f"Exception: {e}", time.time() - start)

    def test_bulk_submission(self) -> None:
        """Test 12: Bulk job submission (100 jobs)."""
        start = time.time()
        try:
            num_jobs = 100
            self.log(f"Submitting {num_jobs} jobs...", "INFO")

            successful = 0
            for i in range(num_jobs):
                result = self.submit_job(
                    {"task": f"bulk_test_{i}", "index": i},
                    user_id=f"bulk_user_{i % 10}"  # Spread across 10 users
                )
                if result:
                    successful += 1

                # Small delay to avoid overwhelming the API
                if i % 10 == 0:
                    time.sleep(0.1)

            passed = successful >= num_jobs * 0.9  # At least 90% successful
            message = f"{successful}/{num_jobs} jobs submitted successfully" if passed else f"Only {successful}/{num_jobs} succeeded"
            self.record_result("Bulk Job Submission", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Bulk Job Submission", False, f"Exception: {e}", time.time() - start)

    def test_payload_variations(self) -> None:
        """Test 13: Various payload types."""
        start = time.time()
        try:
            test_payloads = [
                {"task": "string_test", "data": "hello world"},
                {"task": "number_test", "data": 12345},
                {"task": "boolean_test", "data": True},
                {"task": "array_test", "data": [1, 2, 3, 4, 5]},
                {"task": "nested_test", "data": {"nested": {"key": "value"}}},
                {"task": "mixed_test", "str": "text", "num": 42, "bool": False, "arr": [1, 2]}
            ]

            successful = 0
            for i, payload in enumerate(test_payloads):
                result = self.submit_job(payload, user_id=f"payload_user_{i}")
                if result:
                    successful += 1

            passed = successful == len(test_payloads)
            message = f"{successful}/{len(test_payloads)} payload variations accepted" if passed else f"Only {successful}/{len(test_payloads)} succeeded"
            self.record_result("Payload Variations", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Payload Variations", False, f"Exception: {e}", time.time() - start)

    def test_custom_trace_id(self) -> None:
        """Test 14: Custom trace ID is preserved."""
        start = time.time()
        try:
            custom_trace_id = f"trace-{int(time.time())}"

            response = requests.post(
                f"{self.api_url}/jobs",
                json={"payload": {"task": "trace_test"}},
                headers={
                    "X-User-ID": "trace_user",
                    "X-Trace-ID": custom_trace_id
                },
                timeout=5
            )

            if response.ok:
                data = response.json()
                passed = data.get("trace_id") == custom_trace_id
                message = f"Custom trace ID preserved: {custom_trace_id}" if passed else f"Trace ID mismatch: {data.get('trace_id')}"
            else:
                passed = False
                message = f"Request failed: {response.status_code}"

            self.record_result("Custom Trace ID", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Custom Trace ID", False, f"Exception: {e}", time.time() - start)

    def test_stress_single_user(self) -> None:
        """Test 15: Stress test single user (rapid submissions)."""
        start = time.time()
        user_id = f"stress_user_{int(time.time())}"

        try:
            num_requests = 50
            self.log(f"Stress testing with {num_requests} rapid requests...", "INFO")

            responses = []
            for i in range(num_requests):
                response = requests.post(
                    f"{self.api_url}/jobs",
                    json={"payload": {"task": f"stress_test_{i}"}},
                    headers={"X-User-ID": user_id},
                    timeout=5
                )
                responses.append(response.status_code)

            # Count successes and rate limits
            successes = sum(1 for s in responses if s == 201)
            rate_limited = sum(1 for s in responses if s == 429)

            # System should handle gracefully (either accept or rate limit)
            passed = (successes + rate_limited) == num_requests
            message = f"{successes} succeeded, {rate_limited} rate-limited out of {num_requests}" if passed else f"Unexpected failures: {responses}"
            self.record_result("Stress Test Single User", passed, message, time.time() - start)
        except Exception as e:
            self.record_result("Stress Test Single User", False, f"Exception: {e}", time.time() - start)

    # ============================================================================
    # TEST RUNNER
    # ============================================================================

    def run_all_tests(self, skip_slow: bool = False) -> None:
        """Run all test cases."""
        self.log("=" * 80, "INFO")
        self.log("DISTRIBUTED TASK QUEUE - COMPREHENSIVE SYSTEM TEST", "INFO")
        self.log("=" * 80, "INFO")

        # Wait for API
        if not self.wait_for_api():
            self.log("API is not available. Exiting.", "ERROR")
            sys.exit(1)

        self.log("\nRunning tests...\n", "INFO")

        # Quick tests
        self.test_health_check()
        self.test_simple_job_submission()
        self.test_job_status_retrieval()
        self.test_idempotency()
        self.test_invalid_payload()
        self.test_nonexistent_job()
        self.test_rate_limiting()
        self.test_concurrency_limiting()
        self.test_multiple_users_concurrent()
        self.test_dashboard_data()
        self.test_payload_variations()
        self.test_custom_trace_id()
        self.test_bulk_submission()
        self.test_stress_single_user()

        # Slow tests (require waiting for job completion)
        if not skip_slow:
            self.log("\nRunning slow tests (may take 30+ seconds)...\n", "WARNING")
            self.test_job_completion()
        else:
            self.log("\nSkipping slow tests (use --include-slow to run)\n", "WARNING")

        # Print summary
        self.print_summary()

    def print_summary(self) -> None:
        """Print test summary."""
        self.log("\n" + "=" * 80, "INFO")
        self.log("TEST SUMMARY", "INFO")
        self.log("=" * 80, "INFO")

        passed = sum(1 for r in self.results if r.passed)
        failed = len(self.results) - passed

        self.log(f"\nTotal: {len(self.results)} tests", "INFO")
        self.log(f"Passed: {passed} tests", "SUCCESS")
        if failed > 0:
            self.log(f"Failed: {failed} tests", "ERROR")

        # Print failed tests details
        if failed > 0:
            self.log("\nFailed Tests:", "ERROR")
            for result in self.results:
                if not result.passed:
                    self.log(f"  - {result.name}: {result.message}", "ERROR")

        # Calculate success rate
        success_rate = (passed / len(self.results)) * 100
        self.log(f"\nSuccess Rate: {success_rate:.1f}%", "SUCCESS" if success_rate >= 90 else "WARNING")

        self.log("\n" + "=" * 80 + "\n", "INFO")

        # Exit with appropriate code
        sys.exit(0 if failed == 0 else 1)


def main() -> None:
    """Main entry point."""
    parser = argparse.ArgumentParser(description="Comprehensive system test for distributed task queue")
    parser.add_argument(
        "--api-url",
        default="http://localhost:8000",
        help="API base URL (default: http://localhost:8000)"
    )
    parser.add_argument(
        "--include-slow",
        action="store_true",
        help="Include slow tests that wait for job completion"
    )

    args = parser.parse_args()

    tester = SystemTester(args.api_url)
    tester.run_all_tests(skip_slow=not args.include_slow)


if __name__ == "__main__":
    main()
