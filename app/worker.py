"""Worker process for consuming jobs from Redis Streams."""

import json
import os
import signal
import sys
import time
from threading import Event
from typing import Any

from app.config import settings
from app.core.service import JobService
from app.infrastructure.observability import (
    get_logger,
    setup_logging,
    trace_id_var,
    user_id_var,
)
from app.infrastructure.repository import JobRepository

setup_logging()
logger = get_logger(__name__)


class Worker:

    def __init__(self) -> None:
        self.repo = JobRepository()
        self.service = JobService(self.repo)
        self.shutdown_event = Event()
        self.processing = False
        self.consumer_name = f"worker-{os.getpid()}"

        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)

    def _signal_handler(self, signum: int, frame: Any) -> None:
        signal_name = "SIGTERM" if signum == signal.SIGTERM else "SIGINT"
        logger.info(f"Received {signal_name}, initiating graceful shutdown")
        self.shutdown_event.set()

    def process_job(self, job_id: str, job_data: dict[str, Any], message_id: str) -> None:
        self.processing = True
        user_id = job_data.get("user_id", "unknown")
        trace_id = job_data.get("trace_id", "unknown")

        trace_id_var.set(trace_id)
        user_id_var.set(user_id)

        start_time = time.time()

        try:
            logger.info(f"Starting job {job_id}")

            self.service.mark_job_running(job_id)

            logger.info(f"Processing job {job_id} for 30 seconds...")
            time.sleep(30)

            result = json.dumps({
                "status": "completed",
                "processed_at": time.time(),
                "duration": 30
            })
            self.service.process_job_completion(job_id, user_id, result)

            self.repo.ack_message(message_id)

            duration = time.time() - start_time
            logger.info(f"Job {job_id} completed in {duration:.2f}s")

        except Exception as e:
            logger.error(f"Job {job_id} failed: {e}", exc_info=True)
            current_retries = int(job_data.get("retries", 0))
            self.service.process_job_failure(job_id, user_id, str(e), current_retries)

            self.repo.ack_message(message_id)

        finally:
            self.processing = False

    def run(self) -> None:
        logger.info(f"Worker '{self.consumer_name}' started")
        logger.info(f"Connected to Redis: {settings.redis_url}")
        logger.info(f"Stream: {settings.stream_main}, Group: {settings.consumer_group}")

        if not self.repo.ping():
            logger.error("Failed to connect to Redis")
            sys.exit(1)

        self.repo.ensure_consumer_group()

        try:
            while not self.shutdown_event.is_set():
                try:
                    result = self.repo.dequeue_job(
                        consumer_name=self.consumer_name,
                        timeout=settings.block_time_ms
                    )

                    if result is None:
                        continue

                    job_id, job_data, message_id = result

                    if self.shutdown_event.is_set():
                        logger.info("Shutdown requested, stopping consumer")
                        break

                    self.process_job(job_id, job_data, message_id)

                except KeyboardInterrupt:
                    logger.info("Keyboard interrupt received")
                    self.shutdown_event.set()
                    break

                except Exception as e:
                    logger.error(f"Worker loop error: {e}", exc_info=True)
                    time.sleep(1)

        finally:
            logger.info(f"Worker '{self.consumer_name}' shutdown complete")


def main() -> None:
    worker = Worker()
    worker.run()


if __name__ == "__main__":
    main()
