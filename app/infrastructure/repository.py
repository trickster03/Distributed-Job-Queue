"""Redis repository for job persistence and queue management."""

import json
import time
from typing import Any, Optional

import redis  # type: ignore
from redis.connection import ConnectionPool  # type: ignore

from app.config import settings
from app.core.exceptions import JobNotFoundError, RedisConnectionError
from app.core.models import Job, JobStatus
from app.infrastructure.observability import get_logger

logger = get_logger(__name__)


class JobRepository:

    def __init__(self, redis_client: Optional[redis.Redis] = None):
        if redis_client:
            self.redis = redis_client
        else:
            socket_timeout = max(settings.redis_socket_timeout, settings.worker_poll_timeout + 2)
            pool = ConnectionPool.from_url(
                settings.redis_url,
                max_connections=settings.redis_max_connections,
                socket_timeout=socket_timeout,
                socket_connect_timeout=settings.redis_socket_connect_timeout,
                decode_responses=True,
            )
            self.redis = redis.Redis(connection_pool=pool)

    def ping(self) -> bool:
        try:
            return self.redis.ping()  # type: ignore[return-value]
        except redis.ConnectionError as e:
            logger.error(f"Redis ping failed: {e}")
            return False

    def ensure_consumer_group(self) -> None:
        try:
            try:
                self.redis.xgroup_create(
                    settings.stream_main,
                    settings.consumer_group,
                    id="0",
                    mkstream=True
                )
                logger.info(f"Consumer group '{settings.consumer_group}' created")
            except redis.ResponseError as e:
                if "BUSYGROUP" in str(e):
                    logger.debug(f"Consumer group '{settings.consumer_group}' already exists")
                else:
                    raise
        except redis.RedisError as e:
            logger.error(f"Failed to ensure consumer group: {e}")
            raise RedisConnectionError(f"Consumer group creation failed: {e}")

    def _job_key(self, job_id: str) -> str:
        return f"{settings.prefix_job}{job_id}"

    def _rate_key(self, user_id: str) -> str:
        return f"{settings.prefix_rate}{user_id}"

    def _active_key(self, user_id: str) -> str:
        return f"{settings.prefix_active}{user_id}"

    def _idempotency_key(self, key: str) -> str:
        return f"{settings.prefix_idempotency}{key}"

    def check_rate_limit(self, user_id: str) -> tuple[bool, str]:
        try:
            rate_key = self._rate_key(user_id)
            current_rate = self.redis.incr(rate_key)

            if current_rate == 1:
                self.redis.expire(rate_key, 60)

            if current_rate > settings.rate_limit_per_min:
                return False, "Rate limit exceeded: too many jobs per minute"

            return True, "OK"

        except redis.RedisError as e:
            logger.error(f"Rate limit check failed: {e}")
            raise RedisConnectionError(f"Rate limit check failed: {e}")

    def check_concurrency_limit(self, user_id: str) -> tuple[bool, str]:
        try:
            active_key = self._active_key(user_id)
            active_count = self.redis.scard(active_key)

            if active_count >= settings.max_concurrent_jobs:
                return False, "Concurrency limit exceeded: too many active jobs"

            return True, "OK"

        except redis.RedisError as e:
            logger.error(f"Concurrency check failed: {e}")
            raise RedisConnectionError(f"Concurrency check failed: {e}")

    def check_idempotency(self, idempotency_key: str) -> Optional[str]:
        try:
            key = self._idempotency_key(idempotency_key)
            job_id = self.redis.get(key)
            return job_id
        except redis.RedisError as e:
            logger.error(f"Idempotency check failed: {e}")
            raise RedisConnectionError(f"Idempotency check failed: {e}")

    def save_idempotency(self, idempotency_key: str, job_id: str) -> None:
        try:
            key = self._idempotency_key(idempotency_key)
            self.redis.setex(key, settings.idempotency_ttl, job_id)
        except redis.RedisError as e:
            logger.error(f"Idempotency save failed: {e}")
            raise RedisConnectionError(f"Idempotency save failed: {e}")

    def create_job(self, job: Job) -> None:
        try:
            mapping = {
                "id": job.id,
                "user_id": job.user_id,
                "status": job.status.value,
                "payload": json.dumps(job.payload),
                "retries": job.retries,
                "priority": job.priority.value,
                "created_at": job.created_at.isoformat(),
                "trace_id": job.trace_id,
            }

            self.redis.hset(self._job_key(job.id), mapping=mapping)

            logger.info(f"Job created: {job.id}", extra={"job_id": job.id})

        except redis.RedisError as e:
            logger.error(f"Job creation failed: {e}")
            raise RedisConnectionError(f"Job creation failed: {e}")

    def enqueue_job(self, job_id: str, queue: Optional[str] = None) -> None:
        try:
            stream_name = settings.stream_main if not queue else settings.stream_dlq
            message_id = self.redis.xadd(stream_name, {"job_id": job_id})

            logger.info(f"Job enqueued to stream: {job_id}", extra={"job_id": job_id, "message_id": message_id})

        except redis.RedisError as e:
            logger.error(f"Job enqueue failed: {e}")
            raise RedisConnectionError(f"Job enqueue failed: {e}")

    def track_active_job(self, user_id: str, job_id: str) -> None:
        try:
            active_key = self._active_key(user_id)
            self.redis.sadd(active_key, job_id)
        except redis.RedisError as e:
            logger.error(f"Active job tracking failed: {e}")
            raise RedisConnectionError(f"Active job tracking failed: {e}")

    def untrack_active_job(self, user_id: str, job_id: str) -> None:
        try:
            active_key = self._active_key(user_id)
            self.redis.srem(active_key, job_id)
        except redis.RedisError as e:
            logger.error(f"Active job untracking failed: {e}")

    def dequeue_job(
        self, consumer_name: str, timeout: Optional[int] = None
    ) -> Optional[tuple[str, dict[str, Any], str]]:
        try:
            block_ms = timeout or settings.block_time_ms

            messages = self.redis.xreadgroup(
                groupname=settings.consumer_group,
                consumername=consumer_name,
                streams={settings.stream_main: ">"},
                count=1,
                block=block_ms
            )

            if not messages:
                return None

            stream_name, message_list = messages[0]
            message_id, fields = message_list[0]

            job_id = fields.get("job_id")
            if not job_id:
                logger.warning(f"Message {message_id} has no job_id")
                self.redis.xack(settings.stream_main, settings.consumer_group, message_id)
                return None

            job_data = self.redis.hgetall(self._job_key(job_id))

            if not job_data:
                logger.warning(f"Job {job_id} not found in Redis")
                self.redis.xack(settings.stream_main, settings.consumer_group, message_id)
                return None

            logger.info(f"Job dequeued from stream: {job_id}", extra={"job_id": job_id, "message_id": message_id})
            return job_id, job_data, message_id

        except redis.RedisError as e:
            logger.error(f"Job dequeue failed: {e}")
            raise RedisConnectionError(f"Job dequeue failed: {e}")

    def ack_message(self, message_id: str) -> None:
        try:
            self.redis.xack(settings.stream_main, settings.consumer_group, message_id)
            logger.debug(f"Message acknowledged: {message_id}")
        except redis.RedisError as e:
            logger.error(f"Message ACK failed: {e}")

    def get_job(self, job_id: str) -> Job:
        try:
            data = self.redis.hgetall(self._job_key(job_id))

            if not data:
                raise JobNotFoundError(f"Job {job_id} not found")

            job = Job(
                id=data["id"],
                user_id=data["user_id"],
                status=JobStatus(data["status"]),
                payload=json.loads(data["payload"]),
                retries=int(data.get("retries", 0)),
                trace_id=data.get("trace_id", ""),
            )

            if "result" in data:
                job.result = data["result"]
            if "error" in data:
                job.error = data["error"]
            if "started_at" in data:
                job.started_at = data["started_at"]
            if "completed_at" in data:
                job.completed_at = data["completed_at"]

            return job

        except JobNotFoundError:
            raise
        except Exception as e:
            logger.error(f"Job retrieval failed: {e}")
            raise RedisConnectionError(f"Job retrieval failed: {e}")

    def update_job_status(
        self,
        job_id: str,
        status: JobStatus,
        result: Optional[str] = None,
        error: Optional[str] = None,
    ) -> None:
        try:
            updates: dict[str, Any] = {"status": status.value}

            if status == JobStatus.RUNNING:
                updates["started_at"] = time.time()
            elif status in [JobStatus.COMPLETED, JobStatus.FAILED]:
                updates["completed_at"] = time.time()

            if result:
                updates["result"] = result
            if error:
                updates["error"] = error

            self.redis.hset(self._job_key(job_id), mapping=updates)

            logger.info(
                f"Job status updated: {job_id} -> {status.value}",
                extra={"job_id": job_id, "status": status.value},
            )

        except redis.RedisError as e:
            logger.error(f"Job status update failed: {e}")
            raise RedisConnectionError(f"Job status update failed: {e}")

    def increment_retries(self, job_id: str) -> int:
        try:
            new_retries = self.redis.hincrby(self._job_key(job_id), "retries", 1)
            return new_retries
        except redis.RedisError as e:
            logger.error(f"Retry increment failed: {e}")
            raise RedisConnectionError(f"Retry increment failed: {e}")

    def move_to_dlq(self, job_id: str) -> None:
        try:
            self.redis.xadd(settings.stream_dlq, {"job_id": job_id})

            logger.warning(f"Job moved to DLQ stream: {job_id}", extra={"job_id": job_id})

        except redis.RedisError as e:
            logger.error(f"DLQ move failed: {e}")
            raise RedisConnectionError(f"DLQ move failed: {e}")

    def get_queue_depth(self, queue: Optional[str] = None) -> int:
        try:
            stream_name = settings.stream_main if not queue else settings.stream_dlq
            info = self.redis.xlen(stream_name)
            return info
        except redis.RedisError as e:
            logger.error(f"Stream depth check failed: {e}")
            return 0

    def get_all_jobs(self, limit: int = 50) -> list[Job]:
        try:
            keys = self.redis.keys(f"{settings.prefix_job}*")
            jobs = []

            for key in keys[:limit]:
                data = self.redis.hgetall(key)
                if data:
                    job = Job(
                        id=data["id"],
                        user_id=data["user_id"],
                        status=JobStatus(data["status"]),
                        payload=json.loads(data["payload"]),
                        retries=int(data.get("retries", 0)),
                        trace_id=data.get("trace_id", ""),
                    )
                    jobs.append(job)

            return jobs

        except Exception as e:
            logger.error(f"Get all jobs failed: {e}")
            return []
