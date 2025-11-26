"""Service layer: Business logic for job orchestration and management."""

from app.core.exceptions import ConcurrencyLimitExceededError, RateLimitExceededError
from app.core.models import (
    DashboardData,
    DashboardStats,
    Job,
    JobResponse,
    JobStatus,
    JobStatusResponse,
    JobSubmission,
)
from app.infrastructure.observability import get_logger, trace_id_var, user_id_var
from app.infrastructure.repository import JobRepository

logger = get_logger(__name__)


class JobService:

    def __init__(self, repository: JobRepository):
        self.repo = repository

    def submit_job(
        self, user_id: str, submission: JobSubmission, trace_id: str
    ) -> JobResponse:
        trace_id_var.set(trace_id)
        user_id_var.set(user_id)

        logger.info(
            f"Job submission requested by user {user_id}",
            extra={"payload_keys": list(submission.payload.keys())},
        )

        if submission.idempotency_key:
            existing_job_id = self.repo.check_idempotency(submission.idempotency_key)
            if existing_job_id:
                logger.info(
                    f"Idempotent request detected, returning existing job {existing_job_id}"
                )
                return JobResponse(
                    job_id=existing_job_id,
                    status=JobStatus.PENDING,
                    trace_id=trace_id,
                    message="Job already submitted (idempotent)",
                )

        allowed, message = self.repo.check_rate_limit(user_id)
        if not allowed:
            logger.warning(f"Rate limit exceeded for user {user_id}")
            raise RateLimitExceededError(message, trace_id)

        allowed, message = self.repo.check_concurrency_limit(user_id)
        if not allowed:
            logger.warning(f"Concurrency limit exceeded for user {user_id}")
            raise ConcurrencyLimitExceededError(message, trace_id)

        job = Job(
            user_id=user_id,
            payload=submission.payload,
            priority=submission.priority,
            trace_id=trace_id,
        )

        self.repo.create_job(job)

        if submission.idempotency_key:
            self.repo.save_idempotency(submission.idempotency_key, job.id)

        self.repo.track_active_job(user_id, job.id)
        self.repo.enqueue_job(job.id)

        logger.info(f"Job {job.id} submitted successfully")

        return JobResponse(
            job_id=job.id,
            status=JobStatus.PENDING,
            trace_id=trace_id,
        )

    def get_job_status(self, job_id: str) -> JobStatusResponse:
        job = self.repo.get_job(job_id)

        return JobStatusResponse(
            job_id=job.id,
            status=job.status,
            payload=job.payload,
            result=job.result,
            error=job.error,
            retries=job.retries,
            created_at=job.created_at,
            started_at=job.started_at,
            completed_at=job.completed_at,
            trace_id=job.trace_id,
        )

    def get_dashboard_data(self) -> DashboardData:
        jobs = self.repo.get_all_jobs(limit=50)

        stats = DashboardStats(
            pending=sum(1 for j in jobs if j.status == JobStatus.PENDING),
            running=sum(1 for j in jobs if j.status == JobStatus.RUNNING),
            completed=sum(1 for j in jobs if j.status == JobStatus.COMPLETED),
            failed=sum(1 for j in jobs if j.status == JobStatus.FAILED),
            total=len(jobs),
            dlq_count=self.repo.get_queue_depth(queue="queue:dlq"),
        )

        recent_jobs = [
            JobStatusResponse(
                job_id=j.id,
                status=j.status,
                payload=j.payload,
                result=j.result,
                error=j.error,
                retries=j.retries,
                created_at=j.created_at,
                started_at=j.started_at,
                completed_at=j.completed_at,
                trace_id=j.trace_id,
            )
            for j in sorted(jobs, key=lambda x: x.created_at, reverse=True)[:20]
        ]

        return DashboardData(stats=stats, recent_jobs=recent_jobs)

    def process_job_completion(
        self, job_id: str, user_id: str, result: str
    ) -> None:
        self.repo.update_job_status(job_id, JobStatus.COMPLETED, result=result)
        self.repo.untrack_active_job(user_id, job_id)
        logger.info(f"Job {job_id} completed successfully")

    def process_job_failure(
        self, job_id: str, user_id: str, error: str, current_retries: int
    ) -> None:
        from app.config import settings

        self.repo.untrack_active_job(user_id, job_id)

        new_retries = self.repo.increment_retries(job_id)

        if new_retries <= settings.max_retries:
            self.repo.update_job_status(job_id, JobStatus.PENDING, error=error)
            self.repo.enqueue_job(job_id)
            self.repo.track_active_job(user_id, job_id)

            logger.info(
                f"Job {job_id} requeued for retry {new_retries}/{settings.max_retries}"
            )
        else:
            self.repo.update_job_status(job_id, JobStatus.FAILED, error=error)
            self.repo.move_to_dlq(job_id)

            logger.error(
                f"Job {job_id} failed permanently after {new_retries} retries: {error}"
            )

    def mark_job_running(self, job_id: str) -> None:
        self.repo.update_job_status(job_id, JobStatus.RUNNING)
        logger.info(f"Job {job_id} marked as running")
