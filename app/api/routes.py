from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.responses import FileResponse

from app.api.dependencies import get_repository, get_service, get_trace_id, get_user_id
from app.core.models import (
    DashboardData,
    HealthCheck,
    JobResponse,
    JobStatusResponse,
    JobSubmission,
)
from app.core.service import JobService
from app.infrastructure.observability import get_logger
from app.infrastructure.repository import JobRepository

logger = get_logger(__name__)
router = APIRouter()


@router.get("/", response_class=FileResponse, include_in_schema=False)
async def serve_dashboard() -> FileResponse:
    return FileResponse("app/static/index.html")


@router.get("/health", response_model=HealthCheck, tags=["monitoring"])
async def health_check(repo: JobRepository = Depends(get_repository)) -> HealthCheck:
    redis_connected = repo.ping()

    if not redis_connected:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Redis connection failed",
        )

    return HealthCheck(redis_connected=redis_connected)


@router.post("/jobs", response_model=JobResponse, status_code=status.HTTP_201_CREATED, tags=["jobs"])
async def submit_job(
    submission: JobSubmission,
    service: JobService = Depends(get_service),
    user_id: str = Depends(get_user_id),
    trace_id: str = Depends(get_trace_id),
) -> JobResponse:
    logger.info(f"POST /jobs - User: {user_id}, TraceID: {trace_id}")
    return service.submit_job(user_id, submission, trace_id)


@router.get("/jobs/{job_id}", response_model=JobStatusResponse, tags=["jobs"])
async def get_job_status(
    job_id: str,
    service: JobService = Depends(get_service),
    trace_id: str = Depends(get_trace_id),
) -> JobStatusResponse:
    logger.info(f"GET /jobs/{job_id} - TraceID: {trace_id}")
    return service.get_job_status(job_id)


@router.get("/dashboard/data", response_model=DashboardData, tags=["dashboard"])
async def get_dashboard_data(
    service: JobService = Depends(get_service),
) -> DashboardData:
    return service.get_dashboard_data()
