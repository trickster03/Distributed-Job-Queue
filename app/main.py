"""FastAPI application entry point."""

from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from app.api.routes import router
from app.config import settings
from app.core.exceptions import (
    ConcurrencyLimitExceededError,
    JobNotFoundError,
    RateLimitExceededError,
    TaskQueueError,
)
from app.core.models import ErrorResponse
from app.infrastructure.observability import get_logger, setup_logging
from app.infrastructure.repository import JobRepository

setup_logging()
logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    logger.info("Starting Task Queue API")
    logger.info(f"Redis URL: {settings.redis_url}")
    logger.info(f"Max retries: {settings.max_retries}")

    repo = JobRepository()
    if not repo.ping():
        logger.error("Failed to connect to Redis")
        raise RuntimeError("Redis connection failed")

    logger.info("Redis connection established")
    yield
    logger.info("Shutting down Task Queue API")


app = FastAPI(
    title="Distributed Task Queue API",
    description="Production-grade job queue with rate limiting and observability",
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory="app/static"), name="static")
app.include_router(router)


@app.exception_handler(RateLimitExceededError)
async def rate_limit_handler(request: Request, exc: RateLimitExceededError) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
        content=ErrorResponse(
            error="Rate limit exceeded",
            detail=exc.message,
            trace_id=exc.trace_id,
        ).model_dump(),
    )


@app.exception_handler(ConcurrencyLimitExceededError)
async def concurrency_limit_handler(
    request: Request, exc: ConcurrencyLimitExceededError
) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
        content=ErrorResponse(
            error="Concurrency limit exceeded",
            detail=exc.message,
            trace_id=exc.trace_id,
        ).model_dump(),
    )


@app.exception_handler(JobNotFoundError)
async def job_not_found_handler(request: Request, exc: JobNotFoundError) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_404_NOT_FOUND,
        content=ErrorResponse(
            error="Job not found",
            detail=exc.message,
            trace_id=exc.trace_id,
        ).model_dump(),
    )


@app.exception_handler(TaskQueueError)
async def task_queue_exception_handler(
    request: Request, exc: TaskQueueError
) -> JSONResponse:
    logger.error(f"Task queue error: {exc.message}", extra={"trace_id": exc.trace_id})
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content=ErrorResponse(
            error="Internal server error",
            detail=exc.message,
            trace_id=exc.trace_id,
        ).model_dump(),
    )
