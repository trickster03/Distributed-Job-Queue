import uuid

from fastapi import Depends, Header, Request

from app.core.service import JobService
from app.infrastructure.observability import trace_id_var
from app.infrastructure.repository import JobRepository


def get_repository() -> JobRepository:
    return JobRepository()


def get_service(repo: JobRepository = Depends(get_repository)) -> JobService:
    return JobService(repo)


def get_trace_id(request: Request) -> str:
    trace_id = request.headers.get("X-Trace-ID", str(uuid.uuid4()))
    trace_id_var.set(trace_id)
    return trace_id


def get_user_id(x_user_id: str = Header(default="default")) -> str:
    return x_user_id
