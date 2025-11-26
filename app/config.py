"""Application configuration with environment variable support."""

from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Redis Configuration
    redis_url: str = Field(
        default="redis://localhost:6379/0",
        description="Redis connection URL",
    )
    redis_max_connections: int = Field(default=50, description="Max Redis connection pool size")
    redis_socket_timeout: int = Field(default=5, description="Redis socket timeout in seconds")
    redis_socket_connect_timeout: int = Field(
        default=5, description="Redis connect timeout in seconds"
    )

    # Redis Keys & Prefixes
    prefix_job: str = Field(default="job:", description="Prefix for job data keys")
    prefix_rate: str = Field(default="rate:", description="Prefix for rate limit keys")
    prefix_active: str = Field(default="active:", description="Prefix for active job tracking")
    prefix_idempotency: str = Field(default="idempotency:", description="Idempotency key prefix")

    # Redis Streams Configuration
    stream_main: str = Field(default="stream:jobs", description="Main job stream name")
    stream_dlq: str = Field(default="stream:dlq", description="Dead letter stream name")
    consumer_group: str = Field(default="workers", description="Consumer group name")
    block_time_ms: int = Field(default=5000, description="Stream read block time in milliseconds")

    # Job Processing Configuration
    max_retries: int = Field(default=3, ge=0, description="Maximum retry attempts per job")
    worker_poll_timeout: int = Field(
        default=5, ge=1, le=30, description="Worker queue poll timeout in seconds"
    )
    job_lease_timeout: int = Field(
        default=300, ge=60, description="Job lease timeout in seconds (for stuck jobs)"
    )

    # Rate Limiting
    rate_limit_per_min: int = Field(
        default=10, ge=1, description="Max jobs per user per minute"
    )
    max_concurrent_jobs: int = Field(default=5, ge=1, description="Max concurrent jobs per user")

    # API Configuration
    api_host: str = Field(default="0.0.0.0", description="API server host")
    api_port: int = Field(default=8000, ge=1024, le=65535, description="API server port")
    api_reload: bool = Field(default=False, description="Enable auto-reload for development")
    cors_origins: list[str] = Field(
        default=["*"], description="Allowed CORS origins"
    )

    # Observability
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO", description="Logging level"
    )

    # Idempotency
    idempotency_ttl: int = Field(
        default=86400, ge=3600, description="Idempotency key TTL in seconds"
    )

    # Worker Configuration
    worker_graceful_shutdown_timeout: int = Field(
        default=30, ge=5, description="Worker graceful shutdown timeout in seconds"
    )


# Singleton instance
settings = Settings()
