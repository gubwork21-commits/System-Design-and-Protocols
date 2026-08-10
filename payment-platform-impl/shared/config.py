"""Centralised application settings loaded from environment variables via
pydantic-settings. Every tunable value for the platform lives here so the API,
worker, saga orchestrator, and outbox poller all read from one source of truth.
"""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # --- Database / cache ---
    DATABASE_URL: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/payments"
    REDIS_URL: str = "redis://localhost:6379/0"

    # --- Security ---
    # Default is a development-only value (>= 32 chars). Override in production.
    SECRET_KEY: str = "dev-secret-not-for-production-0000000000000000"
    ENVIRONMENT: str = "development"  # development | staging | production
    LOG_LEVEL: str = "INFO"

    # --- Worker ---
    WORKER_CONCURRENCY: int = 4
    MAX_RETRY_ATTEMPTS: int = 3
    QUEUE_POLL_INTERVAL: float = 0.1
    LOCK_TTL_MS: int = 30_000

    # --- Rate limiting ---
    RATE_LIMIT_STANDARD: int = 1000      # req/min for standard tenants
    RATE_LIMIT_PREMIUM: int = 10_000     # req/min for premium tenants

    # --- Outbox ---
    OUTBOX_POLL_INTERVAL: float = 0.5
    OUTBOX_BATCH_SIZE: int = 100


@lru_cache
def get_settings() -> Settings:
    """Return the process-wide settings singleton."""
    return Settings()


# Module-level convenience singleton (used by `from shared.config import settings`).
settings = get_settings()
