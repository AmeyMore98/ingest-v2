"""Configuration for the application."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings."""

    # Kafka / Redpanda
    KAFKA_BROKERS: str = "localhost:9092"
    KAFKA_CONTEXT_RAW_TOPIC: str = "context.raw"
    KAFKA_CONTEXT_BATCHES_TOPIC: str = "context.batches"
    KAFKA_DLQ_TOPIC: str = "context.raw.dlq"
    KAFKA_BATCHES_DLQ_TOPIC: str = "context.batches.dlq"

    # Batching
    BATCH_MAX_EVENTS: int = 20
    BATCH_MAX_WAIT_SECONDS: int = 45

    # Postgres
    POSTGRES_DSN: str = "postgresql+asyncpg://user:password@localhost:5433/ingestion"

    # Redis
    REDIS_URL: str = "redis://localhost:6379/0"
    REDIS_STATE_TTL_SECONDS: int = 1800

    # OpenRouter (LLM)
    OPENROUTER_BASE_URL: str = "https://openrouter.ai/api/v1"
    OPENROUTER_API_KEY: str = ""

    # LLM client
    LLM_TIMEOUT_SECONDS: int = 150
    LLM_MAX_RETRIES: int = 3

    # Auth
    REQUIRE_AUTH: bool = False

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")


settings = Settings()
