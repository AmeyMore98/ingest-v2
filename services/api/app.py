"""FastAPI application for context ingestion."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

# Assuming configure_logging is callable
from services.api.routers import ingest  # Added import
from services.common.kafka import start_kafka_producer, stop_kafka_producer
from services.common.logging import (
    configure_logging,
)

# Configure logging as early as possible
configure_logging()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Context manager for managing the lifespan of the FastAPI application.

    Handles startup and shutdown events.
    """  # D205
    logger.info("FastAPI application starting up...")
    await start_kafka_producer()
    yield
    logger.info("FastAPI application shutting down...")
    await stop_kafka_producer()


app = FastAPI(
    title="Context Ingestion API",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(ingest.router)  # Added router


@app.get("/health", summary="Health check endpoint")
async def health_check():
    """Return a simple status message to indicate the API is running."""  # D200, D401
    logger.info("Health check endpoint called.")
    return {"status": "ok"}
