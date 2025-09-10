"""API router for context ingestion."""

import logging

from fastapi import APIRouter, Depends, Response, status

from services.api.deps.auth import verify_auth_token
from services.api.producers.context_writer import write_raw
from services.common.logging import request_id_var
from services.common.models import ContextEvent

logger = logging.getLogger(__name__)

router = APIRouter()


@router.post(
    "/ingest",
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(verify_auth_token)],
)
async def ingest_context(event: ContextEvent, response: Response):
    """
    Ingest a context event from a client.

    Validates the input, produces it to Kafka, and returns 202 Accepted.
    """  # D205
    logger.info(f"Received context event for user_id: {event.user_id}")
    logger.info("Received context event", extra={"user_id": event.user_id})

    await write_raw(event)

    request_id = request_id_var.get()
    if request_id:
        response.headers["X-Request-Id"] = request_id

    return {"message": "Event accepted", "user_id": event.user_id}
