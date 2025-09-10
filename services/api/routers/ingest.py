"""API router for context ingestion."""

import logging

from fastapi import APIRouter, Depends, status

from services.api.deps.auth import verify_auth_token
from services.common.models import ContextEvent

logger = logging.getLogger(__name__)

router = APIRouter()


@router.post(
    "/ingest",
    status_code=status.HTTP_202_ACCEPTED,
    dependencies=[Depends(verify_auth_token)],
)
async def ingest_context(event: ContextEvent):
    """
    Ingest a context event from a client.

    Validates the input and returns 202 Accepted.
    """  # D205
    logger.info(f"Received context event for user_id: {event.user_id}")
    # In a later task, this will produce to Kafka.
    # For now, just validate and return.

    # Basic validation as per task description:
    # user_id str, context dict (~8 bytes), ts int ms.
    # Pydantic model handles type validation.
    # For context size, we can add a custom validator in ContextEvent if needed,
    # but for now, assuming Pydantic's dict validation is sufficient.

    return {"message": "Event accepted", "user_id": event.user_id}
