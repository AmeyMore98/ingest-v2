"""A simple in-memory batcher for context events."""

import asyncio
import logging

from services.common.models import ContextEvent

logger = logging.getLogger(__name__)


async def append(event: ContextEvent) -> None:
    """Append an event to a user's batch (placeholder)."""
    logger.info("Appending event for user %s to batch", event.user_id)
    # In the next task, this will actually buffer events.
    await asyncio.sleep(0)  # dummy await
