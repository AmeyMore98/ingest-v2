"""Tests for the context writer producer."""

from unittest.mock import AsyncMock

import pytest

from services.api.producers.context_writer import write_raw
from services.common.config import settings
from services.common.models import ContextEvent


@pytest.mark.asyncio
async def test_write_raw_produces_correct_message(mocker):
    """Verify that write_raw calls the producer with the correct arguments."""
    # 1. Setup
    # Mock the producer object
    mock_producer = AsyncMock()
    # Patch get_kafka_producer to return our mock
    mocker.patch(
        "services.api.producers.context_writer.get_kafka_producer",
        return_value=mock_producer,
    )

    event = ContextEvent(
        user_id="test-user",
        context={"data": "point"},
        ts=1234567890,
    )

    # 2. Execute
    await write_raw(event)

    # 3. Assert
    mock_producer.send_and_wait.assert_awaited_once_with(
        topic=settings.KAFKA_CONTEXT_RAW_TOPIC,
        value=event.model_dump(),
        key=event.user_id.encode("utf-8"),
    )
