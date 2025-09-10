"""Tests for the bufferer Kafka consumer."""

import asyncio
import json
from unittest.mock import AsyncMock, patch

import pytest
from aiokafka import AIOKafkaProducer

from services.bufferer import consumer
from services.common.config import settings
from services.common.models import ContextEvent

# Mark all tests in this file as asyncio
pytestmark = pytest.mark.asyncio


@patch("services.bufferer.batcher.append", new_callable=AsyncMock)
async def test_consumer_handles_valid_messages(mock_append):
    """Test that the consumer reads from the topic and calls the batcher."""
    producer = AIOKafkaProducer(bootstrap_servers=settings.KAFKA_BROKERS)
    await producer.start()

    test_event_data = {
        "user_id": "test-user-1",
        "context": {"data": "example"},
        "ts": 1736472000000,
    }
    key = test_event_data["user_id"].encode("utf-8")
    value = json.dumps(test_event_data).encode("utf-8")

    try:
        # Start the consumer in the background
        consumer_task = asyncio.create_task(consumer.consume())
        # Give the consumer a moment to start and subscribe
        await asyncio.sleep(2)

        # Produce a message
        await producer.send_and_wait(
            settings.KAFKA_CONTEXT_RAW_TOPIC, value=value, key=key
        )
        await asyncio.sleep(1)  # Wait for the message to be processed

        # Verify that the batcher was called correctly
        mock_append.assert_called_once()
        call_args = mock_append.call_args[0]
        received_event: ContextEvent = call_args[0]

        assert isinstance(received_event, ContextEvent)
        assert received_event.user_id == test_event_data["user_id"]
        assert received_event.context == test_event_data["context"]
        assert received_event.ts == test_event_data["ts"]
        assert received_event.offset is not None

    finally:
        # Clean up
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
        await consumer.shutdown()
        await producer.stop()
