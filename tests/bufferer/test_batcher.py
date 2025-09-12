"""Tests for the per-user in-memory batcher."""

import asyncio
import time
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from pytest import MonkeyPatch

from services.bufferer import batcher
from services.common.config import settings
from services.common.models import ContextEvent

USER_ID = "test-user-1"

# Mark all tests in this file as asyncio
pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture(autouse=True)
def clear_batcher_state():
    """Clear the singleton batcher state before and after each test."""
    # This is important because the batcher is a module-level singleton.
    # We access the internal instance to clear its state.
    batcher._instance._buffers.clear()
    batcher._instance._first_ts.clear()
    batcher._instance._max_offset.clear()
    yield
    batcher._instance._buffers.clear()
    batcher._instance._first_ts.clear()
    batcher._instance._max_offset.clear()


@pytest.fixture
def mock_kafka_producer():
    """Mock the Kafka producer to prevent network calls."""
    with patch("services.bufferer.batcher.get_kafka_producer") as mock_get_producer:
        mock_producer = AsyncMock()
        mock_producer.send_and_wait = AsyncMock()
        mock_get_producer.return_value = mock_producer
        yield mock_producer


def create_event(offset: int, user_id: str = USER_ID) -> ContextEvent:
    """Create a new ContextEvent for testing."""
    return ContextEvent(
        user_id=user_id,
        context={"data": "p"},
        ts=int(time.time() * 1000),
        offset=offset,
    )


async def test_batcher_append():
    """Verify that appending an event increases buffer size."""
    event = create_event(offset=0)
    await batcher.append(event)
    assert batcher.get_buffer_size(USER_ID) == 1


async def test_should_flush_by_count(monkeypatch: MonkeyPatch):
    """Verify that the buffer is flushed when it reaches the max event count."""
    monkeypatch.setattr(settings, "BATCH_MAX_EVENTS", 5)
    for i in range(settings.BATCH_MAX_EVENTS):
        await batcher.append(create_event(offset=i))

    assert batcher.should_flush(USER_ID) is True
    assert batcher.get_buffer_size(USER_ID) == 5


async def test_should_not_flush_by_count(monkeypatch: MonkeyPatch):
    """Verify that the buffer is not flushed before it reaches the max event count."""
    monkeypatch.setattr(settings, "BATCH_MAX_EVENTS", 5)
    await batcher.append(create_event(offset=0))
    assert batcher.should_flush(USER_ID) is False


async def test_should_flush_by_time(monkeypatch: MonkeyPatch):
    """Verify that the buffer is flushed when it reaches the max wait time."""
    monkeypatch.setattr(settings, "BATCH_MAX_WAIT_SECONDS", 1)
    await batcher.append(create_event(offset=0))
    assert batcher.should_flush(USER_ID) is False
    await asyncio.sleep(1.1)
    assert batcher.should_flush(USER_ID) is True


async def test_flush_clears_buffer(mock_kafka_producer: AsyncMock):
    """Verify that flushing a buffer clears it and sends to Kafka."""
    await batcher.append(create_event(offset=0))
    assert batcher.get_buffer_size(USER_ID) == 1

    await batcher.flush(USER_ID)

    # Assert that the buffer is now empty
    assert batcher.get_buffer_size(USER_ID) == 0
    assert not batcher.should_flush(USER_ID)

    # Assert that the producer was called
    mock_kafka_producer.send_and_wait.assert_called_once()
    call_args = mock_kafka_producer.send_and_wait.call_args
    assert call_args.kwargs["topic"] == settings.KAFKA_CONTEXT_BATCHES_TOPIC
    assert call_args.kwargs["key"] == USER_ID.encode("utf-8")
    assert call_args.kwargs["value"]["user_id"] == USER_ID
    assert len(call_args.kwargs["value"]["events"]) == 1


async def test_multi_user_buffers_are_isolated(monkeypatch: MonkeyPatch):
    """Verify that buffers for different users are isolated."""
    user_1 = "user-1"
    user_2 = "user-2"
    monkeypatch.setattr(settings, "BATCH_MAX_EVENTS", 3)

    await batcher.append(create_event(offset=0, user_id=user_1))
    await batcher.append(create_event(offset=1, user_id=user_1))
    await batcher.append(create_event(offset=2, user_id=user_2))

    assert batcher.get_buffer_size(user_1) == 2
    assert batcher.get_buffer_size(user_2) == 1
    assert batcher.should_flush(user_1) is False
    assert batcher.should_flush(user_2) is False

    await batcher.append(create_event(offset=3, user_id=user_1))
    assert batcher.should_flush(user_1) is True
    assert batcher.should_flush(user_2) is False
