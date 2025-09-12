"""Tests for the bufferer timer."""

import asyncio
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from services.bufferer import timers

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture(autouse=True)
async def stop_timer_after_test():
    """Ensure the timer is stopped after each test."""
    yield
    if timers._timer_task:
        timers._timer_task.cancel()
        try:
            await timers._timer_task
        except asyncio.CancelledError:
            pass
        timers._timer_task = None


@patch("services.bufferer.timers.batcher")
async def test_timer_triggers_flush(mock_batcher):
    """Verify the timer calls the flush_callback for a stale buffer."""
    mock_batcher.get_all_user_ids.return_value = ["user-1"]
    mock_batcher.should_flush.return_value = True
    flush_callback = AsyncMock()

    timers.start(flush_callback)
    # Give the timer loop a moment to run and trigger the flush
    await asyncio.sleep(1.5)

    flush_callback.assert_called_once_with("user-1")


@patch("services.bufferer.timers.batcher")
async def test_timer_does_not_trigger_flush(mock_batcher):
    """Verify the timer does not call flush_callback for a fresh buffer."""
    mock_batcher.get_all_user_ids.return_value = ["user-1"]
    mock_batcher.should_flush.return_value = False
    flush_callback = AsyncMock()

    timers.start(flush_callback)
    await asyncio.sleep(1.5)

    flush_callback.assert_not_called()


@patch("services.bufferer.timers.batcher")
async def test_timer_handles_multiple_users(mock_batcher):
    """Verify the timer handles multiple users correctly."""
    mock_batcher.get_all_user_ids.return_value = ["user-1", "user-2", "user-3"]

    def should_flush_side_effect(user_id):
        return user_id in ["user-1", "user-3"]

    mock_batcher.should_flush.side_effect = should_flush_side_effect
    flush_callback = AsyncMock()

    timers.start(flush_callback)
    await asyncio.sleep(1.5)

    assert flush_callback.call_count == 2
    flush_callback.assert_any_call("user-1")
    flush_callback.assert_any_call("user-3")
