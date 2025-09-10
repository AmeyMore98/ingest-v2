"""Tests for the Kafka module."""

import pytest

from services.common.kafka import start_kafka_producer, stop_kafka_producer


@pytest.mark.asyncio
async def test_kafka_producer_lifecycle():
    """Test that the Kafka producer can start and stop successfully."""
    # This test requires the Docker Compose infrastructure to be running.
    try:
        await start_kafka_producer()
    finally:
        await stop_kafka_producer()
