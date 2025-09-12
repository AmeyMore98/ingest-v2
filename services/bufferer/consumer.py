"""Kafka consumer for the bufferer service."""

import json
import logging

from aiokafka import AIOKafkaConsumer, ConsumerRecord
from pydantic import ValidationError

from services.bufferer import batcher
from services.common.config import settings
from services.common.models import ContextEvent

logger = logging.getLogger(__name__)

_consumer: AIOKafkaConsumer | None = None


async def _handle_message(record: ConsumerRecord):
    """Handle a single raw context event."""
    logger.debug(
        "Received message: key=%s, partition=%d, offset=%d",
        record.key,
        record.partition,
        record.offset,
    )
    try:
        # Key is user_id from the producer, which should match the payload
        key_user_id = record.key.decode("utf-8")
        data = json.loads(record.value)
        if data.get("user_id") != key_user_id:
            logger.warning(
                "Message key '%s' does not match payload user_id '%s'",
                key_user_id,
                data.get("user_id"),
            )
        event = ContextEvent(**data, offset=record.offset)
        await batcher.append(event)

        # After appending, check if we should flush based on count
        if batcher.should_flush(event.user_id):
            logger.info(
                "Count-based flush triggered for user %s",
                event.user_id,
            )
            await batcher.flush(event.user_id)

    except (ValidationError, json.JSONDecodeError, UnicodeDecodeError) as e:
        logger.error("Malformed message received, skipping: %s", e, exc_info=True)
        # In a later task, this will go to a DLQ.


async def consume():
    """Consume from the raw context topic and dispatch to the batcher."""
    global _consumer
    _consumer = AIOKafkaConsumer(
        settings.KAFKA_CONTEXT_RAW_TOPIC,
        bootstrap_servers=settings.KAFKA_BROKERS,
        group_id="bufferer",
        enable_auto_commit=True,
        auto_offset_reset="earliest",
    )
    await _consumer.start()
    logger.info(
        "Consumer started for topic '%s' with group_id 'bufferer'",
        settings.KAFKA_CONTEXT_RAW_TOPIC,
    )
    try:
        async for record in _consumer:
            await _handle_message(record)
    finally:
        logger.info("Consumer is shutting down.")
        await _consumer.stop()


async def shutdown():
    """Gracefully shut down the consumer."""
    if _consumer:
        await _consumer.stop()
