"""Kafka producer and consumer utilities."""

import json
import logging

from aiokafka import AIOKafkaProducer

from services.common.config import settings

logger = logging.getLogger(__name__)

producer: AIOKafkaProducer | None = None


def json_serializer(value: dict) -> bytes:
    """Serialize dict to JSON bytes."""
    return json.dumps(value).encode("utf-8")


async def get_kafka_producer() -> AIOKafkaProducer:
    """
    Get the shared AIOKafkaProducer instance.

    The producer is initialized on first call.
    """
    global producer
    if producer is None:
        logger.info(
            f"Initializing Kafka producer with brokers: {settings.KAFKA_BROKERS}"
        )
        producer = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BROKERS,
            value_serializer=json_serializer,
            acks="all",  # Ensure messages are fully replicated
            enable_idempotence=True,  # Exactly-once semantics
        )
    return producer


async def start_kafka_producer():
    """Start the shared Kafka producer."""
    p = await get_kafka_producer()
    await p.start()
    logger.info("Kafka producer started.")


async def stop_kafka_producer():
    """Stop the shared Kafka producer."""
    if producer:
        logger.info("Stopping Kafka producer...")
        await producer.stop()
        logger.info("Kafka producer stopped.")
