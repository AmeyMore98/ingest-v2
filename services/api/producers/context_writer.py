"""Functions for writing context events to Kafka."""

import logging

from services.common.config import settings
from services.common.kafka import get_kafka_producer
from services.common.models import ContextEvent

logger = logging.getLogger(__name__)


async def write_raw(event: ContextEvent):
    """Produce a raw context event to the appropriate Kafka topic."""
    producer = await get_kafka_producer()
    event_dict = event.model_dump()
    key = event.user_id.encode("utf-8")

    logger.info(
        "Producing event for user_id '%s' to topic '%s'",
        event.user_id,
        settings.KAFKA_CONTEXT_RAW_TOPIC,
    )
    await producer.send_and_wait(
        topic=settings.KAFKA_CONTEXT_RAW_TOPIC, value=event_dict, key=key
    )
    logger.info("Successfully produced event for user_id '%s'", event.user_id)
