"""In-memory, per-user batching logic."""

import hashlib
import logging
import time
from collections import defaultdict
from typing import cast

from services.common.config import settings
from services.common.kafka import get_kafka_producer
from services.common.models import BatchEnvelope, ContextEvent

# Type alias for clarity
UserId = str

logger = logging.getLogger(__name__)


class _Batcher:
    """Hold buffers and metadata for each user."""

    def __init__(self):
        self._buffers: dict[UserId, list[ContextEvent]] = defaultdict(list)
        self._first_ts: dict[UserId, float] = {}
        self._max_offset: dict[UserId, int] = {}

    def append(self, event: ContextEvent):
        """Append an event to a user's buffer."""
        user_id = event.user_id
        self._buffers[user_id].append(event)

        if user_id not in self._first_ts:
            self._first_ts[user_id] = time.time()

        # Offset must be present on events from consumer
        offset = cast(int, event.offset)
        self._max_offset[user_id] = max(self._max_offset.get(user_id, -1), offset)

    def should_flush(self, user_id: UserId) -> bool:
        """Determine if a user's buffer should be flushed based on size or time."""
        if user_id not in self._buffers or not self._buffers[user_id]:
            return False

        # 1. Flush if buffer is full
        if len(self._buffers[user_id]) >= settings.BATCH_MAX_EVENTS:
            return True

        # 2. Flush if buffer is old
        if (
            time.time() - self._first_ts.get(user_id, time.time())
            >= settings.BATCH_MAX_WAIT_SECONDS
        ):
            return True

        return False

    async def flush(self, user_id: UserId) -> None:
        """Build a batch, produce it to Kafka, and clear the user's buffer."""
        if user_id not in self._buffers or not self._buffers[user_id]:
            return

        events = self._buffers.pop(user_id, [])
        start_ts = self._first_ts.pop(user_id, time.time())
        end_offset = self._max_offset.pop(user_id, -1)

        if not events:
            return

        # Deterministic batch_id for idempotency
        batch_id_str = f"{user_id}:{end_offset}"
        batch_id = hashlib.sha256(batch_id_str.encode("utf-8")).hexdigest()

        envelope = BatchEnvelope(
            batch_id=batch_id,
            user_id=user_id,
            events=events,
            window={
                "start_ts": int(start_ts * 1000),
                "end_ts": int(time.time() * 1000),
            },
        )

        try:
            producer = await get_kafka_producer()
            await producer.send_and_wait(
                topic=settings.KAFKA_CONTEXT_BATCHES_TOPIC,
                key=user_id.encode("utf-8"),
                value=envelope.model_dump(mode="json"),
            )
            logger.info(
                "Flushed batch %s for user %s with %d events.",
                batch_id,
                user_id,
                len(events),
            )
        except Exception:
            logger.exception(
                "Failed to produce batch %s for user %s. Re-queueing events.",
                batch_id,
                user_id,
            )
            # Naive re-queueing. In a real system, this would need a backoff
            # or DLQ strategy.
            self._buffers[user_id] = events + self._buffers.get(user_id, [])
            self._first_ts[user_id] = start_ts
            self._max_offset[user_id] = end_offset

    def get_all_user_ids(self) -> list[UserId]:
        """Return all user_ids currently in the buffer."""
        return list(self._buffers.keys())

    def get_buffer_size(self, user_id: UserId) -> int:
        """Return the current size of a user's buffer."""
        return len(self._buffers.get(user_id, []))


# --- Module-level singleton interface ---

_instance = _Batcher()


async def append(event: ContextEvent):
    """Append an event to a user's buffer (async wrapper)."""
    _instance.append(event)


def should_flush(user_id: UserId) -> bool:
    """Determine if a user's buffer should be flushed."""
    return _instance.should_flush(user_id)


async def flush(user_id: UserId) -> None:
    """Flush a user's buffer, producing a batch to Kafka."""
    await _instance.flush(user_id)


def get_all_user_ids() -> list[UserId]:
    """Return all user_ids currently in the buffer."""
    return _instance.get_all_user_ids()


def get_buffer_size(user_id: UserId) -> int:
    """Return the current size of a user's buffer."""
    return _instance.get_buffer_size(user_id)
