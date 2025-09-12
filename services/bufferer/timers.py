"""A lightweight, periodic timer to trigger time-based buffer flushes."""

import asyncio
import logging

from services.bufferer import batcher

logger = logging.getLogger(__name__)

_timer_task: asyncio.Task | None = None


async def _timer_loop(flush_callback):
    """Periodically check for and flush stale user buffers."""
    while True:
        await asyncio.sleep(1)
        logger.debug("Timer loop running...")
        try:
            user_ids = batcher.get_all_user_ids()
            for user_id in user_ids:
                # should_flush checks both time and count. This is acceptable as the
                # consumer loop handles the count-based flushes, and this timer
                # acts as a fallback for time-based ones.
                if batcher.should_flush(user_id):
                    logger.info("Timer triggering flush for user %s", user_id)
                    # The callback is expected to be an async function
                    await flush_callback(user_id)
        except Exception:
            logger.exception("Error in timer loop. This should not happen.")


def start(flush_callback):
    """Start the background timer task."""
    global _timer_task
    if _timer_task:
        logger.warning("Timer task already started.")
        return

    _timer_task = asyncio.create_task(_timer_loop(flush_callback))
    logger.info("Buffer flush timer started.")


def stop():
    """Stop the background timer task."""
    global _timer_task
    if _timer_task and not _timer_task.done():
        _timer_task.cancel()
        _timer_task = None
        logger.info("Buffer flush timer stopped.")
