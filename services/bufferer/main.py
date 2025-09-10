"""Main entry point for the bufferer service."""

import asyncio
import logging
import signal

from services.bufferer import consumer
from services.common.logging import configure_logging


def main():
    """Run the bufferer service."""
    configure_logging()
    logger = logging.getLogger(__name__)
    loop = asyncio.get_event_loop()

    async def run():
        logger.info("Starting bufferer service...")
        consumer_task = loop.create_task(consumer.consume())
        await asyncio.gather(consumer_task)

    def handle_shutdown(sig):
        logger.info("Received shutdown signal: %s", sig.name)
        # This will cause the consumer loop to exit and trigger the finally block.
        for task in asyncio.all_tasks(loop=loop):
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, handle_shutdown, sig)

    try:
        loop.run_until_complete(run())
    except asyncio.CancelledError:
        logger.info("Event loop was cancelled. Shutting down.")
    finally:
        loop.close()
        logger.info("Bufferer service shut down gracefully.")


if __name__ == "__main__":
    main()
