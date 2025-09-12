"""Main entry point for the bufferer service."""

import asyncio
import logging
import signal

from services.bufferer import batcher, consumer, timers
from services.common.kafka import start_kafka_producer, stop_kafka_producer
from services.common.logging import configure_logging


def main():
    """Run the bufferer service."""
    configure_logging()
    logger = logging.getLogger(__name__)
    loop = asyncio.get_event_loop()

    async def run():
        logger.info("Starting bufferer service...")
        await start_kafka_producer()
        timers.start(batcher.flush)
        consumer_task = loop.create_task(consumer.consume())
        await asyncio.gather(consumer_task)

    async def shutdown():
        logger.info("Shutting down bufferer service...")
        timers.stop()
        # This will cause the consumer loop to exit and trigger the finally block.
        for task in asyncio.all_tasks(loop=loop):
            if not task.done():
                task.cancel()
        await stop_kafka_producer()

    def handle_shutdown_signal(sig):
        logger.info("Received shutdown signal: %s", sig.name)
        loop.create_task(shutdown())

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, handle_shutdown_signal, sig)

    try:
        loop.run_until_complete(run())
    except asyncio.CancelledError:
        logger.info("Event loop was cancelled.")
    finally:
        loop.run_until_complete(loop.shutdown_asyncgens())
        loop.close()
        logger.info("Bufferer service shut down gracefully.")


if __name__ == "__main__":
    main()
