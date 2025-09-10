"""Structured logging configuration and utilities."""

import logging
import sys
from contextvars import ContextVar

from pythonjsonlogger import json as jsonlogger

# Context variable for storing request/trace ID
request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)


class CustomJsonFormatter(jsonlogger.JsonFormatter):
    """Custom JSON formatter to include request_id and format levels."""

    def add_fields(self, log_record, record, message_dict):
        """Add custom fields to the log record."""
        super(CustomJsonFormatter, self).add_fields(log_record, record, message_dict)
        if not log_record.get("timestamp"):
            log_record["timestamp"] = self.formatTime(record, self.datefmt)
        if log_record.get("level"):
            log_record["level"] = log_record["level"].upper()
        else:
            log_record["level"] = record.levelname

        # Add request_id if available
        request_id = request_id_var.get()
        if request_id:
            log_record["request_id"] = request_id


def configure_logging():
    """Configure the root logger with a custom JSON formatter."""
    logger = logging.getLogger()
    # Set default level to INFO, can be overridden by env vars
    logger.setLevel(logging.INFO)

    # Remove existing handlers to prevent duplicate logs
    if logger.handlers:
        for handler in logger.handlers:
            logger.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)
    formatter = CustomJsonFormatter("%(timestamp)s %(level)s %(name)s %(message)s")
    handler.setFormatter(formatter)
    logger.addHandler(handler)

    # Optional: Configure specific loggers if needed
    # logging.getLogger('uvicorn').propagate = False
    # logging.getLogger('uvicorn.access').propagate = False


# Call configure_logging on import to set up the logger
configure_logging()


def set_request_id(request_id: str):
    """Set the current request ID for logging context."""
    request_id_var.set(request_id)


def clear_request_id():
    """Clear the current request ID."""
    request_id_var.set(None)
