"""Tests for the config module."""

import os
from unittest.mock import patch

from services.common.config import Settings


def test_settings_override_from_env():
    """Verify that settings are correctly overridden by environment variables."""
    # Given: Environment variables are set
    test_env = {
        "KAFKA_BROKERS": "kafka:9092",
        "POSTGRES_DSN": "postgresql+asyncpg://test:test@localhost:5432/test",
        "BATCH_MAX_EVENTS": "100",
    }

    with patch.dict(os.environ, test_env):
        # When: Settings are loaded
        settings = Settings()

        # Then: Settings reflect the environment variables
        assert settings.KAFKA_BROKERS == "kafka:9092"
        assert (
            settings.POSTGRES_DSN
            == "postgresql+asyncpg://test:test@localhost:5432/test"
        )
        assert settings.BATCH_MAX_EVENTS == 100
