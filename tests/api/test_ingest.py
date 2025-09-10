"""Tests for the ingest router."""

import pytest
from fastapi.testclient import TestClient

from services.api.app import app
from services.common.models import ContextEvent

client = TestClient(app)


@pytest.mark.asyncio
async def test_ingest_context_good_payload(mocker):
    """Test POST /ingest with a valid ContextEvent payload."""  # D200
    # Mock the kafka producer call
    mock_write_raw = mocker.patch(
        "services.api.routers.ingest.write_raw", return_value=None
    )

    payload = {
        "user_id": "test_user_123",
        "context": {"key": "value", "another": 123},
        "ts": 1678886400000,  # Example timestamp in milliseconds
    }
    response = client.post("/ingest", json=payload)

    assert response.status_code == 202
    assert response.json() == {"message": "Event accepted", "user_id": "test_user_123"}

    # Assert that our mock was called correctly
    expected_event = ContextEvent(**payload)
    mock_write_raw.assert_awaited_once_with(expected_event)


def test_ingest_context_bad_payload_missing_user_id():
    """Test POST /ingest with a payload missing user_id."""  # D200
    payload = {"context": {"key": "value"}, "ts": 1678886400000}
    response = client.post("/ingest", json=payload)
    assert response.status_code == 422
    # FastAPI's validation error details can vary, so check for a key part
    assert "user_id" in response.json()["detail"][0]["loc"]


def test_ingest_context_bad_payload_invalid_ts_type():
    """Test POST /ingest with a payload having invalid type for ts."""  # D200
    payload = {
        "user_id": "test_user_123",
        "context": {"key": "value"},
        "ts": "not_an_int",  # Invalid type
    }
    response = client.post("/ingest", json=payload)
    assert response.status_code == 422
    assert "ts" in response.json()["detail"][0]["loc"]
