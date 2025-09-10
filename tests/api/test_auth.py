"""Tests for the authentication dependency."""

from fastapi.testclient import TestClient

from services.api.app import app

client = TestClient(app)


def test_ingest_auth_required_missing_header(mocker):
    """Test ingest endpoint when auth is required but header is missing."""
    mocker.patch("services.common.config.settings.REQUIRE_AUTH", True)
    event_data = {
        "user_id": "test_user_1",
        "context": {"key": "value"},
        "ts": 1678886400000,
    }
    response = client.post("/ingest", json=event_data)
    assert response.status_code == 401
    assert response.json() == {"detail": "Authorization header is missing"}


def test_ingest_auth_required_invalid_scheme(mocker):
    """Test ingest endpoint when auth is required but scheme is invalid."""
    mocker.patch("services.common.config.settings.REQUIRE_AUTH", True)
    event_data = {
        "user_id": "test_user_2",
        "context": {"key": "value"},
        "ts": 1678886400000,
    }
    headers = {"Authorization": "Token some_token"}
    response = client.post("/ingest", json=event_data, headers=headers)
    assert response.status_code == 401
    assert response.json() == {
        "detail": "Invalid authorization scheme. Expected 'Bearer'."
    }


def test_ingest_auth_required_missing_token(mocker):
    """Test ingest endpoint when auth is required but token is missing."""
    mocker.patch("services.common.config.settings.REQUIRE_AUTH", True)
    event_data = {
        "user_id": "test_user_3",
        "context": {"key": "value"},
        "ts": 1678886400000,
    }
    headers = {"Authorization": "Bearer "}
    response = client.post("/ingest", json=event_data, headers=headers)
    assert response.status_code == 401
    assert response.json() == {"detail": "Token is missing"}


def test_ingest_auth_required_valid_token(mocker):
    """Test ingest endpoint when auth is required and token is valid."""
    mocker.patch("services.common.config.settings.REQUIRE_AUTH", True)
    mocker.patch("services.api.routers.ingest.write_raw", return_value=None)
    event_data = {
        "user_id": "test_user_4",
        "context": {"key": "value"},
        "ts": 1678886400000,
    }
    headers = {"Authorization": "Bearer valid_token"}
    response = client.post("/ingest", json=event_data, headers=headers)
    assert response.status_code == 202
    assert response.json() == {"message": "Event accepted", "user_id": "test_user_4"}


def test_ingest_auth_not_required(mocker):
    """Test ingest endpoint when auth is not required."""
    mocker.patch("services.common.config.settings.REQUIRE_AUTH", False)
    mocker.patch("services.api.routers.ingest.write_raw", return_value=None)
    event_data = {
        "user_id": "test_user_5",
        "context": {"key": "value"},
        "ts": 1678886400000,
    }
    response = client.post("/ingest", json=event_data)
    assert response.status_code == 202
    assert response.json() == {"message": "Event accepted", "user_id": "test_user_5"}
