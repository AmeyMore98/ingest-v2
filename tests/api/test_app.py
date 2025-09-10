"""Tests for the main FastAPI application."""

from fastapi.testclient import TestClient

# Assuming the FastAPI app is in services/api/app.py
# We need to import it to test it.
from services.api.app import app

# Create a TestClient instance for the FastAPI app
client = TestClient(app)


def test_health_check():
    """Test the /health endpoint."""  # D200
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
