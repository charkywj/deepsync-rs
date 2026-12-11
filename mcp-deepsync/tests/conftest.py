"""Shared test fixtures."""

from __future__ import annotations

import pytest

from mcp_deepsync.client import DeepsyncClient
from mcp_deepsync.config import Settings


@pytest.fixture
def settings() -> Settings:
    return Settings(deepsync_api_url="http://localhost:9999/api/v1")


@pytest.fixture
def client(settings: Settings) -> DeepsyncClient:
    return DeepsyncClient(settings)
