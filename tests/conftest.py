"""Shared pytest fixtures for Grid Risk Engine tests."""

from __future__ import annotations

from typing import Any, Iterator

import mongomock
import pytest

from src.config import GridSettings


@pytest.fixture
def settings() -> GridSettings:
    """Return isolated GridSettings independent of any local .env file."""
    return GridSettings(_env_file=None)


@pytest.fixture
def mock_db(settings: GridSettings) -> Iterator[Any]:
    """Provide a clean in-memory mongomock database per test."""
    client = mongomock.MongoClient(tz_aware=True)
    db = client[settings.mongo_db]
    try:
        yield db
    finally:
        client.close()
