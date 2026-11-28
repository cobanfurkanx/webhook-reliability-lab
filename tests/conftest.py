"""Shared pytest fixtures for isolated database state per test."""

from __future__ import annotations

import secrets
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from webhook_lab.app import create_app
from webhook_lab.config import Settings


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    return Settings(
        webhook_secret=secrets.token_hex(24),
        database_url=f"sqlite:///{tmp_path / 'test.db'}",
        replay_window_seconds=300,
        max_retries=3,
        base_backoff_seconds=1.0,
        max_backoff_seconds=10.0,
    )


@pytest.fixture()
def client(settings: Settings) -> TestClient:
    app = create_app(settings=settings)
    return TestClient(app)
