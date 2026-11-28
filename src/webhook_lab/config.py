"""Runtime configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    webhook_secret: str
    database_url: str
    replay_window_seconds: int
    max_retries: int
    base_backoff_seconds: float
    max_backoff_seconds: float

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            webhook_secret=os.environ.get("WEBHOOK_SECRET", "dev-local-webhook-secret"),
            database_url=os.environ.get("DATABASE_URL", "sqlite:///./webhook_lab.db"),
            replay_window_seconds=int(os.environ.get("REPLAY_WINDOW_SECONDS", "300")),
            max_retries=int(os.environ.get("MAX_RETRIES", "3")),
            base_backoff_seconds=float(os.environ.get("BASE_BACKOFF_SECONDS", "1.0")),
            max_backoff_seconds=float(os.environ.get("MAX_BACKOFF_SECONDS", "30.0")),
        )
