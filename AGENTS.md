# AGENTS.md — Webhook Reliability Lab

## Purpose & Scope
Reference production webhook and payment API integration harness built in Python 3.12 + FastAPI + SQLAlchemy 2.0 (PostgreSQL or SQLite).

## Dependency & Runtime Commands
Uses `uv` with `pyproject.toml` and `uv.lock`:
- Install dev dependencies: `uv sync`
- Run unit & integration tests: `uv run pytest -v`
- Lint: `uv run ruff check src tests`
- Type check: `uv run mypy src tests`
- Run locally (SQLite): `uv run uvicorn webhook_lab.app:app --reload`
- Run full PostgreSQL stack: `docker compose up --build`

## Core Invariants
1. **Constant-time HMAC + Replay Window:** Every `/webhooks/payments` call must pass `hmac.compare_digest` over `<timestamp>.<raw_body>` within `REPLAY_WINDOW_SECONDS`.
2. **Strict Idempotency:** Settled `event_id` deliveries are recorded once and duplicate hits increment `duplicate_hits` without re-mutating `payment_states`.
3. **Monotonic Out-of-Order Reconciliation:** `payment_states.effective_state` is derived from the union of `seen_events` (`refunded > captured > failed > authorized > created`), so delayed events never regress state.
4. **Bounded Backoff & DLQ Replay:** Transient `429`/`500` errors respect `Retry-After`, move to `dead_letter_events` at `MAX_RETRIES`, and replay idempotently via `POST /dlq/{id}/replay`.
5. **No Committed Secrets:** Never commit `.env` or real credentials; `.env.example` holds redacted placeholders only.
