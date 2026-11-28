# Webhook Reliability Lab

A production-oriented reference harness for the five failure modes that most commonly break B2B payment and SaaS API integrations:

1. **HMAC-SHA256 Signature & Replay Protection** — constant-time `hmac.compare_digest` verification over `<timestamp>.<raw_body>` with configurable replay-window enforcement (`X-Webhook-Signature: t=<unix>,v1=<hex>`).
2. **Idempotency Ledger** — unique `event_id` enforcement (`webhook_deliveries`) so duplicate webhook bursts return `200 duplicate_ignored` and increment `duplicate_hits` without double-applying state transitions.
3. **Monotonic Out-of-Order State Reconciliation** — resolves canonical payment state from the set of observed events (`refunded > captured > failed > authorized > created`), preventing delayed `payment.authorized` or `payment.created` deliveries from regressing an already `captured` payment.
4. **Bounded Exponential Backoff & Dead-Letter Queue (DLQ)** — respects upstream `Retry-After` hints on `429`/`503` failures, routes exhausted deliveries (`attempts >= MAX_RETRIES`) into `dead_letter_events`, and exposes one-click idempotent replay (`POST /dlq/{id}/replay`).
5. **Interactive Chaos Console** — built-in web UI at `/` to fire signed valid lifecycles, 3x duplicate bursts, out-of-order deliveries, invalid HMAC signatures, expired replay attacks, and `HTTP 429` backoff-to-DLQ flows while inspecting live database tables.

## Architecture

```text
Signed Webhook (X-Webhook-Signature: t=...,v1=...)
        │
        ▼
[1] HMAC-SHA256 + Replay Window Gate (401 on tamper / wrong secret / stale ts)
        │
        ▼
[2] Idempotency Gate (webhook_deliveries.event_id UNIQUE -> duplicate_ignored)
        │
        ▼
[3] Transient Error / Retry-After Backoff ──(attempts >= MAX_RETRIES)──► Dead-Letter Queue
        │                                                                      │
        ▼                                                         POST /dlq/{id}/replay
[4] Monotonic Out-of-Order State Machine (payment_states) ◄────────────────────┘
```

## Quickstart

### Local (Python 3.12 + `uv`, zero-config SQLite)
```bash
uv sync
uv run uvicorn webhook_lab.app:app --reload
# Open http://127.0.0.1:8000 for the Chaos Console
```

### Full Stack (PostgreSQL 16 + FastAPI via Docker Compose)
```bash
cp .env.example .env
docker compose up --build
```

## Verification

```bash
uv run ruff check src tests
uv run mypy src tests
uv run pytest -v
```

## Key Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/` | Interactive Chaos Console UI |
| `GET` | `/health` | Service health & active retry/replay config |
| `POST` | `/webhooks/payments` | Signed webhook ingestion endpoint |
| `POST` | `/simulate` | Trigger built-in signed chaos scenarios |
| `POST` | `/dlq/{dlq_id}/replay` | Idempotently replay a dead-lettered event |
| `GET` | `/state` | Live JSON snapshot of payments, deliveries, and DLQ |
