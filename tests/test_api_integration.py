"""End-to-end FastAPI integration tests covering security, idempotency, OOO, retries, and DLQ."""

from __future__ import annotations

import json
import time
from typing import Any

from fastapi.testclient import TestClient

from webhook_lab.config import Settings
from webhook_lab.security import build_signature_header


def _post_signed(
    client: TestClient,
    secret: str,
    payload: dict[str, Any],
    *,
    timestamp: int | None = None,
) -> Any:
    raw = json.dumps(payload).encode("utf-8")
    sig = build_signature_header(secret, raw, timestamp=timestamp)
    return client.post(
        "/webhooks/payments",
        content=raw,
        headers={"Content-Type": "application/json", "X-Webhook-Signature": sig},
    )


def test_health_and_dashboard_endpoints(client: TestClient) -> None:
    h = client.get("/health")
    assert h.status_code == 200
    assert h.json()["status"] == "ok"

    ui = client.get("/")
    assert ui.status_code == 200
    assert "Webhook Reliability Lab" in ui.text


def test_unsigned_and_tampered_webhooks_return_401(client: TestClient, settings: Settings) -> None:
    payload = {
        "event_id": "evt_unauth",
        "payment_id": "pay_unauth",
        "event_type": "payment.captured",
        "amount_cents": 1500,
    }
    resp_missing = client.post("/webhooks/payments", json=payload)
    assert resp_missing.status_code == 401

    resp_wrong = _post_signed(client, "wrong-secret", payload)
    assert resp_wrong.status_code == 401

    resp_expired = _post_signed(
        client, settings.webhook_secret, payload, timestamp=int(time.time()) - 999
    )
    assert resp_expired.status_code == 401


def test_idempotency_deduplicates_identical_deliveries(
    client: TestClient, settings: Settings
) -> None:
    payload = {
        "event_id": "evt_idem_1",
        "payment_id": "pay_idem_1",
        "event_type": "payment.captured",
        "amount_cents": 4200,
    }
    r1 = _post_signed(client, settings.webhook_secret, payload)
    assert r1.status_code == 200
    assert r1.json()["status"] == "processed"
    assert r1.json()["effective_state"] == "captured"

    r2 = _post_signed(client, settings.webhook_secret, payload)
    assert r2.status_code == 200
    assert r2.json()["status"] == "duplicate_ignored"
    assert r2.json()["effective_state"] == "captured"

    state = client.get("/state").json()
    assert len(state["deliveries"]) == 1
    assert state["deliveries"][0]["duplicate_hits"] == 1


def test_out_of_order_events_converge_monotonically(
    client: TestClient, settings: Settings
) -> None:
    first = {
        "event_id": "evt_ooo_1",
        "payment_id": "pay_ooo_1",
        "event_type": "payment.captured",
        "amount_cents": 8900,
    }
    delayed = {
        "event_id": "evt_ooo_2",
        "payment_id": "pay_ooo_1",
        "event_type": "payment.authorized",
        "amount_cents": 8900,
    }
    r1 = _post_signed(client, settings.webhook_secret, first)
    assert r1.status_code == 200
    assert r1.json()["effective_state"] == "captured"
    assert r1.json()["out_of_order"] is False

    r2 = _post_signed(client, settings.webhook_secret, delayed)
    assert r2.status_code == 200
    assert r2.json()["effective_state"] == "captured"
    assert r2.json()["out_of_order"] is True

    payments = client.get("/state").json()["payments"]
    assert payments[0]["effective_state"] == "captured"
    assert payments[0]["out_of_order_count"] == 1
    assert set(payments[0]["seen_events"]) == {"payment.captured", "payment.authorized"}


def test_transient_failures_backoff_to_dlq_and_manual_replay_recovers(
    client: TestClient, settings: Settings
) -> None:
    payload = {
        "event_id": "evt_dlq_1",
        "payment_id": "pay_dlq_1",
        "event_type": "payment.captured",
        "amount_cents": 19900,
        "simulate_failure": "rate_limit_429",
        "retry_after_seconds": 3.0,
    }

    r1 = _post_signed(client, settings.webhook_secret, payload)
    assert r1.status_code == 429
    assert r1.json()["status"] == "retrying"
    assert r1.json()["attempts"] == 1
    assert r1.json()["next_retry_delay_s"] == 3.0

    r2 = _post_signed(client, settings.webhook_secret, payload)
    assert r2.status_code == 429
    assert r2.json()["attempts"] == 2
    assert r2.json()["next_retry_delay_s"] == 3.0

    r3 = _post_signed(client, settings.webhook_secret, payload)
    assert r3.status_code == 202
    assert r3.json()["status"] == "dlq"
    assert r3.json()["attempts"] == 3

    dlq_items = client.get("/state").json()["dlq"]
    assert len(dlq_items) == 1
    assert dlq_items[0]["replayed"] is False
    dlq_id = dlq_items[0]["id"]

    replayed = client.post(f"/dlq/{dlq_id}/replay")
    assert replayed.status_code == 200
    assert replayed.json()["status"] == "replayed"
    assert replayed.json()["effective_state"] == "captured"

    state = client.get("/state").json()
    assert state["dlq"][0]["replayed"] is True
    assert state["payments"][0]["effective_state"] == "captured"


def test_chaos_simulator_endpoints(client: TestClient) -> None:
    for scenario in (
        "valid_flow",
        "duplicate_burst",
        "out_of_order",
        "bad_signature",
        "expired_replay",
        "transient_to_dlq",
    ):
        res = client.post("/simulate", json={"scenario": scenario})
        assert res.status_code == 200
        assert res.json()["scenario"] == scenario
        assert len(res.json()["steps"]) >= 1
