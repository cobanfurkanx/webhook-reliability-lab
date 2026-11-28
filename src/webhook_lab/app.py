"""FastAPI application exposing webhook ingestion, chaos simulator, DLQ replay, and dashboard."""

from __future__ import annotations

import json
import secrets
import time
import uuid
from dataclasses import asdict
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy import desc, select
from sqlalchemy.orm import Session, sessionmaker

from webhook_lab.config import Settings
from webhook_lab.db import (
    DeadLetterEvent,
    PaymentState,
    WebhookDelivery,
    create_db_engine,
    init_db,
)
from webhook_lab.processor import WebhookEvent, ingest_webhook_event, replay_dead_letter
from webhook_lab.security import (
    SignatureVerificationError,
    build_signature_header,
    verify_signature_header,
)

STATIC_DIR = Path(__file__).resolve().parent / "static"


class ChaosTriggerRequest(BaseModel):
    scenario: str = Field(
        description=(
            "valid_flow | duplicate_burst | out_of_order | "
            "bad_signature | expired_replay | transient_to_dlq"
        )
    )
    payment_id: str | None = None


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or Settings.from_env()
    engine = create_db_engine(cfg.database_url)
    session_factory: sessionmaker[Session] = init_db(engine)

    app = FastAPI(
        title="Webhook Reliability Lab",
        version="0.1.0",
        description=(
            "Reference webhook & payment API integration harness demonstrating HMAC-SHA256 "
            "verification, idempotency, monotonic out-of-order reconciliation, backoff retries, "
            "and DLQ replay."
        ),
    )
    app.state.settings = cfg
    app.state.session_factory = session_factory

    @app.get("/", response_class=HTMLResponse)
    def dashboard() -> HTMLResponse:
        html_path = STATIC_DIR / "index.html"
        return HTMLResponse(content=html_path.read_text(encoding="utf-8"))

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "replay_window_seconds": cfg.replay_window_seconds,
            "max_retries": cfg.max_retries,
        }

    @app.post("/webhooks/payments")
    async def receive_payment_webhook(
        request: Request,
        x_webhook_signature: str | None = Header(default=None),
    ) -> JSONResponse:
        raw_body = await request.body()
        try:
            verify_signature_header(
                x_webhook_signature,
                raw_body,
                cfg.webhook_secret,
                tolerance_seconds=cfg.replay_window_seconds,
            )
        except SignatureVerificationError as exc:
            raise HTTPException(status_code=401, detail=str(exc)) from exc

        try:
            event = WebhookEvent.model_validate_json(raw_body)
        except Exception as exc:
            raise HTTPException(status_code=422, detail=f"Invalid payload: {exc}") from exc

        with session_factory() as session:
            outcome = ingest_webhook_event(session, event, cfg)
        return JSONResponse(status_code=outcome.http_status, content=asdict(outcome))

    @app.post("/dlq/{dlq_id}/replay")
    def replay_dlq_entry(dlq_id: int) -> JSONResponse:
        with session_factory() as session:
            outcome = replay_dead_letter(session, dlq_id, cfg)
        if outcome is None:
            raise HTTPException(status_code=404, detail=f"DLQ item #{dlq_id} not found")
        return JSONResponse(status_code=outcome.http_status, content=asdict(outcome))

    @app.get("/state")
    def inspect_state() -> dict[str, Any]:
        with session_factory() as session:
            payments = session.scalars(
                select(PaymentState).order_by(desc(PaymentState.updated_at)).limit(50)
            ).all()
            deliveries = session.scalars(
                select(WebhookDelivery).order_by(desc(WebhookDelivery.id)).limit(50)
            ).all()
            dlq = session.scalars(
                select(DeadLetterEvent).order_by(desc(DeadLetterEvent.id)).limit(50)
            ).all()

        return {
            "payments": [
                {
                    "payment_id": p.payment_id,
                    "amount_cents": p.amount_cents,
                    "currency": p.currency,
                    "effective_state": p.effective_state,
                    "seen_events": json.loads(p.seen_events_json),
                    "out_of_order_count": p.out_of_order_count,
                }
                for p in payments
            ],
            "deliveries": [
                {
                    "id": d.id,
                    "event_id": d.event_id,
                    "payment_id": d.payment_id,
                    "event_type": d.event_type,
                    "status": d.status,
                    "attempts": d.attempts,
                    "duplicate_hits": d.duplicate_hits,
                    "next_retry_delay_s": d.next_retry_delay_s,
                    "out_of_order": bool(d.out_of_order),
                    "last_error": d.last_error,
                }
                for d in deliveries
            ],
            "dlq": [
                {
                    "id": item.id,
                    "event_id": item.event_id,
                    "payment_id": item.payment_id,
                    "event_type": item.event_type,
                    "attempts": item.attempts,
                    "reason": item.reason,
                    "replayed": item.replayed_at is not None,
                }
                for item in dlq
            ],
        }

    @app.post("/simulate")
    def run_chaos_scenario(req: ChaosTriggerRequest) -> dict[str, Any]:
        """Execute a signed end-to-end reliability scenario directly against the pipeline."""
        pid = req.payment_id or f"pay_{uuid.uuid4().hex[:8]}"
        results: list[dict[str, Any]] = []

        def send_signed(
            event: WebhookEvent,
            *,
            override_secret: str | None = None,
            override_ts: int | None = None,
        ) -> dict[str, Any]:
            raw = event.model_dump_json().encode("utf-8")
            sig_header = build_signature_header(
                override_secret or cfg.webhook_secret,
                raw,
                timestamp=override_ts,
            )
            try:
                verify_signature_header(
                    sig_header,
                    raw,
                    cfg.webhook_secret,
                    tolerance_seconds=cfg.replay_window_seconds,
                )
            except SignatureVerificationError as exc:
                return {
                    "event_id": event.event_id,
                    "event_type": event.event_type,
                    "status": "rejected_signature",
                    "http_status": 401,
                    "error": str(exc),
                }
            with session_factory() as session:
                outcome = ingest_webhook_event(session, event, cfg)
            return asdict(outcome)

        if req.scenario == "valid_flow":
            for etype in ("payment.created", "payment.authorized", "payment.captured"):
                results.append(
                    send_signed(
                        WebhookEvent(
                            event_id=f"evt_{uuid.uuid4().hex[:8]}",
                            payment_id=pid,
                            event_type=etype,
                            amount_cents=4900,
                        )
                    )
                )
        elif req.scenario == "duplicate_burst":
            shared_evt = WebhookEvent(
                event_id=f"evt_dup_{uuid.uuid4().hex[:6]}",
                payment_id=pid,
                event_type="payment.captured",
                amount_cents=12500,
            )
            for _ in range(3):
                results.append(send_signed(shared_evt))
        elif req.scenario == "out_of_order":
            # `captured` arrives BEFORE `authorized` and `created`.
            for etype in ("payment.captured", "payment.authorized", "payment.created"):
                results.append(
                    send_signed(
                        WebhookEvent(
                            event_id=f"evt_{uuid.uuid4().hex[:8]}",
                            payment_id=pid,
                            event_type=etype,
                            amount_cents=8900,
                        )
                    )
                )
        elif req.scenario == "bad_signature":
            results.append(
                send_signed(
                    WebhookEvent(
                        event_id=f"evt_bad_{uuid.uuid4().hex[:6]}",
                        payment_id=pid,
                        event_type="payment.captured",
                        amount_cents=5000,
                    ),
                    override_secret=secrets.token_hex(16),
                )
            )
        elif req.scenario == "expired_replay":
            results.append(
                send_signed(
                    WebhookEvent(
                        event_id=f"evt_old_{uuid.uuid4().hex[:6]}",
                        payment_id=pid,
                        event_type="payment.captured",
                        amount_cents=5000,
                    ),
                    override_ts=int(time.time()) - (cfg.replay_window_seconds + 120),
                )
            )
        elif req.scenario == "transient_to_dlq":
            failing_evt = WebhookEvent(
                event_id=f"evt_dlq_{uuid.uuid4().hex[:6]}",
                payment_id=pid,
                event_type="payment.captured",
                amount_cents=19900,
                simulate_failure="rate_limit_429",
                retry_after_seconds=2.5,
            )
            for _ in range(cfg.max_retries):
                results.append(send_signed(failing_evt))
        else:
            raise HTTPException(status_code=400, detail=f"Unknown scenario '{req.scenario}'")

        return {"scenario": req.scenario, "payment_id": pid, "steps": results}

    return app


app = create_app()
