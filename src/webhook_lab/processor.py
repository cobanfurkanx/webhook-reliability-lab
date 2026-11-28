"""Idempotent webhook ingestion, exponential backoff retry calculation, and DLQ replay."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from webhook_lab.config import Settings
from webhook_lab.db import DeadLetterEvent, PaymentState, WebhookDelivery, utc_now
from webhook_lab.state_machine import EVENT_TO_STATE, is_out_of_order, resolve_effective_state


class WebhookEvent(BaseModel):
    event_id: str = Field(min_length=1, max_length=128)
    payment_id: str = Field(min_length=1, max_length=128)
    event_type: str = Field(min_length=1, max_length=64)
    amount_cents: int = Field(ge=0)
    currency: str = Field(default="EUR", min_length=3, max_length=12)
    simulate_failure: str | None = Field(
        default=None,
        description="Optional chaos hook: 'http_500' or 'rate_limit_429'",
    )
    retry_after_seconds: float | None = Field(default=None, ge=0.0, le=300.0)


@dataclass(frozen=True)
class ProcessOutcome:
    event_id: str
    payment_id: str
    status: str  # processed | duplicate_ignored | retrying | dlq | replayed
    effective_state: str | None
    out_of_order: bool
    attempts: int
    next_retry_delay_s: float | None = None
    error: str | None = None
    http_status: int = 200


def compute_backoff_delay(
    attempt: int,
    base_seconds: float,
    max_seconds: float,
    retry_after_seconds: float | None = None,
) -> float:
    """Compute bounded exponential backoff while honoring explicit Retry-After hints."""
    exp_delay = min(base_seconds * (2 ** max(0, attempt - 1)), max_seconds)
    if retry_after_seconds is not None:
        return min(max(exp_delay, retry_after_seconds), max_seconds)
    return float(exp_delay)


def _apply_payment_transition(session: Session, event: WebhookEvent) -> tuple[str, bool]:
    payment = session.get(PaymentState, event.payment_id)
    if payment is None:
        seen = [event.event_type]
        effective = resolve_effective_state(seen)
        payment = PaymentState(
            payment_id=event.payment_id,
            amount_cents=event.amount_cents,
            currency=event.currency,
            effective_state=effective,
            seen_events_json=json.dumps(seen),
            out_of_order_count=0,
        )
        session.add(payment)
        return effective, False

    seen_list: list[str] = json.loads(payment.seen_events_json)
    ooo = is_out_of_order(payment.effective_state, event.event_type)
    if event.event_type not in seen_list:
        seen_list.append(event.event_type)
    effective = resolve_effective_state(seen_list)
    payment.effective_state = effective
    payment.seen_events_json = json.dumps(seen_list)
    if ooo:
        payment.out_of_order_count += 1
    payment.updated_at = utc_now()
    return effective, ooo


def ingest_webhook_event(
    session: Session,
    event: WebhookEvent,
    settings: Settings,
    *,
    bypass_chaos: bool = False,
) -> ProcessOutcome:
    """Process a verified webhook event with strict idempotency, retry backoff, and DLQ routing."""
    if event.event_type not in EVENT_TO_STATE:
        return ProcessOutcome(
            event_id=event.event_id,
            payment_id=event.payment_id,
            status="rejected",
            effective_state=None,
            out_of_order=False,
            attempts=0,
            error=f"Unsupported event_type '{event.event_type}'",
            http_status=400,
        )

    existing = session.scalar(
        select(WebhookDelivery).where(WebhookDelivery.event_id == event.event_id)
    )

    # Idempotency gate: already settled deliveries are acknowledged without re-mutating state.
    if existing is not None and existing.status in ("processed", "replayed"):
        existing.duplicate_hits += 1
        existing.updated_at = utc_now()
        session.commit()
        payment = session.get(PaymentState, event.payment_id)
        return ProcessOutcome(
            event_id=event.event_id,
            payment_id=event.payment_id,
            status="duplicate_ignored",
            effective_state=payment.effective_state if payment else None,
            out_of_order=bool(existing.out_of_order),
            attempts=existing.attempts,
            http_status=200,
        )

    payload_str = event.model_dump_json()

    if existing is None:
        delivery = WebhookDelivery(
            event_id=event.event_id,
            payment_id=event.payment_id,
            event_type=event.event_type,
            payload_json=payload_str,
            status="retrying",
            attempts=1,
        )
        session.add(delivery)
        try:
            session.flush()
        except IntegrityError:
            session.rollback()
            existing = session.scalar(
                select(WebhookDelivery).where(WebhookDelivery.event_id == event.event_id)
            )
            if existing is not None and existing.status in ("processed", "replayed"):
                existing.duplicate_hits += 1
                session.commit()
                payment = session.get(PaymentState, event.payment_id)
                return ProcessOutcome(
                    event_id=event.event_id,
                    payment_id=event.payment_id,
                    status="duplicate_ignored",
                    effective_state=payment.effective_state if payment else None,
                    out_of_order=bool(existing.out_of_order),
                    attempts=existing.attempts,
                    http_status=200,
                )
            raise
    else:
        delivery = existing
        delivery.attempts += 1
        delivery.updated_at = utc_now()

    # Optional chaos simulation to exercise transient 429/500 retries and DLQ exhaustion.
    if not bypass_chaos and event.simulate_failure in ("http_500", "rate_limit_429"):
        err_msg = (
            "Downstream HTTP 429 Too Many Requests"
            if event.simulate_failure == "rate_limit_429"
            else "Downstream HTTP 500 Internal Server Error"
        )
        delivery.last_error = err_msg
        if delivery.attempts >= settings.max_retries:
            delivery.status = "dlq"
            delivery.next_retry_delay_s = None
            dlq_existing = session.scalar(
                select(DeadLetterEvent).where(DeadLetterEvent.event_id == event.event_id)
            )
            if dlq_existing is None:
                session.add(
                    DeadLetterEvent(
                        event_id=event.event_id,
                        payment_id=event.payment_id,
                        event_type=event.event_type,
                        payload_json=payload_str,
                        attempts=delivery.attempts,
                        reason=err_msg,
                    )
                )
            else:
                dlq_existing.attempts = delivery.attempts
                dlq_existing.reason = err_msg
            session.commit()
            return ProcessOutcome(
                event_id=event.event_id,
                payment_id=event.payment_id,
                status="dlq",
                effective_state=None,
                out_of_order=False,
                attempts=delivery.attempts,
                error=err_msg,
                http_status=202,
            )

        delay = compute_backoff_delay(
            delivery.attempts,
            settings.base_backoff_seconds,
            settings.max_backoff_seconds,
            retry_after_seconds=event.retry_after_seconds,
        )
        delivery.status = "retrying"
        delivery.next_retry_delay_s = delay
        session.commit()
        return ProcessOutcome(
            event_id=event.event_id,
            payment_id=event.payment_id,
            status="retrying",
            effective_state=None,
            out_of_order=False,
            attempts=delivery.attempts,
            next_retry_delay_s=delay,
            error=err_msg,
            http_status=429 if event.simulate_failure == "rate_limit_429" else 503,
        )

    effective_state, ooo = _apply_payment_transition(session, event)
    delivery.status = "replayed" if bypass_chaos else "processed"
    delivery.out_of_order = 1 if ooo else 0
    delivery.next_retry_delay_s = None
    delivery.last_error = None
    session.commit()

    return ProcessOutcome(
        event_id=event.event_id,
        payment_id=event.payment_id,
        status=delivery.status,
        effective_state=effective_state,
        out_of_order=ooo,
        attempts=delivery.attempts,
        http_status=200,
    )


def replay_dead_letter(
    session: Session,
    dlq_id: int,
    settings: Settings,
) -> ProcessOutcome | None:
    """Replay a Dead-Letter Queue item cleanly once downstream recovers."""
    dlq_item = session.get(DeadLetterEvent, dlq_id)
    if dlq_item is None:
        return None
    raw_data: dict[str, Any] = json.loads(dlq_item.payload_json)
    raw_data["simulate_failure"] = None
    event = WebhookEvent.model_validate(raw_data)
    outcome = ingest_webhook_event(session, event, settings, bypass_chaos=True)
    if outcome.status in ("replayed", "duplicate_ignored"):
        dlq_item.replayed_at = utc_now()
        session.commit()
    return outcome
