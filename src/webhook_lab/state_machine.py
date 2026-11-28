"""Monotonic out-of-order payment state reconciliation."""

from __future__ import annotations

from collections.abc import Iterable

# Payment lifecycle ranks: higher rank strictly dominates earlier lifecycle phases so
# delayed out-of-order events (e.g., `authorized` arriving after `captured`) never regress state.
EVENT_TO_STATE: dict[str, str] = {
    "payment.created": "created",
    "payment.authorized": "authorized",
    "payment.captured": "captured",
    "payment.failed": "failed",
    "payment.refunded": "refunded",
}

STATE_PRIORITY: dict[str, int] = {
    "created": 10,
    "authorized": 20,
    "failed": 25,
    "captured": 30,
    "refunded": 40,
}


def resolve_effective_state(seen_events: Iterable[str]) -> str:
    """Derive the canonical payment state from the unordered set of valid observed events."""
    states = [EVENT_TO_STATE[e] for e in seen_events if e in EVENT_TO_STATE]
    if not states:
        return "unknown"
    # Monotonic convergence: refunded > captured > failed > authorized > created.
    return max(states, key=lambda s: STATE_PRIORITY[s])


def is_out_of_order(previous_state: str | None, incoming_event: str) -> bool:
    """Return True when an incoming event has lower lifecycle rank than the current state."""
    if not previous_state or previous_state not in STATE_PRIORITY:
        return False
    incoming_state = EVENT_TO_STATE.get(incoming_event)
    if not incoming_state:
        return False
    return STATE_PRIORITY[incoming_state] < STATE_PRIORITY[previous_state]
