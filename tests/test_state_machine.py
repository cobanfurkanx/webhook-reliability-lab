"""Unit tests for monotonic out-of-order payment state reconciliation."""

from __future__ import annotations

from webhook_lab.state_machine import is_out_of_order, resolve_effective_state


def test_normal_lifecycle_progression() -> None:
    assert resolve_effective_state(["payment.created"]) == "created"
    assert resolve_effective_state(["payment.created", "payment.authorized"]) == "authorized"
    assert (
        resolve_effective_state(["payment.created", "payment.authorized", "payment.captured"])
        == "captured"
    )
    assert (
        resolve_effective_state(
            ["payment.created", "payment.authorized", "payment.captured", "payment.refunded"]
        )
        == "refunded"
    )


def test_out_of_order_captured_before_authorized_never_regresses() -> None:
    assert resolve_effective_state(["payment.captured"]) == "captured"
    assert is_out_of_order("captured", "payment.authorized") is True
    assert is_out_of_order("captured", "payment.created") is True
    assert resolve_effective_state(["payment.captured", "payment.authorized"]) == "captured"
    assert (
        resolve_effective_state(["payment.captured", "payment.authorized", "payment.created"])
        == "captured"
    )


def test_refund_strictly_dominates_all_earlier_states() -> None:
    assert is_out_of_order("refunded", "payment.captured") is True
    assert resolve_effective_state(["payment.refunded", "payment.captured"]) == "refunded"
