"""Unit tests for HMAC-SHA256 webhook signature and replay-window verification."""

from __future__ import annotations

import pytest

from webhook_lab.security import (
    SignatureVerificationError,
    build_signature_header,
    verify_signature_header,
)


def test_valid_signature_verifies_cleanly() -> None:
    secret = "whsec_unit_test"
    body = b'{"event_id":"evt_1","payment_id":"pay_1"}'
    header = build_signature_header(secret, body, timestamp=1_700_000_000)

    ts = verify_signature_header(
        header, body, secret, tolerance_seconds=300, now=1_700_000_050
    )
    assert ts == 1_700_000_000


def test_tampered_payload_is_rejected() -> None:
    secret = "whsec_unit_test"
    original = b'{"amount_cents":1000}'
    tampered = b'{"amount_cents":999999}'
    header = build_signature_header(secret, original, timestamp=1_700_000_000)

    with pytest.raises(SignatureVerificationError, match="mismatch"):
        verify_signature_header(header, tampered, secret, now=1_700_000_010)


def test_wrong_secret_is_rejected() -> None:
    body = b'{"event_id":"evt_2"}'
    header = build_signature_header("attacker-secret", body, timestamp=1_700_000_000)

    with pytest.raises(SignatureVerificationError, match="mismatch"):
        verify_signature_header(header, body, "real-secret", now=1_700_000_010)


def test_expired_replay_timestamp_is_rejected() -> None:
    secret = "whsec_unit_test"
    body = b'{"event_id":"evt_old"}'
    header = build_signature_header(secret, body, timestamp=1_700_000_000)

    with pytest.raises(SignatureVerificationError, match="replay tolerance"):
        verify_signature_header(
            header, body, secret, tolerance_seconds=300, now=1_700_000_500
        )


def test_missing_or_malformed_header_is_rejected() -> None:
    body = b"{}"
    with pytest.raises(SignatureVerificationError, match="Missing"):
        verify_signature_header(None, body, "sec")

    with pytest.raises(SignatureVerificationError, match="Malformed"):
        verify_signature_header("invalid-format", body, "sec")
