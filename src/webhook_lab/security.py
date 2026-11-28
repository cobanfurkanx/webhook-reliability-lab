"""HMAC-SHA256 webhook signature generation and constant-time verification."""

from __future__ import annotations

import hashlib
import hmac
import time


class SignatureVerificationError(ValueError):
    """Raised when a webhook signature header is missing, expired, or invalid."""


def compute_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    """Compute hex-encoded HMAC-SHA256 over `<timestamp>.<raw_body>`."""
    signed_payload = f"{timestamp}.".encode() + raw_body
    return hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()


def build_signature_header(secret: str, raw_body: bytes, timestamp: int | None = None) -> str:
    """Build a Stripe/Adyen-style signature header: `t=<unix_ts>,v1=<hex_sig>`."""
    ts = int(time.time()) if timestamp is None else int(timestamp)
    sig = compute_signature(secret, ts, raw_body)
    return f"t={ts},v1={sig}"


def verify_signature_header(
    header_value: str | None,
    raw_body: bytes,
    secret: str,
    tolerance_seconds: int = 300,
    now: int | None = None,
) -> int:
    """Verify HMAC-SHA256 signature and replay window. Returns verified unix timestamp."""
    if not header_value:
        raise SignatureVerificationError("Missing X-Webhook-Signature header")

    parts: dict[str, str] = {}
    for segment in header_value.split(","):
        if "=" not in segment:
            continue
        key, val = segment.strip().split("=", 1)
        parts[key.strip()] = val.strip()

    raw_ts = parts.get("t")
    provided_sig = parts.get("v1")
    if not raw_ts or not provided_sig:
        raise SignatureVerificationError("Malformed signature header; expected t=<ts>,v1=<hex>")

    try:
        timestamp = int(raw_ts)
    except ValueError as exc:
        raise SignatureVerificationError("Invalid timestamp in signature header") from exc

    current_time = int(time.time()) if now is None else int(now)
    if abs(current_time - timestamp) > tolerance_seconds:
        raise SignatureVerificationError(
            f"Timestamp outside replay tolerance window ({tolerance_seconds}s)"
        )

    expected_sig = compute_signature(secret, timestamp, raw_body)
    if not hmac.compare_digest(expected_sig, provided_sig):
        raise SignatureVerificationError("HMAC signature mismatch")

    return timestamp
