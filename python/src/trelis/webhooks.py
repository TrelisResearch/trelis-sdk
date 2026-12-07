"""Webhook HMAC-SHA256 signature verification helper for Trelis outbound job webhooks."""

from __future__ import annotations

import hashlib
import hmac
import time


class WebhookVerificationError(ValueError):
    """Raised when an X-Trelis-Signature header fails format, timestamp, or HMAC validation."""


def verify_webhook_signature(
    payload: bytes | str,
    signature_header: str,
    secret: str,
    *,
    tolerance_s: int = 300,
    now_ts: int | None = None,
) -> bool:
    """Verify the `X-Trelis-Signature: t=<unix_ts>,v1=<hex>` header sent by Trelis batch webhooks."""
    if not signature_header or not secret:
        raise WebhookVerificationError("Missing webhook signature header or secret.")

    parts: dict[str, str] = {}
    for item in signature_header.split(","):
        if "=" not in item:
            continue
        k, _, v = item.strip().partition("=")
        parts[k.strip()] = v.strip()

    ts_raw = parts.get("t", "")
    v1_hex = parts.get("v1", "").lower()
    if not ts_raw.isdigit() or len(v1_hex) != 64:
        raise WebhookVerificationError("Malformed X-Trelis-Signature header.")

    ts = int(ts_raw)
    current = int(time.time()) if now_ts is None else int(now_ts)
    if tolerance_s > 0 and abs(current - ts) > tolerance_s:
        raise WebhookVerificationError("Webhook timestamp outside replay tolerance.")

    body = payload.encode("utf-8") if isinstance(payload, str) else payload
    signed = f"{ts}.".encode("utf-8") + body
    expected = hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest().lower()
    if not hmac.compare_digest(expected, v1_hex):
        raise WebhookVerificationError("Webhook signature mismatch.")
    return True
