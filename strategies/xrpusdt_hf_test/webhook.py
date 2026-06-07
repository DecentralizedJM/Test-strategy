"""RexAlgo webhook client with HMAC signing."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
import urllib.error
import urllib.request
from typing import Any

WEBHOOK_URL = "https://rexalgo-production.up.railway.app/api/webhooks/strategy"


def sign_payload(secret: str, body: dict[str, Any]) -> tuple[str, str]:
    raw = json.dumps(body, separators=(",", ":"))
    ts = str(int(time.time()))
    sig = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.{raw}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return raw, f"t={ts},v1={sig}"


def post_signal(secret: str, body: dict[str, Any], timeout: int = 30) -> tuple[int, str]:
    raw, signature = sign_payload(secret, body)
    req = urllib.request.Request(
        WEBHOOK_URL,
        data=raw.encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "X-RexAlgo-Signature": signature,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as res:
            return res.status, res.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()
