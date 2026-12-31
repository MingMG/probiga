# -*- coding: utf-8 -*-
"""External Windows Relay for ProBigA <-> Guojin Big-QMT (Local File IPC).

Runs outside XtItClient.exe so Big-QMT makes ZERO external network calls
and never triggers Guojin QMT's onIllegalIPFind security check.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
from pathlib import Path
import sys
import time
from urllib.parse import urlparse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]


def _load_env_defaults() -> None:
    env_path = ROOT / ".env"
    if not env_path.is_file():
        return
    try:
        content = env_path.read_text(encoding="utf-8-sig")
    except OSError:
        return
    for raw in content.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, val)


_load_env_defaults()

IPC_DIR = r"D:\国金证券QMT交易端\userdata\probiga_live_broker"
STATE_OUT_PATH = os.path.join(IPC_DIR, "state_out.json")
ORDERS_IN_PATH = os.path.join(IPC_DIR, "orders_in.json")
# Default strictly to local loopback to never leak tokens or unsigned orders over plaintext public HTTP
PROBIGA_API_BASE = os.environ.get("PROBIGA_API_BASE", "http://127.0.0.1:18000").rstrip("/")
POLL_INTERVAL_SEC = 5
STALE_STATE_SEC = 90

_SENT_ACKS: set[str] = set()


def _assert_safe_api_base(url: str) -> None:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme == "https" or host in {"127.0.0.1", "localhost", "::1"}:
        return
    if os.environ.get("PROBIGA_ALLOW_INSECURE_RELAY", "").strip() == "1":
        return
    raise RuntimeError(
        f"Refusing plaintext HTTP relay to non-loopback host '{host}'. "
        "Use http://127.0.0.1:18000 or https://..."
    )


def _bridge_signing_secret() -> str:
    return (
        os.environ.get("PROBIGA_LIVE_BROKER_TOKEN", "").strip()
        or os.environ.get("PROBIGA_ADMIN_TOKEN", "").strip()
    )


def _verify_bridge_response(res: dict) -> bool:
    secret = _bridge_signing_secret()
    if not secret:
        return False
    supplied = str(res.get("bridge_signature") or "").strip()
    if not supplied:
        return False
    canonical = json.dumps(
        {k: v for k, v in res.items() if k != "bridge_signature"},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    expected = hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return hmac.compare_digest(supplied, expected)


def _auth_headers() -> dict[str, str]:
    headers = {"Content-Type": "application/json"}
    live_token = os.environ.get("PROBIGA_LIVE_BROKER_TOKEN", "").strip()
    if live_token:
        headers["X-ProBigA-Live-Broker-Token"] = live_token
        return headers
    admin_token = os.environ.get("PROBIGA_ADMIN_TOKEN", "").strip()
    if admin_token:
        headers["X-ProBigA-Admin-Token"] = admin_token
    return headers


def _post_json(url: str, payload: dict, timeout: int = 10) -> dict:
    _assert_safe_api_base(url)
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers=_auth_headers(),
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _atomic_write_json(path: str, obj: dict) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, path)


def sync_once() -> bool:
    if not os.path.exists(STATE_OUT_PATH):
        return False
    try:
        with open(STATE_OUT_PATH, "r", encoding="utf-8") as f:
            state = json.load(f) or {}
    except Exception:
        return False

    ts = float(state.get("ts") or 0)
    if not 0 <= time.time() - ts <= STALE_STATE_SEC:
        return False

    identity = {k: str(state.get(k) or "") for k in ("account_ref", "bridge_instance")}
    # Acknowledgements are retried, never the actual order.
    for ack in (state.get("order_acks") or []):
        uid = str(ack.get("order_uid") or "")
        st = str(ack.get("status") or "")
        ack_key = f"{uid}:{st}"
        if uid and ack_key not in _SENT_ACKS:
            try:
                receipt = _post_json(
                    PROBIGA_API_BASE + "/api/live-broker/bridge/order-ack",
                    {
                        "account_ref": identity["account_ref"], "bridge_instance": ack.get("bridge_instance", ""),
                        "order_uid": uid,
                        "status": st,
                        "broker_order_id": str(ack.get("broker_order_id") or ""),
                        "broker_msg": str(ack.get("broker_msg") or ""),
                    },
                )
                if receipt.get("updated"):
                    _SENT_ACKS.add(ack_key)
            except Exception:
                pass

    # 2. Sync real account & positions to ProBigA and receive queued orders
    res = _post_json(
        PROBIGA_API_BASE + "/api/live-broker/bridge/sync",
        {
            **identity, "source_at": ts,
            "account_mask": str(state.get("account_mask") or ""),
            "total_asset": float(state.get("total_asset") or 0.0),
            "cash": float(state.get("cash") or 0.0),
            "market_value": float(state.get("market_value") or 0.0),
            "frozen_cash": float(state.get("frozen_cash") or 0.0),
            "positions": list(state.get("positions") or []),
            "bridge_mode": str(state.get("bridge_mode") or "READONLY_SYNC"),
            "bridge_note": str(state.get("bridge_note") or ""),
        },
    )

    if not _verify_bridge_response(res):
        raise RuntimeError("Invalid or missing bridge_signature on /api/live-broker/bridge/sync response; refusing orders")

    if any(res.get(key) != value for key, value in identity.items()):
        raise RuntimeError("Guojin relay account or instance mismatch")
    orders = res.pop("queued_orders")
    # The relay polls more often than QMT. Keep a single unread handoff
    # until acknowledgement without rewriting its timestamps or replaying it.
    if not orders and res.get("active_uid") and os.path.isfile(ORDERS_IN_PATH):
        with open(ORDERS_IN_PATH, encoding="utf-8") as stream:
            previous = json.load(stream)
        if (previous.get("active_uid") == res["active_uid"]
                and previous.get("risk_limits") == res["risk_limits"]
                and previous.get("peak_asset") == res["peak_asset"]):
            return True
    _atomic_write_json(ORDERS_IN_PATH, {**res, "ts": time.time(), "source_at": ts, "bound_orders": orders})
    return True


def main() -> None:
    os.makedirs(IPC_DIR, exist_ok=True)
    once = "--once" in sys.argv
    while True:
        try:
            sync_once()
        except Exception as exc:
            print(f"[gj_live_relay] sync error: {exc}", flush=True)
        if once:
            break
        time.sleep(POLL_INTERVAL_SEC)


if __name__ == "__main__":
    main()
