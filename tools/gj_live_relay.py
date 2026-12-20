# -*- coding: utf-8 -*-
"""External Windows Relay for ProBigA <-> Guojin Big-QMT (Local File IPC).

Runs outside XtItClient.exe so Big-QMT makes ZERO external network calls
and never triggers Guojin QMT's onIllegalIPFind security check.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.request

IPC_DIR = r"D:\国金证券QMT交易端\userdata\probiga_live_broker"
STATE_OUT_PATH = os.path.join(IPC_DIR, "state_out.json")
ORDERS_IN_PATH = os.path.join(IPC_DIR, "orders_in.json")
PROBIGA_API_BASE = os.environ.get("PROBIGA_API_BASE", "http://47.113.123.190").rstrip("/")
POLL_INTERVAL_SEC = 5
STALE_STATE_SEC = 90

_SENT_ACKS: set[str] = set()


def _post_json(url: str, payload: dict, timeout: int = 10) -> dict:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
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
    if (time.time() - ts) > STALE_STATE_SEC:
        return False

    # 1. Forward any new order acks first so server doesn't re-queue them
    for ack in (state.get("order_acks") or []):
        uid = str(ack.get("order_uid") or "")
        st = str(ack.get("status") or "")
        ack_key = f"{uid}:{st}"
        if uid and ack_key not in _SENT_ACKS:
            try:
                _post_json(
                    PROBIGA_API_BASE + "/api/live-broker/bridge/order-ack",
                    {
                        "order_uid": uid,
                        "status": st,
                        "broker_order_id": str(ack.get("broker_order_id") or ""),
                        "broker_msg": str(ack.get("broker_msg") or ""),
                    },
                )
                _SENT_ACKS.add(ack_key)
            except Exception:
                pass

    # 2. Sync real account & positions to ProBigA and receive queued orders
    res = _post_json(
        PROBIGA_API_BASE + "/api/live-broker/bridge/sync",
        {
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

    _atomic_write_json(
        ORDERS_IN_PATH,
        {
            "ts": time.time(),
            "live_switch_enabled": bool(res.get("live_switch_enabled")),
            "execution_mode": str(res.get("execution_mode") or "SEMI_AUTO"),
            "queued_orders": list(res.get("queued_orders") or []),
        },
    )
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
