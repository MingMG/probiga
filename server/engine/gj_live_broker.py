# -*- coding: utf-8 -*-
"""Guojin Securities (国金证券) QMT Semi-Auto Live Broker Control Plane & Hard Risk Gate.

Zero-DDL persistence via `st_strategy_center_config` (enabled=0, private `_gj_qmt_*` keys)
so least-privilege `probiga_runtime` works identically on Linux API and Windows MiniQMT bridge.

Triple fail-closed safety architecture:
1. Web UI Master Switch (`live_switch_enabled`, default False = OFF).
2. Local Windows Bridge Arming Lock (`GJ_LIVE_TRADING_ARMED=1`, default 0 = READONLY_SYNC).
3. Hard Risk-Control Gateway (lot size, single-order cap, daily buy cap, drawdown circuit breaker,
   30s duplicate-order debounce), enforced both on API submission and again inside the Windows bridge.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy import text

_LOG = logging.getLogger(__name__)
SHANGHAI = ZoneInfo("Asia/Shanghai")

BROKER_ID = "gj_qmt"
KEY_CONFIG = "_gj_qmt_config"
KEY_SNAPSHOT = "_gj_qmt_snapshot"
KEY_ORDERS = "_gj_qmt_orders"
KEY_TRIGGERS = "_gj_qmt_triggers"
HEARTBEAT_STALE_SECONDS = 45
_LAST_SEMI_SCAN_TS = 0.0
# Safety redline: NEVER route unified strategy_four_lanes signals into auto/semi-auto buy execution
# until the user explicitly reviews OOS & paper results and grants live-order authorization.
UNIFIED_SIGNAL_AUTO_ORDER_FROZEN = True


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None)


def is_live_broker_enabled() -> bool:
    """Explicit server-side env kill switch; defaults to False so live order queueing stays fail-closed."""
    return str(os.environ.get("PROBIGA_LIVE_BROKER_ENABLED", "0")).strip().lower() in {"1", "true", "yes", "on"}


def sign_bridge_payload(payload: dict[str, Any], secret: str) -> str:
    if not secret:
        return ""
    canonical = json.dumps(
        {k: v for k, v in payload.items() if k != "bridge_signature"},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=_json_default,
    ).encode("utf-8")
    return hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()


def _kv_get(conn, key: str, default: Any, *, for_update: bool = False) -> Any:
    suffix = " FOR UPDATE" if (for_update and getattr(conn.dialect, "name", "") != "sqlite") else ""
    row = conn.execute(
        text(f"SELECT config_json FROM st_strategy_center_config WHERE strategy_key = :k{suffix}"),
        {"k": key},
    ).scalar()
    if not row:
        return default
    try:
        return json.loads(row)
    except Exception:
        return default


def _json_default(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return float(obj)
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    return str(obj)


def _kv_set(conn, key: str, value: Any, updated_by: str = "gj_live_broker") -> None:
    payload = json.dumps(value, ensure_ascii=False, default=_json_default)
    now_dt = _now_shanghai().replace(microsecond=0)
    exists = conn.execute(
        text("SELECT 1 FROM st_strategy_center_config WHERE strategy_key = :k LIMIT 1"),
        {"k": key},
    ).scalar()
    if exists:
        conn.execute(
            text(
                "UPDATE st_strategy_center_config "
                "SET enabled = 0, config_json = :j, version = version + 1, "
                "updated_by = :ub, updated_at = :ts WHERE strategy_key = :k"
            ),
            {"k": key, "j": payload, "ub": updated_by[:80], "ts": now_dt},
        )
    else:
        conn.execute(
            text(
                "INSERT INTO st_strategy_center_config "
                "(strategy_key, enabled, base_weight, config_json, version, updated_by, updated_at) "
                "VALUES (:k, 0, 0, :j, 1, :ub, :ts)"
            ),
            {"k": key, "j": payload, "ub": updated_by[:80], "ts": now_dt},
        )


def _default_config() -> dict[str, Any]:
    return {
        "broker_id": BROKER_ID,
        "broker_name": "国金证券 QMT",
        "account_mask": "",
        "live_switch_enabled": False,
        "execution_mode": "SEMI_AUTO",  # SEMI_AUTO | FULL_AUTO
        "max_single_order_yuan": 20000.0,
        "max_daily_buy_yuan": 50000.0,
        "max_daily_loss_pct": 2.0,
        "bridge_status": "OFFLINE",
        "bridge_mode": "READONLY_SYNC",
        "bridge_heartbeat_at": None,
        "bridge_note": "",
    }


def evaluate_order_risk_gate(
    *,
    live_switch_enabled: bool,
    stock_code: str,
    side: str,
    quantity: int,
    limit_price: float,
    max_single_order_yuan: float,
    max_daily_buy_yuan: float,
    today_buy_yuan: float,
    max_daily_loss_pct: float,
    current_drawdown_pct: float,
    has_recent_duplicate: bool,
) -> tuple[bool, list[str]]:
    """Pure, deterministic hard risk-control gate for live orders."""
    reasons: list[str] = []
    if not live_switch_enabled:
        reasons.append("国金实盘总开关未开启（当前为模拟/只读模式）")
    code = str(stock_code or "").strip()
    if not (len(code) == 6 and code.isdigit()):
        reasons.append("股票代码必须为 6 位数字")
    sd = str(side or "").upper()
    if sd not in ("BUY", "SELL"):
        reasons.append("委托方向仅支持 BUY / SELL")
    if quantity <= 0:
        reasons.append("委托数量必须大于 0")
    elif sd == "BUY" and (quantity % 100 != 0):
        reasons.append("A股买入数量必须为 100 股整数倍")
    if limit_price <= 0:
        reasons.append("委托价格必须大于 0")
    est_amount = round(float(quantity) * float(limit_price), 2)
    if sd == "BUY":
        if est_amount > max_single_order_yuan:
            reasons.append(f"单笔金额 ¥{est_amount:,.0f} 超出单笔上限 ¥{max_single_order_yuan:,.0f}")
        if (today_buy_yuan + est_amount) > max_daily_buy_yuan:
            reasons.append(
                f"当日累计买入 ¥{today_buy_yuan + est_amount:,.0f} 超出单日上限 ¥{max_daily_buy_yuan:,.0f}"
            )
        if current_drawdown_pct >= max_daily_loss_pct:
            reasons.append(
                f"实盘回撤 {current_drawdown_pct:.2f}% 已触及熔断线 {max_daily_loss_pct:.2f}%，禁止新开买仓（仅允许卖出）"
            )
    elif est_amount > max(max_single_order_yuan * 5.0, 200000.0):
        reasons.append(f"卖出委托金额 ¥{est_amount:,.0f} 超过安全校验上限")
    if has_recent_duplicate:
        reasons.append("30秒内存在相同标的与方向委托，已触发防重复下单拦截")
    return (len(reasons) == 0), reasons


def get_live_broker_status(engine) -> dict[str, Any]:
    """Return Guojin QMT switch state, bridge heartbeat, synced real account/positions, and today's order queue."""
    with engine.connect() as conn:
        cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}) or {})}
        snap = _kv_get(conn, KEY_SNAPSHOT, None) or {}
        all_orders = _kv_get(conn, KEY_ORDERS, []) or []
        all_triggers = _kv_get(conn, KEY_TRIGGERS, []) or []

    now_sh = _now_shanghai()
    today_str = now_sh.strftime("%Y-%m-%d")
    orders = [o for o in all_orders if str(o.get("created_at") or "").startswith(today_str)]
    pending_triggers = [
        t for t in all_triggers
        if str(t.get("trade_date") or "") == today_str and str(t.get("status") or "") == "PENDING_CONFIRM"
    ]

    hb = cfg.get("bridge_heartbeat_at")
    bridge_online = False
    if isinstance(hb, str) and hb:
        try:
            bridge_online = (now_sh - datetime.fromisoformat(hb[:19])).total_seconds() <= HEARTBEAT_STALE_SECONDS
        except Exception:
            bridge_online = False

    positions = snap.get("positions") if isinstance(snap.get("positions"), list) else []
    today_buy_yuan = sum(
        float(o.get("est_amount") or 0)
        for o in orders
        if str(o.get("side") or "").upper() == "BUY" and str(o.get("status") or "") in ("QUEUED", "SUBMITTED", "FILLED")
    )

    return {
        "status": "ok",
        "broker_id": BROKER_ID,
        "broker_name": str(cfg.get("broker_name") or "国金证券 QMT"),
        "account_mask": str(cfg.get("account_mask") or snap.get("account_mask") or ""),
        "live_switch_enabled": bool(cfg.get("live_switch_enabled")),
        "execution_mode": "SEMI_AUTO",
        "bridge_online": bridge_online,
        "bridge_status": str(cfg.get("bridge_status") or "OFFLINE") if bridge_online else "OFFLINE",
        "bridge_mode": str(cfg.get("bridge_mode") or "READONLY_SYNC"),
        "bridge_heartbeat_at": str(hb)[:19] if hb else None,
        "bridge_note": str(cfg.get("bridge_note") or ""),
        "risk_limits": {
            "max_single_order_yuan": float(cfg.get("max_single_order_yuan") or 20000.0),
            "max_daily_buy_yuan": float(cfg.get("max_daily_buy_yuan") or 50000.0),
            "max_daily_loss_pct": float(cfg.get("max_daily_loss_pct") or 2.0),
            "today_buy_yuan": round(today_buy_yuan, 2),
        },
        "account": {
            "synced": bool(snap.get("synced_at")),
            "synced_at": str(snap.get("synced_at"))[:19] if snap.get("synced_at") else None,
            "total_asset": float(snap.get("total_asset") or 0.0),
            "cash": float(snap.get("cash") or 0.0),
            "market_value": float(snap.get("market_value") or 0.0),
            "frozen_cash": float(snap.get("frozen_cash") or 0.0),
            "peak_asset": float(snap.get("peak_asset") or 0.0),
            "drawdown_pct": float(snap.get("drawdown_pct") or 0.0),
            "position_count": len(positions),
            "positions": positions,
        },
        "orders_today": orders[:30],
        "pending_triggers": pending_triggers[:20],
    }


def update_live_broker_switch(
    engine,
    *,
    enabled: bool,
    execution_mode: str | None = None,
    max_single_order_yuan: float | None = None,
    max_daily_buy_yuan: float | None = None,
    max_daily_loss_pct: float | None = None,
) -> dict[str, Any]:
    if enabled and not is_live_broker_enabled():
        return {
            "status": "blocked",
            "live_switch_enabled": False,
            "message": "服务器未开启 PROBIGA_LIVE_BROKER_ENABLED=1，实盘总开关保持安全锁定",
        }
    with engine.begin() as conn:
        cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}, for_update=True) or {})}
        cfg["live_switch_enabled"] = bool(enabled)
        # FULL_AUTO is permanently disabled; real orders always require explicit per-order confirmation
        cfg["execution_mode"] = "SEMI_AUTO"
        if max_single_order_yuan is not None and 1000 <= max_single_order_yuan <= 200000:
            cfg["max_single_order_yuan"] = round(float(max_single_order_yuan), 2)
        if max_daily_buy_yuan is not None and 1000 <= max_daily_buy_yuan <= 500000:
            cfg["max_daily_buy_yuan"] = round(float(max_daily_buy_yuan), 2)
        if max_daily_loss_pct is not None and 0.5 <= max_daily_loss_pct <= 10.0:
            cfg["max_daily_loss_pct"] = round(float(max_daily_loss_pct), 2)
        _kv_set(conn, KEY_CONFIG, cfg, updated_by="web_switch")
    return get_live_broker_status(engine)


def submit_semi_auto_order(
    engine,
    *,
    stock_code: str,
    stock_name: str,
    side: str,
    quantity: int,
    limit_price: float,
    price_type: str = "LIMIT",
    source_track: str = "COCKPIT",
) -> dict[str, Any]:
    """Validate against all risk locks and enqueue a semi-auto order ticket for Windows QMT bridge."""
    if not is_live_broker_enabled():
        return {
            "status": "blocked",
            "accepted": False,
            "reasons": ["服务器未开启 PROBIGA_LIVE_BROKER_ENABLED=1，禁止实盘下单入队"],
            "message": "服务器未开启 PROBIGA_LIVE_BROKER_ENABLED=1，禁止实盘下单入队",
        }
    if str(price_type or "LIMIT").upper() != "LIMIT":
        return {
            "status": "blocked",
            "accepted": False,
            "reasons": ["安全风控仅允许 LIMIT 限价单，禁止 LATEST 市价单绕过金额上限"],
            "message": "安全风控仅允许 LIMIT 限价单，禁止 LATEST 市价单绕过金额上限",
        }
    code = str(stock_code or "").strip()[:6]
    sd = str(side or "").strip().upper()
    est_amount = round(float(quantity) * float(limit_price), 2)
    order_uid = uuid.uuid4().hex[:24]
    now = _now_shanghai()
    now_str = now.strftime("%Y-%m-%d %H:%M:%S")
    today_str = now.strftime("%Y-%m-%d")
    dup_cutoff = now - timedelta(seconds=30)

    with engine.begin() as conn:
        cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}, for_update=True) or {})}
        snap = _kv_get(conn, KEY_SNAPSHOT, {}) or {}
        all_orders = list(_kv_get(conn, KEY_ORDERS, [], for_update=True) or [])

        today_buy = sum(
            float(o.get("est_amount") or 0)
            for o in all_orders
            if str(o.get("created_at") or "").startswith(today_str)
            and str(o.get("side") or "").upper() == "BUY"
            and str(o.get("status") or "") in ("QUEUED", "SUBMITTED", "FILLED")
        )
        has_dup = False
        for o in all_orders:
            if (
                str(o.get("stock_code")) == code
                and str(o.get("side") or "").upper() == sd
                and str(o.get("status") or "") in ("QUEUED", "SUBMITTED", "FILLED")
            ):
                try:
                    if datetime.fromisoformat(str(o.get("created_at") or "")[:19]) >= dup_cutoff:
                        has_dup = True
                        break
                except Exception:
                    pass

        ok, reasons = evaluate_order_risk_gate(
            live_switch_enabled=bool(cfg.get("live_switch_enabled")),
            stock_code=code,
            side=sd,
            quantity=int(quantity),
            limit_price=float(limit_price),
            max_single_order_yuan=float(cfg.get("max_single_order_yuan") or 20000.0),
            max_daily_buy_yuan=float(cfg.get("max_daily_buy_yuan") or 50000.0),
            today_buy_yuan=today_buy,
            max_daily_loss_pct=float(cfg.get("max_daily_loss_pct") or 2.0),
            current_drawdown_pct=float(snap.get("drawdown_pct") or 0.0),
            has_recent_duplicate=has_dup,
        )
        if not ok:
            return {
                "status": "blocked",
                "accepted": False,
                "reasons": reasons,
                "message": "；".join(reasons),
            }

        expires_str = (now_dt + timedelta(minutes=3)).strftime("%Y-%m-%d %H:%M:%S")
        ticket = {
            "order_uid": order_uid,
            "stock_code": code,
            "stock_name": str(stock_name or code)[:60],
            "side": sd,
            "price_type": "LIMIT",
            "limit_price": round(float(limit_price), 3),
            "quantity": int(quantity),
            "est_amount": est_amount,
            "source_track": str(source_track or "COCKPIT")[:30],
            "status": "QUEUED",
            "broker_order_id": "",
            "broker_msg": "已入队等待本机国金QMT桥接执行（3分钟内有效）",
            "created_at": now_str,
            "expires_at": expires_str,
            "updated_at": now_str,
        }
        all_orders.insert(0, ticket)
        _kv_set(conn, KEY_ORDERS, all_orders[:100], updated_by="web_order")

    return {
        "status": "ok",
        "accepted": True,
        "order_uid": order_uid,
        "message": f"实盘委托已入队（{sd} {code} {quantity}股 @ {limit_price:.2f}），等待本机国金 MiniQMT 桥接执行",
    }


def cancel_queued_order(engine, order_uid: str) -> dict[str, Any]:
    uid = str(order_uid or "").strip()
    cancelled = False
    with engine.begin() as conn:
        all_orders = list(_kv_get(conn, KEY_ORDERS, [], for_update=True) or [])
        for o in all_orders:
            if str(o.get("order_uid")) == uid and str(o.get("status")) == "QUEUED":
                o["status"] = "CANCELLED"
                o["broker_msg"] = "用户已取消排队委托"
                o["updated_at"] = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
                cancelled = True
                break
        if cancelled:
            _kv_set(conn, KEY_ORDERS, all_orders, updated_by="web_cancel")
    return {
        "status": "ok",
        "cancelled": cancelled,
        "message": "已撤销排队委托" if cancelled else "该委托已提交或不存在，无法队列撤销",
    }


def sync_from_bigqmt_bridge(
    engine,
    *,
    account_mask: str,
    total_asset: float,
    cash: float,
    market_value: float,
    frozen_cash: float,
    positions: list[dict[str, Any]],
    bridge_mode: str = "READONLY_SYNC",
    bridge_note: str = "",
) -> dict[str, Any]:
    """Receive real Guojin Big-QMT account/holdings snapshot and return any QUEUED semi-auto orders."""
    now_dt = _now_shanghai()
    now_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    today_str = now_str[:10]
    mode = "LIVE_ARMED" if str(bridge_mode).upper() == "LIVE_ARMED" else "READONLY_SYNC"

    with engine.begin() as conn:
        prev_snap = _kv_get(conn, KEY_SNAPSHOT, {}, for_update=True) or {}
        prev_peak = float(prev_snap.get("peak_asset") or 0.0)
        peak = max(prev_peak, float(total_asset or 0.0))
        dd_pct = round(max(0.0, (1.0 - float(total_asset or 0.0) / peak) * 100.0), 2) if peak > 0 else 0.0

        clean_pos = []
        for p in positions or []:
            qty = int(p.get("qty") or 0)
            code = str(p.get("stock_code") or "").strip()[:6]
            if qty > 0 and len(code) == 6 and code.isdigit():
                clean_pos.append({
                    "stock_code": code,
                    "stock_name": str(p.get("stock_name") or code)[:40],
                    "qty": qty,
                    "can_use_qty": int(p.get("can_use_qty") or 0),
                    "avg_price": round(float(p.get("avg_price") or 0), 3),
                    "market_value": round(float(p.get("market_value") or 0), 2),
                    "pnl_pct": p.get("pnl_pct"),
                })

        _kv_set(
            conn,
            KEY_SNAPSHOT,
            {
                "account_mask": str(account_mask or "")[:32],
                "total_asset": round(float(total_asset or 0), 2),
                "cash": round(float(cash or 0), 2),
                "market_value": round(float(market_value or 0), 2),
                "frozen_cash": round(float(frozen_cash or 0), 2),
                "peak_asset": round(peak, 2),
                "drawdown_pct": dd_pct,
                "positions": clean_pos,
                "synced_at": now_str,
            },
            updated_by="bigqmt_bridge",
        )

        cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}, for_update=True) or {})}
        cfg.update({
            "account_mask": str(account_mask or cfg.get("account_mask") or "")[:32],
            "bridge_status": "CONNECTED",
            "bridge_mode": mode,
            "bridge_heartbeat_at": now_str,
            "bridge_note": str(bridge_note or f"大QMT已同步（持仓 {len(clean_pos)} 只 · 可用 ¥{cash:,.2f}）")[:200],
        })
        _kv_set(conn, KEY_CONFIG, cfg, updated_by="bigqmt_bridge")

        all_orders = list(_kv_get(conn, KEY_ORDERS, [], for_update=True) or [])
        hhmm = now_dt.hour * 100 + now_dt.minute
        in_live_window = (now_dt.weekday() < 5) and ((926 <= hhmm <= 1130) or (1300 <= hhmm <= 1455))
        orders_dirty = False
        fresh_queued: list[dict[str, Any]] = []
        for o in all_orders:
            if str(o.get("status")) != "QUEUED":
                continue
            created_s = str(o.get("created_at") or "")[:19]
            expires_s = str(o.get("expires_at") or "")[:19]
            expired = not created_s.startswith(today_str)
            if not expired:
                try:
                    if expires_s:
                        expired = now_dt > datetime.fromisoformat(expires_s)
                    elif created_s:
                        expired = (now_dt - datetime.fromisoformat(created_s)).total_seconds() > 180.0
                except Exception:
                    expired = True
            if expired:
                o["status"] = "EXPIRED"
                o["broker_msg"] = "排队委托已超过3分钟有效期，自动失效（防止陈旧意图成交）"
                o["updated_at"] = now_str
                orders_dirty = True
            else:
                fresh_queued.append(o)
        if orders_dirty:
            _kv_set(conn, KEY_ORDERS, all_orders[:100], updated_by="bigqmt_bridge_expire")
        # FULL_AUTO is permanently disabled: real orders dispatch ONLY inside live trading hours, non-expired, and switch armed.
        queued = (
            fresh_queued
            if (in_live_window and is_live_broker_enabled() and bool(cfg.get("live_switch_enabled")))
            else []
        )

    # In SEMI_AUTO mode during live trading hours, scan once every 5 min for stop-loss triggers + WeCom alert
    global _LAST_SEMI_SCAN_TS
    if in_live_window and bool(cfg.get("live_switch_enabled")):
        import time as _t

        now_ts = _t.time()
        if now_ts - _LAST_SEMI_SCAN_TS >= 300.0:
            _LAST_SEMI_SCAN_TS = now_ts
            try:
                scan_live_triggers(engine, notify_wecom=True)
            except Exception as exc:
                _LOG.warning("scan_live_triggers periodic scan failed: %s", exc)

    return {
        "status": "ok",
        "synced_at": now_str,
        "live_switch_enabled": bool(cfg.get("live_switch_enabled")) and is_live_broker_enabled(),
        "execution_mode": "SEMI_AUTO",
        "risk_limits": {
            "max_single_order_yuan": float(cfg.get("max_single_order_yuan") or 20000.0),
            "max_daily_buy_yuan": float(cfg.get("max_daily_buy_yuan") or 50000.0),
            "max_daily_loss_pct": float(cfg.get("max_daily_loss_pct") or 2.0),
        },
        "drawdown_pct": dd_pct,
        "queued_orders": queued,
    }


def ack_bridge_order(
    engine,
    *,
    order_uid: str,
    status: str,
    broker_order_id: str = "",
    broker_msg: str = "",
) -> dict[str, Any]:
    """Update a QUEUED order ticket with execution result from Big-QMT strategy."""
    uid = str(order_uid or "").strip()
    st = str(status or "").upper()
    if st not in ("SUBMITTED", "FILLED", "BLOCKED", "REJECTED", "CANCELLED"):
        return {"status": "error", "updated": False, "message": "invalid status"}
    updated = False
    with engine.begin() as conn:
        all_orders = list(_kv_get(conn, KEY_ORDERS, [], for_update=True) or [])
        for o in all_orders:
            if str(o.get("order_uid")) == uid:
                o["status"] = st
                if broker_order_id:
                    o["broker_order_id"] = str(broker_order_id)[:64]
                if broker_msg:
                    o["broker_msg"] = str(broker_msg)[:250]
                o["updated_at"] = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
                updated = True
                break
        if updated:
            _kv_set(conn, KEY_ORDERS, all_orders[:100], updated_by="bigqmt_ack")
    return {"status": "ok", "updated": updated, "order_uid": uid}


def load_real_guojin_positions(conn) -> list[dict[str, Any]]:
    """Read synced Guojin real holdings for STEP 4 Holding Guard (non-failing)."""
    try:
        snap = _kv_get(conn, KEY_SNAPSHOT, None) or {}
        raw = snap.get("positions") or []
        out = []
        for p in raw:
            qty = int(p.get("qty") or 0)
            code = str(p.get("stock_code") or "").strip()[:6]
            if qty > 0 and len(code) == 6 and code.isdigit():
                cost = float(p.get("avg_price") or 0) or None
                mv = float(p.get("market_value") or 0) or None
                last_px = round(mv / qty, 4) if (mv and qty > 0) else None
                raw_pnl = p.get("pnl_pct")
                pnl_pct = float(raw_pnl) if raw_pnl is not None else (
                    round(((mv / (qty * cost)) - 1.0) * 100.0, 2) if (mv and cost and cost > 0) else None
                )
                out.append({
                    "stock_code": code,
                    "short_name": str(p.get("stock_name") or code),
                    "industry": str(p.get("industry") or ""),
                    "source": "GUOJIN_REAL",
                    "cost_price": cost,
                    "qty": qty,
                    "can_use_qty": int(p.get("can_use_qty") or qty),
                    "market_value": mv,
                    "last_price": last_px,
                    "pnl_pct": pnl_pct,
                })
        return out
    except Exception:
        return []


def scan_live_triggers(
    engine,
    *,
    notify_wecom: bool = False,
    hard_stop_pct: float = -6.0,
) -> dict[str, Any]:
    """Scan Guojin real holdings & Track A/B green-light candidates to build SEMI_AUTO pending triggers.

    Never submits real orders directly; produces PENDING_CONFIRM trigger tickets that the user
    confirms with 1 click (or dismisses), and optionally pushes a WeCom alert for newly found triggers.
    """
    from server.engine.solo_cockpit import build_solo_cockpit

    now = _now_shanghai()
    now_str = now.strftime("%Y-%m-%d %H:%M:%S")
    today_str = now.strftime("%Y-%m-%d")

    cockpit = build_solo_cockpit(engine)
    with engine.begin() as conn:
        cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}) or {})}
        snap = _kv_get(conn, KEY_SNAPSHOT, {}) or {}
        existing = list(_kv_get(conn, KEY_TRIGGERS, []) or [])

        seen_keys = {
            (str(t.get("stock_code") or ""), str(t.get("side") or "").upper())
            for t in existing
            if str(t.get("trade_date") or "") == today_str
        }
        positions = [p for p in (snap.get("positions") or []) if int(p.get("qty") or 0) > 0]
        pos_by_code = {str(p.get("stock_code") or "")[:6]: p for p in positions}
        hg_by_code = {
            str(h.get("stock_code") or "")[:6]: h
            for h in ((cockpit.get("holdings_guard") or {}).get("items") or [])
        }
        newly_created: list[dict[str, Any]] = []

        # 1. Holding hard stop-loss / danger breakdown SELL triggers
        for code, p in pos_by_code.items():
            sellable = int(p.get("can_use_qty") or p.get("qty") or 0)
            if sellable <= 0 or (code, "SELL") in seen_keys:
                continue
            avg_px = float(p.get("avg_price") or 0)
            mv = float(p.get("market_value") or 0)
            qty_all = int(p.get("qty") or sellable)
            h = hg_by_code.get(code) or {}
            last_px = float(h.get("close") or (mv / qty_all if qty_all > 0 and mv > 0 else avg_px) or 0)
            pnl_pct = ((last_px / avg_px - 1.0) * 100.0) if (avg_px > 0 and last_px > 0) else 0.0
            is_stop = avg_px > 0 and pnl_pct <= hard_stop_pct
            is_danger = str(h.get("severity") or "") == "danger"
            if not (is_stop or is_danger):
                continue
            reason_parts = []
            if is_stop:
                reason_parts.append(f"浮亏 {pnl_pct:.2f}% 触及硬止损线 {hard_stop_pct:.1f}%")
            if is_danger:
                reason_parts.append(f"持仓体检预警：{h.get('label') or '破位风险'}")
            trig = {
                "trigger_uid": uuid.uuid4().hex[:20],
                "trade_date": today_str,
                "stock_code": code,
                "stock_name": str(p.get("stock_name") or h.get("stock_name") or code)[:60],
                "side": "SELL",
                "trigger_type": "HARD_STOP_SELL",
                "suggested_price": round(last_px, 3),
                "suggested_qty": sellable,
                "reason": "；".join(reason_parts),
                "status": "PENDING_CONFIRM",
                "created_at": now_str,
            }
            existing.insert(0, trig)
            newly_created.append(trig)
            seen_keys.add((code, "SELL"))

        # 2. Signal BUY triggers FROZEN by safety redline (real holdings stop-loss SELL alerts stay active)
        # Do NOT generate auto/semi-auto BUY triggers from unified strategy_four_lanes signals until user authorizes.

        if newly_created:
            _kv_set(conn, KEY_TRIGGERS, existing[:60], updated_by="live_trigger_scan")

    wecom_sent = False
    if notify_wecom and newly_created:
        try:
            from integrations.wecom.delivery import deliver_markdown
            from server.common.config import get_wecom_webhook

            webhook = get_wecom_webhook("intraday", required=False) or get_wecom_webhook("briefing", required=False)
            if webhook:
                lines = [f"### ⚡ ProBigA 国金盘中触发待确认（{today_str}）"]
                for t in newly_created[:6]:
                    icon = "🟢 卖出止损" if t["side"] == "SELL" else "🔴 绿灯买入"
                    lines.append(
                        f"- **{icon}** `{t['stock_code']} {t['stock_name']}` "
                        f"建议 ¥{t['suggested_price']} × {t['suggested_qty']}股｜{t['reason']}"
                    )
                lines.append("\n> 请前往「🎯 我的实战交易台」一键确认或忽略。")
                res = deliver_markdown(
                    webhook,
                    "\n".join(lines),
                    engine=engine,
                    delivery_kind="gj_live_stop_trigger",
                    webhook_kind="intraday",
                    title=f"国金盘中止损提醒 {today_str}",
                    timeout=10.0,
                )
                wecom_sent = bool(res.success)
            else:
                _LOG.warning("scan_live_triggers WeCom alert skipped: no intraday/briefing webhook configured")
        except Exception as exc:
            _LOG.warning("scan_live_triggers WeCom alert failed: %s", exc)
            wecom_sent = False

    pending = [
        t for t in existing
        if str(t.get("trade_date") or "") == today_str and str(t.get("status") or "") == "PENDING_CONFIRM"
    ]
    return {
        "status": "ok",
        "trade_date": today_str,
        "newly_created_count": len(newly_created),
        "pending_count": len(pending),
        "wecom_sent": wecom_sent,
        "pending_triggers": pending[:20],
    }


def confirm_live_trigger(engine, trigger_uid: str) -> dict[str, Any]:
    """Convert a PENDING_CONFIRM trigger into a risk-gated live order via submit_semi_auto_order."""
    uid = str(trigger_uid or "").strip()
    target = None
    with engine.connect() as conn:
        all_triggers = list(_kv_get(conn, KEY_TRIGGERS, []) or [])
        for t in all_triggers:
            if str(t.get("trigger_uid")) == uid:
                target = dict(t)
                break
    if not target:
        return {"status": "error", "accepted": False, "message": "未找到该触发提醒"}
    if str(target.get("status")) != "PENDING_CONFIRM":
        return {"status": "error", "accepted": False, "message": f"该提醒已处理（{target.get('status')}）"}
    now_sh = _now_shanghai()
    created_s = str(target.get("created_at") or "")[:19]
    is_stale_trig = False
    try:
        if created_s and (now_sh - datetime.fromisoformat(created_s)).total_seconds() > 600.0:
            is_stale_trig = True
    except Exception:
        is_stale_trig = True
    if is_stale_trig:
        with engine.begin() as conn:
            all_triggers = list(_kv_get(conn, KEY_TRIGGERS, [], for_update=True) or [])
            for t in all_triggers:
                if str(t.get("trigger_uid")) == uid and str(t.get("status")) == "PENDING_CONFIRM":
                    t["status"] = "EXPIRED"
                    t["handled_at"] = now_sh.strftime("%Y-%m-%d %H:%M:%S")
                    break
            _kv_set(conn, KEY_TRIGGERS, all_triggers[:60], updated_by="trigger_expire")
        return {"status": "error", "accepted": False, "message": "该触发提醒已超过10分钟有效期（价格可能已偏离），请重新扫描确认"}

    order_res = submit_semi_auto_order(
        engine,
        stock_code=str(target["stock_code"]),
        stock_name=str(target.get("stock_name") or target["stock_code"]),
        side=str(target["side"]),
        quantity=int(target["suggested_qty"]),
        limit_price=float(target["suggested_price"]),
        price_type="LIMIT",
        source_track=str(target.get("trigger_type") or "TRIGGER_CONFIRM"),
    )
    if order_res.get("accepted"):
        with engine.begin() as conn:
            all_triggers = list(_kv_get(conn, KEY_TRIGGERS, [], for_update=True) or [])
            for t in all_triggers:
                if str(t.get("trigger_uid")) == uid:
                    t["status"] = "CONFIRMED"
                    t["order_uid"] = order_res.get("order_uid")
                    t["handled_at"] = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
                    break
            _kv_set(conn, KEY_TRIGGERS, all_triggers[:60], updated_by="trigger_confirm")
    return order_res


def dismiss_live_trigger(engine, trigger_uid: str) -> dict[str, Any]:
    uid = str(trigger_uid or "").strip()
    updated = False
    with engine.begin() as conn:
        all_triggers = list(_kv_get(conn, KEY_TRIGGERS, [], for_update=True) or [])
        for t in all_triggers:
            if str(t.get("trigger_uid")) == uid and str(t.get("status")) == "PENDING_CONFIRM":
                t["status"] = "DISMISSED"
                t["handled_at"] = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
                updated = True
                break
        if updated:
            _kv_set(conn, KEY_TRIGGERS, all_triggers[:60], updated_by="trigger_dismiss")
    return {"status": "ok", "dismissed": updated, "trigger_uid": uid}
