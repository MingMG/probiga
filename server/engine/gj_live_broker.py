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

import json
import uuid
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import text

BROKER_ID = "gj_qmt"
KEY_CONFIG = "_gj_qmt_config"
KEY_SNAPSHOT = "_gj_qmt_snapshot"
KEY_ORDERS = "_gj_qmt_orders"
HEARTBEAT_STALE_SECONDS = 45


def _kv_get(conn, key: str, default: Any) -> Any:
    row = conn.execute(
        text("SELECT config_json FROM st_strategy_center_config WHERE strategy_key = :k"),
        {"k": key},
    ).scalar()
    if not row:
        return default
    try:
        return json.loads(row)
    except Exception:
        return default


def _kv_set(conn, key: str, value: Any, updated_by: str = "gj_live_broker") -> None:
    payload = json.dumps(value, ensure_ascii=False)
    conn.execute(
        text(
            """
            INSERT INTO st_strategy_center_config
                (strategy_key, enabled, base_weight, config_json, version, updated_by, updated_at)
            VALUES
                (:k, 0, 0, :j, 1, :ub, NOW())
            ON DUPLICATE KEY UPDATE
                enabled = 0,
                config_json = VALUES(config_json),
                version = version + 1,
                updated_by = VALUES(updated_by),
                updated_at = NOW()
            """
        ),
        {"k": key, "j": payload, "ub": updated_by[:80]},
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
    if has_recent_duplicate:
        reasons.append("30秒内存在相同标的与方向委托，已触发防重复下单拦截")
    return (len(reasons) == 0), reasons


def get_live_broker_status(engine) -> dict[str, Any]:
    """Return Guojin QMT switch state, bridge heartbeat, synced real account/positions, and today's order queue."""
    with engine.connect() as conn:
        cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}) or {})}
        snap = _kv_get(conn, KEY_SNAPSHOT, None) or {}
        all_orders = _kv_get(conn, KEY_ORDERS, []) or []

    today_str = datetime.now().strftime("%Y-%m-%d")
    orders = [o for o in all_orders if str(o.get("created_at") or "").startswith(today_str)]

    hb = cfg.get("bridge_heartbeat_at")
    bridge_online = False
    if isinstance(hb, str) and hb:
        try:
            bridge_online = (datetime.now() - datetime.fromisoformat(hb[:19])).total_seconds() <= HEARTBEAT_STALE_SECONDS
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
        "execution_mode": "FULL_AUTO" if str(cfg.get("execution_mode") or "").upper() == "FULL_AUTO" else "SEMI_AUTO",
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
    with engine.begin() as conn:
        cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}) or {})}
        cfg["live_switch_enabled"] = bool(enabled)
        if execution_mode is not None:
            em = str(execution_mode).strip().upper()
            if em in ("SEMI_AUTO", "FULL_AUTO"):
                cfg["execution_mode"] = em
        if max_single_order_yuan is not None and max_single_order_yuan >= 1000:
            cfg["max_single_order_yuan"] = round(float(max_single_order_yuan), 2)
        if max_daily_buy_yuan is not None and max_daily_buy_yuan >= 1000:
            cfg["max_daily_buy_yuan"] = round(float(max_daily_buy_yuan), 2)
        if max_daily_loss_pct is not None and 0.5 <= max_daily_loss_pct <= 20.0:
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
    code = str(stock_code or "").strip()[:6]
    sd = str(side or "").strip().upper()
    est_amount = round(float(quantity) * float(limit_price), 2)
    order_uid = uuid.uuid4().hex[:24]
    now = datetime.now()
    now_str = now.strftime("%Y-%m-%d %H:%M:%S")
    today_str = now.strftime("%Y-%m-%d")
    dup_cutoff = now - timedelta(seconds=30)

    with engine.begin() as conn:
        cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}) or {})}
        snap = _kv_get(conn, KEY_SNAPSHOT, {}) or {}
        all_orders = list(_kv_get(conn, KEY_ORDERS, []) or [])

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

        ticket = {
            "order_uid": order_uid,
            "stock_code": code,
            "stock_name": str(stock_name or code)[:60],
            "side": sd,
            "price_type": "LATEST" if str(price_type).upper() == "LATEST" else "LIMIT",
            "limit_price": round(float(limit_price), 3),
            "quantity": int(quantity),
            "est_amount": est_amount,
            "source_track": str(source_track or "COCKPIT")[:30],
            "status": "QUEUED",
            "broker_order_id": "",
            "broker_msg": "已入队等待本机国金QMT桥接执行",
            "created_at": now_str,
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
        all_orders = list(_kv_get(conn, KEY_ORDERS, []) or [])
        for o in all_orders:
            if str(o.get("order_uid")) == uid and str(o.get("status")) == "QUEUED":
                o["status"] = "CANCELLED"
                o["broker_msg"] = "用户已取消排队委托"
                o["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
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
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    today_str = now_str[:10]
    mode = "LIVE_ARMED" if str(bridge_mode).upper() == "LIVE_ARMED" else "READONLY_SYNC"

    with engine.begin() as conn:
        prev_snap = _kv_get(conn, KEY_SNAPSHOT, {}) or {}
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

        cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}) or {})}
        cfg.update({
            "account_mask": str(account_mask or cfg.get("account_mask") or "")[:32],
            "bridge_status": "CONNECTED",
            "bridge_mode": mode,
            "bridge_heartbeat_at": now_str,
            "bridge_note": str(bridge_note or f"大QMT已同步（持仓 {len(clean_pos)} 只 · 可用 ¥{cash:,.2f}）")[:200],
        })
        _kv_set(conn, KEY_CONFIG, cfg, updated_by="bigqmt_bridge")

        all_orders = list(_kv_get(conn, KEY_ORDERS, []) or [])

        # Optional FULL_AUTO execution: ONLY during A-share live trading hours (09:26~14:55 weekdays)
        # when BOTH Web switch=ON, execution_mode=FULL_AUTO, and Windows bridge=LIVE_ARMED.
        now_dt = datetime.now()
        hhmm = now_dt.hour * 100 + now_dt.minute
        in_live_window = (now_dt.weekday() < 5) and ((926 <= hhmm <= 1130) or (1300 <= hhmm <= 1455))
        if (
            in_live_window
            and bool(cfg.get("live_switch_enabled"))
            and str(cfg.get("execution_mode") or "").upper() == "FULL_AUTO"
            and mode == "LIVE_ARMED"
        ):
            try:
                from server.engine.solo_cockpit import build_solo_cockpit

                cockpit = build_solo_cockpit(engine)
                today_ordered_keys = {
                    (str(o.get("stock_code")), str(o.get("side") or "").upper())
                    for o in all_orders
                    if str(o.get("created_at") or "").startswith(today_str)
                    and str(o.get("status") or "") in ("QUEUED", "SUBMITTED", "FILLED")
                }
                today_buy = sum(
                    float(o.get("est_amount") or 0)
                    for o in all_orders
                    if str(o.get("created_at") or "").startswith(today_str)
                    and str(o.get("side") or "").upper() == "BUY"
                    and str(o.get("status") or "") in ("QUEUED", "SUBMITTED", "FILLED")
                )
                auto_added = False

                # 1. Auto-SELL: Danger holdings with T+1 sellable shares (can_use_qty > 0)
                pos_by_code = {p["stock_code"]: p for p in clean_pos}
                for h in (cockpit.get("holdings_guard") or {}).get("items") or []:
                    code = str(h.get("stock_code") or "")
                    p = pos_by_code.get(code)
                    if h.get("severity") != "danger" or not p or int(p.get("can_use_qty") or 0) <= 0:
                        continue
                    if (code, "SELL") in today_ordered_keys:
                        continue
                    px = float(h.get("close") or p.get("avg_price") or 0)
                    qty = int(p["can_use_qty"])
                    ok, _ = evaluate_order_risk_gate(
                        live_switch_enabled=True, stock_code=code, side="SELL", quantity=qty, limit_price=px,
                        max_single_order_yuan=float(cfg.get("max_single_order_yuan") or 20000.0),
                        max_daily_buy_yuan=float(cfg.get("max_daily_buy_yuan") or 50000.0),
                        today_buy_yuan=today_buy,
                        max_daily_loss_pct=float(cfg.get("max_daily_loss_pct") or 2.0),
                        current_drawdown_pct=dd_pct, has_recent_duplicate=False,
                    )
                    if ok:
                        all_orders.insert(0, {
                            "order_uid": uuid.uuid4().hex[:24],
                            "stock_code": code,
                            "stock_name": str(h.get("stock_name") or code)[:60],
                            "side": "SELL",
                            "price_type": "LATEST",
                            "limit_price": round(px, 3),
                            "quantity": qty,
                            "est_amount": round(px * qty, 2),
                            "source_track": "FULL_AUTO_STOP",
                            "status": "QUEUED",
                            "broker_order_id": "",
                            "broker_msg": f"全自动硬止损入队：{h.get('label', '破位预警')}",
                            "created_at": now_str,
                            "updated_at": now_str,
                        })
                        today_ordered_keys.add((code, "SELL"))
                        auto_added = True

                # 2. Auto-BUY: 09:26~09:40 green auction light candidates
                if 926 <= hhmm <= 940 and float(cash or 0) >= 1000:
                    pb = cockpit.get("playbooks") or {}
                    cands = list(pb.get("pullbacks") or []) + list(pb.get("dragons") or [])
                    for x in cands:
                        code = str(x.get("stock_code") or "")
                        if code in pos_by_code or (code, "BUY") in today_ordered_keys:
                            continue
                        if str((x.get("auction_light") or {}).get("code") or "") != "GREEN":
                            continue
                        px = float(x.get("close") or 0)
                        if px <= 0:
                            continue
                        rec_pct = float((x.get("atr_sizing") or {}).get("rec_pos_pct") or 10.0)
                        budget = min(
                            float(cash or 0) * 0.95,
                            float(total_asset or 0) * (rec_pct / 100.0),
                            float(cfg.get("max_single_order_yuan") or 20000.0),
                        )
                        qty = int(budget // (px * 100.0)) * 100
                        if qty < 100:
                            continue
                        ok, _ = evaluate_order_risk_gate(
                            live_switch_enabled=True, stock_code=code, side="BUY", quantity=qty, limit_price=px,
                            max_single_order_yuan=float(cfg.get("max_single_order_yuan") or 20000.0),
                            max_daily_buy_yuan=float(cfg.get("max_daily_buy_yuan") or 50000.0),
                            today_buy_yuan=today_buy,
                            max_daily_loss_pct=float(cfg.get("max_daily_loss_pct") or 2.0),
                            current_drawdown_pct=dd_pct, has_recent_duplicate=False,
                        )
                        if ok:
                            est = round(px * qty, 2)
                            all_orders.insert(0, {
                                "order_uid": uuid.uuid4().hex[:24],
                                "stock_code": code,
                                "stock_name": str(x.get("stock_name") or code)[:60],
                                "side": "BUY",
                                "price_type": "LATEST",
                                "limit_price": round(px, 3),
                                "quantity": qty,
                                "est_amount": est,
                                "source_track": "FULL_AUTO_SIGNAL",
                                "status": "QUEUED",
                                "broker_order_id": "",
                                "broker_msg": "全自动09:26绿灯信号入队",
                                "created_at": now_str,
                                "updated_at": now_str,
                            })
                            today_buy += est
                            today_ordered_keys.add((code, "BUY"))
                            auto_added = True

                if auto_added:
                    _kv_set(conn, KEY_ORDERS, all_orders[:100], updated_by="full_auto_engine")
            except Exception:
                pass

        queued = [
            o for o in all_orders
            if str(o.get("created_at") or "").startswith(today_str) and str(o.get("status")) == "QUEUED"
        ]

    return {
        "status": "ok",
        "synced_at": now_str,
        "live_switch_enabled": bool(cfg.get("live_switch_enabled")),
        "execution_mode": "FULL_AUTO" if str(cfg.get("execution_mode") or "").upper() == "FULL_AUTO" else "SEMI_AUTO",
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
        all_orders = list(_kv_get(conn, KEY_ORDERS, []) or [])
        for o in all_orders:
            if str(o.get("order_uid")) == uid:
                o["status"] = st
                if broker_order_id:
                    o["broker_order_id"] = str(broker_order_id)[:64]
                if broker_msg:
                    o["broker_msg"] = str(broker_msg)[:250]
                o["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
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
                out.append({
                    "stock_code": code,
                    "short_name": str(p.get("stock_name") or code),
                    "industry": str(p.get("industry") or ""),
                    "source": "GUOJIN_REAL",
                    "cost_price": float(p.get("avg_price") or 0) or None,
                    "qty": qty,
                })
        return out
    except Exception:
        return []
