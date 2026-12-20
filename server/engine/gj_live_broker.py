# -*- coding: utf-8 -*-
"""Guojin Securities (国金证券) QMT Semi-Auto Live Broker Control Plane & Hard Risk Gate.

Triple fail-closed safety architecture:
1. Web UI Master Switch (`st_live_broker_config.live_switch_enabled`, default 0 = OFF).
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
HEARTBEAT_STALE_SECONDS = 45


def ensure_live_broker_tables(conn) -> None:
    conn.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS st_live_broker_config (
                broker_id VARCHAR(32) PRIMARY KEY,
                broker_name VARCHAR(64) NOT NULL DEFAULT '国金证券 QMT',
                account_mask VARCHAR(32) NOT NULL DEFAULT '',
                live_switch_enabled TINYINT(1) NOT NULL DEFAULT 0,
                max_single_order_yuan DECIMAL(14, 2) NOT NULL DEFAULT 20000.00,
                max_daily_buy_yuan DECIMAL(14, 2) NOT NULL DEFAULT 50000.00,
                max_daily_loss_pct DECIMAL(6, 2) NOT NULL DEFAULT 2.00,
                bridge_status VARCHAR(24) NOT NULL DEFAULT 'OFFLINE',
                bridge_mode VARCHAR(24) NOT NULL DEFAULT 'READONLY_SYNC',
                bridge_heartbeat_at DATETIME NULL,
                bridge_note VARCHAR(255) NOT NULL DEFAULT '',
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """
        )
    )
    conn.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS st_live_broker_snapshot (
                broker_id VARCHAR(32) PRIMARY KEY,
                account_mask VARCHAR(32) NOT NULL DEFAULT '',
                total_asset DECIMAL(16, 2) NOT NULL DEFAULT 0.00,
                cash DECIMAL(16, 2) NOT NULL DEFAULT 0.00,
                market_value DECIMAL(16, 2) NOT NULL DEFAULT 0.00,
                frozen_cash DECIMAL(16, 2) NOT NULL DEFAULT 0.00,
                peak_asset DECIMAL(16, 2) NOT NULL DEFAULT 0.00,
                drawdown_pct DECIMAL(6, 2) NOT NULL DEFAULT 0.00,
                positions_json MEDIUMTEXT NULL,
                synced_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """
        )
    )
    conn.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS st_live_order_queue (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                order_uid VARCHAR(40) NOT NULL UNIQUE,
                broker_id VARCHAR(32) NOT NULL DEFAULT 'gj_qmt',
                stock_code VARCHAR(16) NOT NULL,
                stock_name VARCHAR(64) NOT NULL DEFAULT '',
                side VARCHAR(8) NOT NULL,
                price_type VARCHAR(16) NOT NULL DEFAULT 'LIMIT',
                limit_price DECIMAL(12, 3) NOT NULL DEFAULT 0.000,
                quantity INT NOT NULL DEFAULT 0,
                est_amount DECIMAL(14, 2) NOT NULL DEFAULT 0.00,
                source_track VARCHAR(32) NOT NULL DEFAULT 'MANUAL',
                risk_check_json TEXT NULL,
                status VARCHAR(24) NOT NULL DEFAULT 'QUEUED',
                broker_order_id VARCHAR(64) NULL,
                broker_msg VARCHAR(255) NOT NULL DEFAULT '',
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
                INDEX idx_live_order_status (broker_id, status, created_at)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """
        )
    )
    conn.execute(
        text(
            """
            INSERT IGNORE INTO st_live_broker_config (broker_id, broker_name, live_switch_enabled)
            VALUES (:bid, '国金证券 QMT', 0)
            """
        ),
        {"bid": BROKER_ID},
    )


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
    with engine.begin() as conn:
        ensure_live_broker_tables(conn)
        cfg = conn.execute(
            text("SELECT * FROM st_live_broker_config WHERE broker_id = :bid"),
            {"bid": BROKER_ID},
        ).mappings().first()
        snap = conn.execute(
            text("SELECT * FROM st_live_broker_snapshot WHERE broker_id = :bid"),
            {"bid": BROKER_ID},
        ).mappings().first()
        today_str = datetime.now().strftime("%Y-%m-%d")
        orders = conn.execute(
            text(
                """
                SELECT order_uid, stock_code, stock_name, side, price_type, limit_price, quantity,
                       est_amount, source_track, status, broker_order_id, broker_msg, created_at, updated_at
                FROM st_live_order_queue
                WHERE broker_id = :bid AND DATE(created_at) = :d
                ORDER BY id DESC
                LIMIT 30
                """
            ),
            {"bid": BROKER_ID, "d": today_str},
        ).mappings().all()

    cfg_d = dict(cfg) if cfg else {}
    hb = cfg_d.get("bridge_heartbeat_at")
    bridge_online = False
    if isinstance(hb, datetime):
        bridge_online = (datetime.now() - hb).total_seconds() <= HEARTBEAT_STALE_SECONDS
    elif isinstance(hb, str) and hb:
        try:
            bridge_online = (datetime.now() - datetime.fromisoformat(hb[:19])).total_seconds() <= HEARTBEAT_STALE_SECONDS
        except Exception:
            bridge_online = False

    positions: list[dict[str, Any]] = []
    if snap and snap.get("positions_json"):
        try:
            positions = json.loads(snap["positions_json"]) or []
        except Exception:
            positions = []

    today_buy_yuan = sum(
        float(o["est_amount"] or 0)
        for o in orders
        if str(o["side"]).upper() == "BUY" and str(o["status"]) in ("QUEUED", "SUBMITTED", "FILLED")
    )

    return {
        "status": "ok",
        "broker_id": BROKER_ID,
        "broker_name": str(cfg_d.get("broker_name") or "国金证券 QMT"),
        "account_mask": str(cfg_d.get("account_mask") or (snap or {}).get("account_mask") or ""),
        "live_switch_enabled": bool(cfg_d.get("live_switch_enabled")),
        "bridge_online": bridge_online,
        "bridge_status": str(cfg_d.get("bridge_status") or "OFFLINE") if bridge_online else "OFFLINE",
        "bridge_mode": str(cfg_d.get("bridge_mode") or "READONLY_SYNC"),
        "bridge_heartbeat_at": str(hb)[:19] if hb else None,
        "bridge_note": str(cfg_d.get("bridge_note") or ""),
        "risk_limits": {
            "max_single_order_yuan": float(cfg_d.get("max_single_order_yuan") or 20000.0),
            "max_daily_buy_yuan": float(cfg_d.get("max_daily_buy_yuan") or 50000.0),
            "max_daily_loss_pct": float(cfg_d.get("max_daily_loss_pct") or 2.0),
            "today_buy_yuan": round(today_buy_yuan, 2),
        },
        "account": {
            "synced": bool(snap),
            "synced_at": str(snap["synced_at"])[:19] if snap and snap.get("synced_at") else None,
            "total_asset": float(snap["total_asset"]) if snap else 0.0,
            "cash": float(snap["cash"]) if snap else 0.0,
            "market_value": float(snap["market_value"]) if snap else 0.0,
            "frozen_cash": float(snap["frozen_cash"]) if snap else 0.0,
            "peak_asset": float(snap["peak_asset"]) if snap else 0.0,
            "drawdown_pct": float(snap["drawdown_pct"]) if snap else 0.0,
            "position_count": len(positions),
            "positions": positions,
        },
        "orders_today": [
            {
                "order_uid": str(o["order_uid"]),
                "stock_code": str(o["stock_code"]),
                "stock_name": str(o["stock_name"] or ""),
                "side": str(o["side"]),
                "price_type": str(o["price_type"]),
                "limit_price": float(o["limit_price"] or 0),
                "quantity": int(o["quantity"] or 0),
                "est_amount": float(o["est_amount"] or 0),
                "source_track": str(o["source_track"] or ""),
                "status": str(o["status"]),
                "broker_order_id": str(o["broker_order_id"] or ""),
                "broker_msg": str(o["broker_msg"] or ""),
                "created_at": str(o["created_at"])[:19],
            }
            for o in orders
        ],
    }


def update_live_broker_switch(
    engine,
    *,
    enabled: bool,
    max_single_order_yuan: float | None = None,
    max_daily_buy_yuan: float | None = None,
    max_daily_loss_pct: float | None = None,
) -> dict[str, Any]:
    with engine.begin() as conn:
        ensure_live_broker_tables(conn)
        sets = ["live_switch_enabled = :en"]
        params: dict[str, Any] = {"bid": BROKER_ID, "en": 1 if enabled else 0}
        if max_single_order_yuan is not None and max_single_order_yuan >= 1000:
            sets.append("max_single_order_yuan = :ms")
            params["ms"] = round(float(max_single_order_yuan), 2)
        if max_daily_buy_yuan is not None and max_daily_buy_yuan >= 1000:
            sets.append("max_daily_buy_yuan = :md")
            params["md"] = round(float(max_daily_buy_yuan), 2)
        if max_daily_loss_pct is not None and 0.5 <= max_daily_loss_pct <= 20.0:
            sets.append("max_daily_loss_pct = :ml")
            params["ml"] = round(float(max_daily_loss_pct), 2)
        conn.execute(
            text(f"UPDATE st_live_broker_config SET {', '.join(sets)} WHERE broker_id = :bid"),
            params,
        )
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

    with engine.begin() as conn:
        ensure_live_broker_tables(conn)
        cfg = conn.execute(
            text("SELECT * FROM st_live_broker_config WHERE broker_id = :bid"),
            {"bid": BROKER_ID},
        ).mappings().one()
        snap = conn.execute(
            text("SELECT drawdown_pct FROM st_live_broker_snapshot WHERE broker_id = :bid"),
            {"bid": BROKER_ID},
        ).mappings().first()
        today_str = datetime.now().strftime("%Y-%m-%d")
        today_buy = float(
            conn.execute(
                text(
                    """
                    SELECT COALESCE(SUM(est_amount), 0)
                    FROM st_live_order_queue
                    WHERE broker_id = :bid AND DATE(created_at) = :d
                      AND side = 'BUY' AND status IN ('QUEUED', 'SUBMITTED', 'FILLED')
                    """
                ),
                {"bid": BROKER_ID, "d": today_str},
            ).scalar()
            or 0.0
        )
        dup_cutoff = (datetime.now() - timedelta(seconds=30)).strftime("%Y-%m-%d %H:%M:%S")
        dup_cnt = int(
            conn.execute(
                text(
                    """
                    SELECT COUNT(*)
                    FROM st_live_order_queue
                    WHERE broker_id = :bid AND stock_code = :c AND side = :sd
                      AND status IN ('QUEUED', 'SUBMITTED', 'FILLED')
                      AND created_at >= :cut
                    """
                ),
                {"bid": BROKER_ID, "c": code, "sd": sd, "cut": dup_cutoff},
            ).scalar()
            or 0
        )

        ok, reasons = evaluate_order_risk_gate(
            live_switch_enabled=bool(cfg["live_switch_enabled"]),
            stock_code=code,
            side=sd,
            quantity=int(quantity),
            limit_price=float(limit_price),
            max_single_order_yuan=float(cfg["max_single_order_yuan"] or 20000.0),
            max_daily_buy_yuan=float(cfg["max_daily_buy_yuan"] or 50000.0),
            today_buy_yuan=today_buy,
            max_daily_loss_pct=float(cfg["max_daily_loss_pct"] or 2.0),
            current_drawdown_pct=float((snap or {}).get("drawdown_pct") or 0.0),
            has_recent_duplicate=dup_cnt > 0,
        )
        if not ok:
            return {
                "status": "blocked",
                "accepted": False,
                "reasons": reasons,
                "message": "；".join(reasons),
            }

        conn.execute(
            text(
                """
                INSERT INTO st_live_order_queue
                    (order_uid, broker_id, stock_code, stock_name, side, price_type, limit_price,
                     quantity, est_amount, source_track, risk_check_json, status, broker_msg)
                VALUES
                    (:uid, :bid, :c, :nm, :sd, :pt, :px, :qty, :amt, :tr, :rk, 'QUEUED', '已入队等待本机国金QMT桥接执行')
                """
            ),
            {
                "uid": order_uid,
                "bid": BROKER_ID,
                "c": code,
                "nm": str(stock_name or code)[:60],
                "sd": sd,
                "pt": "LATEST" if str(price_type).upper() == "LATEST" else "LIMIT",
                "px": round(float(limit_price), 3),
                "qty": int(quantity),
                "amt": est_amount,
                "tr": str(source_track or "COCKPIT")[:30],
                "rk": json.dumps({"passed": True, "today_buy_before": today_buy}, ensure_ascii=False),
            },
        )

    return {
        "status": "ok",
        "accepted": True,
        "order_uid": order_uid,
        "message": f"实盘委托已入队（{sd} {code} {quantity}股 @ {limit_price:.2f}），等待本机国金 MiniQMT 桥接执行",
    }


def cancel_queued_order(engine, order_uid: str) -> dict[str, Any]:
    with engine.begin() as conn:
        ensure_live_broker_tables(conn)
        res = conn.execute(
            text(
                """
                UPDATE st_live_order_queue
                SET status = 'CANCELLED', broker_msg = '用户已取消排队委托'
                WHERE order_uid = :uid AND status = 'QUEUED'
                """
            ),
            {"uid": str(order_uid or "").strip()},
        )
    return {
        "status": "ok",
        "cancelled": res.rowcount > 0,
        "message": "已撤销排队委托" if res.rowcount > 0 else "该委托已提交或不存在，无法队列撤销",
    }


def load_real_guojin_positions(conn) -> list[dict[str, Any]]:
    """Read synced Guojin real holdings for STEP 4 Holding Guard (non-failing if table missing)."""
    try:
        snap = conn.execute(
            text("SELECT positions_json, synced_at FROM st_live_broker_snapshot WHERE broker_id = :bid"),
            {"bid": BROKER_ID},
        ).mappings().first()
        if not snap or not snap.get("positions_json"):
            return []
        raw = json.loads(snap["positions_json"]) or []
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
