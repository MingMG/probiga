# -*- coding: utf-8 -*-
"""Windows Local Guojin MiniQMT (国金证券 xttrader) Live Sync & Semi-Auto Execution Bridge.

Run with: E:\\My Code\\ProBigA\\runtime\\qmt-py313\\Scripts\\python.exe tools/gj_qmt_live_bridge.py
Zero-DDL persistence via `st_strategy_center_config` (`_gj_qmt_*` keys).
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime
from pathlib import Path

from dotenv import dotenv_values
from sqlalchemy import create_engine

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.engine.gj_live_broker import (
    KEY_CONFIG,
    KEY_ORDERS,
    KEY_SNAPSHOT,
    _default_config,
    _kv_get,
    _kv_set,
    evaluate_order_risk_gate,
)


def _mask_account(acc: str) -> str:
    s = str(acc or "").strip()
    return s if len(s) <= 4 else f"{s[:2]}****{s[-4:]}"


def _to_qmt_code(code: str) -> str:
    c = str(code).strip()[:6]
    if c.startswith(("6", "9")):
        return f"{c}.SH"
    if c.startswith(("4", "8")):
        return f"{c}.BJ"
    return f"{c}.SZ"


def _load_env() -> dict[str, str]:
    merged: dict[str, str] = {}
    for p in (Path(r"E:\My Code\ProBigA\.env"), ROOT / ".env"):
        if p.exists():
            for k, v in dotenv_values(str(p)).items():
                if v is not None:
                    merged[k.lstrip("\ufeff")] = v
    for k, v in os.environ.items():
        merged[k] = v
    return merged


def main() -> int:
    parser = argparse.ArgumentParser(description="Guojin MiniQMT Live Sync & Semi-Auto Order Bridge")
    parser.add_argument("--mini-path", default="", help="Path to Guojin userdata_mini")
    parser.add_argument("--account", default="", help="Guojin Stock Account ID (or env GJ_QMT_ACCOUNT_ID)")
    parser.add_argument("--interval", type=int, default=10, help="Sync/poll interval seconds (default 10)")
    parser.add_argument("--once", action="store_true", help="Run one sync/poll cycle and exit")
    args = parser.parse_args()

    env = _load_env()
    db_url = env.get("DATABASE_URL") or env.get("MYSQL_URL")
    if not db_url:
        print("[ERROR] Missing DATABASE_URL / MYSQL_URL in environment or .env")
        return 1

    mini_path = args.mini_path or env.get("GJ_QMT_MINI_PATH") or r"D:\国金证券QMT交易端\userdata_mini"
    account_id = (args.account or env.get("GJ_QMT_ACCOUNT_ID") or "").strip()
    local_armed = str(env.get("GJ_LIVE_TRADING_ARMED") or "0").strip() in ("1", "true", "TRUE", "yes")
    bridge_mode = "LIVE_ARMED" if local_armed else "READONLY_SYNC"

    if not account_id:
        print("[ERROR] 请先设置环境变量 GJ_QMT_ACCOUNT_ID 或传 --account <国金资金账号>")
        return 1

    from xtquant import xtconstant
    from xtquant.xttrader import XtQuantTrader
    from xtquant.xttype import StockAccount

    eng = create_engine(db_url, pool_pre_ping=True, future=True)
    session_id = int(time.time()) % 900000 + 100000
    print(f"[INFO] Connecting Guojin MiniQMT path={mini_path} account={_mask_account(account_id)} mode={bridge_mode}")
    trader = XtQuantTrader(mini_path, session_id)
    trader.start()
    conn_res = trader.connect()
    if conn_res != 0:
        print(f"[ERROR] XtQuantTrader.connect() failed code={conn_res}. 请确认已以「极简模式/独立交易」登录国金QMT！")
        with eng.begin() as conn:
            cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}) or {})}
            cfg.update({
                "bridge_status": "CONNECT_FAILED",
                "bridge_mode": bridge_mode,
                "bridge_heartbeat_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "bridge_note": f"MiniQMT连接失败(code={conn_res})，请勾选极简模式登录",
            })
            _kv_set(conn, KEY_CONFIG, cfg, updated_by="win_bridge")
        return 2

    acc = StockAccount(account_id, "STOCK")
    sub_res = trader.subscribe(acc)
    print(f"[OK] Connected to Guojin MiniQMT (subscribe={sub_res}). Mode={bridge_mode}")

    peak_asset_cache = 0.0
    try:
        while True:
            asset = trader.query_stock_asset(acc)
            raw_pos = trader.query_stock_positions(acc) or []
            total_asset = float(getattr(asset, "total_asset", 0.0) or 0.0)
            cash = float(getattr(asset, "cash", 0.0) or 0.0)
            mkt_val = float(getattr(asset, "market_value", 0.0) or 0.0)
            frozen = float(getattr(asset, "frozen_cash", 0.0) or 0.0)

            positions = []
            for p in raw_pos:
                vol = int(getattr(p, "volume", 0) or 0)
                if vol <= 0:
                    continue
                qcode = str(getattr(p, "stock_code", "") or "")
                code6 = qcode.split(".")[0][:6]
                avg_px = float(getattr(p, "open_price", 0.0) or getattr(p, "avg_price", 0.0) or 0.0)
                mv = float(getattr(p, "market_value", 0.0) or 0.0)
                can_use = int(getattr(p, "can_use_volume", 0) or 0)
                cur_px = (mv / vol) if vol > 0 and mv > 0 else avg_px
                pnl_pct = round((cur_px / avg_px - 1.0) * 100.0, 2) if avg_px > 0 and cur_px > 0 else None
                positions.append({
                    "stock_code": code6,
                    "qmt_code": qcode,
                    "qty": vol,
                    "can_use_qty": can_use,
                    "avg_price": round(avg_px, 3),
                    "market_value": round(mv, 2),
                    "pnl_pct": pnl_pct,
                })

            now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            today_str = now_str[:10]
            with eng.begin() as conn:
                prev_snap = _kv_get(conn, KEY_SNAPSHOT, {}) or {}
                prev_peak = float(prev_snap.get("peak_asset") or 0.0)
                peak_asset_cache = max(peak_asset_cache, prev_peak, total_asset)
                dd_pct = round(max(0.0, (1.0 - total_asset / peak_asset_cache) * 100.0), 2) if peak_asset_cache > 0 else 0.0

                _kv_set(
                    conn,
                    KEY_SNAPSHOT,
                    {
                        "account_mask": _mask_account(account_id),
                        "total_asset": round(total_asset, 2),
                        "cash": round(cash, 2),
                        "market_value": round(mkt_val, 2),
                        "frozen_cash": round(frozen, 2),
                        "peak_asset": round(peak_asset_cache, 2),
                        "drawdown_pct": dd_pct,
                        "positions": positions,
                        "synced_at": now_str,
                    },
                    updated_by="win_bridge",
                )

                cfg = {**_default_config(), **(_kv_get(conn, KEY_CONFIG, {}) or {})}
                cfg.update({
                    "account_mask": _mask_account(account_id),
                    "bridge_status": "CONNECTED",
                    "bridge_mode": bridge_mode,
                    "bridge_heartbeat_at": now_str,
                    "bridge_note": f"已连接国金MiniQMT（持仓 {len(positions)} 只 · 可用 ¥{cash:,.0f}）",
                })
                _kv_set(conn, KEY_CONFIG, cfg, updated_by="win_bridge")

                all_orders = list(_kv_get(conn, KEY_ORDERS, []) or [])
                today_buy = sum(
                    float(o.get("est_amount") or 0)
                    for o in all_orders
                    if str(o.get("created_at") or "").startswith(today_str)
                    and str(o.get("side") or "").upper() == "BUY"
                    and str(o.get("status") or "") in ("SUBMITTED", "FILLED")
                )
                changed = False
                for o in reversed(all_orders):
                    if str(o.get("status")) != "QUEUED":
                        continue
                    changed = True
                    o["updated_at"] = now_str
                    if not local_armed:
                        o["status"] = "BLOCKED"
                        o["broker_msg"] = "本机安全锁未开启(GJ_LIVE_TRADING_ARMED=0)，已拦截"
                        continue
                    ok, reasons = evaluate_order_risk_gate(
                        live_switch_enabled=bool(cfg.get("live_switch_enabled")),
                        stock_code=str(o.get("stock_code") or ""),
                        side=str(o.get("side") or ""),
                        quantity=int(o.get("quantity") or 0),
                        limit_price=float(o.get("limit_price") or 0),
                        max_single_order_yuan=float(cfg.get("max_single_order_yuan") or 20000.0),
                        max_daily_buy_yuan=float(cfg.get("max_daily_buy_yuan") or 50000.0),
                        today_buy_yuan=today_buy,
                        max_daily_loss_pct=float(cfg.get("max_daily_loss_pct") or 2.0),
                        current_drawdown_pct=dd_pct,
                        has_recent_duplicate=False,
                    )
                    if not ok:
                        o["status"] = "BLOCKED"
                        o["broker_msg"] = "；".join(reasons)[:250]
                        continue
                    qcode = _to_qmt_code(str(o["stock_code"]))
                    order_type = xtconstant.STOCK_BUY if str(o["side"]).upper() == "BUY" else xtconstant.STOCK_SELL
                    px_type = xtconstant.LATEST_PRICE if str(o.get("price_type")).upper() == "LATEST" else xtconstant.FIX_PRICE
                    oid = trader.order_stock(
                        acc, qcode, order_type, int(o["quantity"]), px_type,
                        float(o["limit_price"]), "probiga_semi_auto", str(o["order_uid"]),
                    )
                    if oid and int(oid) > 0:
                        if str(o["side"]).upper() == "BUY":
                            today_buy += float(o.get("est_amount") or 0)
                        o["status"] = "SUBMITTED"
                        o["broker_order_id"] = str(oid)
                        o["broker_msg"] = "已成功报送国金证券MiniQMT"
                        print(f"[ORDER SUBMITTED] {o['side']} {qcode} qty={o['quantity']} px={o['limit_price']} oid={oid}")
                    else:
                        o["status"] = "REJECTED"
                        o["broker_msg"] = f"国金MiniQMT拒单(返回值={oid})"
                if changed:
                    _kv_set(conn, KEY_ORDERS, all_orders[:100], updated_by="win_bridge")

            print(f"[{now_str[11:]}] Synced asset=¥{total_asset:,.2f} cash=¥{cash:,.2f} pos={len(positions)} mode={bridge_mode}")
            if args.once:
                break
            time.sleep(max(3, int(args.interval)))
    except KeyboardInterrupt:
        print("[INFO] Bridge stopped by user.")
    finally:
        try:
            trader.stop()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
