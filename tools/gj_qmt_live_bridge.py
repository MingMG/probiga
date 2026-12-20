# -*- coding: utf-8 -*-
"""Windows Local Guojin MiniQMT (国金证券 xttrader) Live Sync & Semi-Auto Execution Bridge.

Run with: E:\\My Code\\ProBigA\\runtime\\qmt-py313\\Scripts\\python.exe tools/gj_qmt_live_bridge.py

Safety Locks:
- By default (`GJ_LIVE_TRADING_ARMED=0`), runs in READONLY_SYNC mode:
  syncs your REAL Guojin cash, total asset, and holdings into ProBigA every 10s,
  and NEVER submits any broker order even if the Web UI switch is turned ON.
- Only when BOTH:
  (1) Web UI switch `st_live_broker_config.live_switch_enabled == 1`
  AND
  (2) Local env `GJ_LIVE_TRADING_ARMED=1`
  will queued semi-auto orders in `st_live_order_queue` be submitted to Guojin MiniQMT!
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

from dotenv import dotenv_values
from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.engine.gj_live_broker import BROKER_ID, ensure_live_broker_tables, evaluate_order_risk_gate


def _mask_account(acc: str) -> str:
    s = str(acc or "").strip()
    if len(s) <= 4:
        return s
    return f"{s[:2]}****{s[-4:]}"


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
            raw = dotenv_values(str(p))
            for k, v in raw.items():
                if v is not None:
                    merged[k.lstrip("\ufeff")] = v
    for k, v in os.environ.items():
        merged[k] = v
    return merged


def main() -> int:
    parser = argparse.ArgumentParser(description="Guojin MiniQMT Live Sync & Semi-Auto Order Bridge")
    parser.add_argument("--mini-path", default="", help="Path to Guojin userdata_mini (default D:\\国金证券QMT交易端\\userdata_mini)")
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
    with eng.begin() as conn:
        ensure_live_broker_tables(conn)

    session_id = int(time.time()) % 900000 + 100000
    print(f"[INFO] Connecting Guojin MiniQMT path={mini_path} account={_mask_account(account_id)} mode={bridge_mode}")
    trader = XtQuantTrader(mini_path, session_id)
    trader.start()
    conn_res = trader.connect()
    if conn_res != 0:
        print(f"[ERROR] XtQuantTrader.connect() failed code={conn_res}. 请确认已以「极简模式/独立交易」登录国金QMT！")
        with eng.begin() as conn:
            conn.execute(
                text(
                    "UPDATE st_live_broker_config SET bridge_status='CONNECT_FAILED', bridge_mode=:m, "
                    "bridge_note=:nt, bridge_heartbeat_at=NOW() WHERE broker_id=:bid"
                ),
                {"m": bridge_mode, "nt": f"MiniQMT连接失败(code={conn_res})，请勾选极简模式登录", "bid": BROKER_ID},
            )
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

            with eng.begin() as conn:
                prev_peak = float(
                    conn.execute(
                        text("SELECT COALESCE(peak_asset, 0) FROM st_live_broker_snapshot WHERE broker_id=:bid"),
                        {"bid": BROKER_ID},
                    ).scalar()
                    or 0.0
                )
                peak_asset_cache = max(peak_asset_cache, prev_peak, total_asset)
                dd_pct = round(max(0.0, (1.0 - total_asset / peak_asset_cache) * 100.0), 2) if peak_asset_cache > 0 else 0.0

                conn.execute(
                    text(
                        """
                        INSERT INTO st_live_broker_snapshot
                            (broker_id, account_mask, total_asset, cash, market_value, frozen_cash,
                             peak_asset, drawdown_pct, positions_json, synced_at)
                        VALUES
                            (:bid, :mask, :ta, :cash, :mv, :frz, :pk, :dd, :pj, NOW())
                        ON DUPLICATE KEY UPDATE
                            account_mask=VALUES(account_mask), total_asset=VALUES(total_asset),
                            cash=VALUES(cash), market_value=VALUES(market_value),
                            frozen_cash=VALUES(frozen_cash), peak_asset=VALUES(peak_asset),
                            drawdown_pct=VALUES(drawdown_pct), positions_json=VALUES(positions_json),
                            synced_at=NOW()
                        """
                    ),
                    {
                        "bid": BROKER_ID,
                        "mask": _mask_account(account_id),
                        "ta": round(total_asset, 2),
                        "cash": round(cash, 2),
                        "mv": round(mkt_val, 2),
                        "frz": round(frozen, 2),
                        "pk": round(peak_asset_cache, 2),
                        "dd": dd_pct,
                        "pj": json.dumps(positions, ensure_ascii=False),
                    },
                )
                conn.execute(
                    text(
                        """
                        UPDATE st_live_broker_config
                        SET account_mask=:mask, bridge_status='CONNECTED', bridge_mode=:m,
                            bridge_heartbeat_at=NOW(), bridge_note=:nt
                        WHERE broker_id=:bid
                        """
                    ),
                    {
                        "mask": _mask_account(account_id),
                        "m": bridge_mode,
                        "nt": f"已连接国金MiniQMT（持仓 {len(positions)} 只 · 可用 ¥{cash:,.0f}）",
                        "bid": BROKER_ID,
                    },
                )

                # Poll queued orders
                cfg = conn.execute(
                    text("SELECT * FROM st_live_broker_config WHERE broker_id=:bid"),
                    {"bid": BROKER_ID},
                ).mappings().one()
                queued = conn.execute(
                    text(
                        "SELECT * FROM st_live_order_queue WHERE broker_id=:bid AND status='QUEUED' ORDER BY id ASC LIMIT 5"
                    ),
                    {"bid": BROKER_ID},
                ).mappings().all()

                today_str = datetime.now().strftime("%Y-%m-%d")
                today_buy = float(
                    conn.execute(
                        text(
                            "SELECT COALESCE(SUM(est_amount),0) FROM st_live_order_queue "
                            "WHERE broker_id=:bid AND DATE(created_at)=:d AND side='BUY' AND status IN ('SUBMITTED','FILLED')"
                        ),
                        {"bid": BROKER_ID, "d": today_str},
                    ).scalar()
                    or 0.0
                )

                for o in queued:
                    if not local_armed:
                        conn.execute(
                            text(
                                "UPDATE st_live_order_queue SET status='BLOCKED', "
                                "broker_msg='本机安全锁未开启(GJ_LIVE_TRADING_ARMED=0)，已拦截' WHERE id=:id"
                            ),
                            {"id": o["id"]},
                        )
                        continue
                    ok, reasons = evaluate_order_risk_gate(
                        live_switch_enabled=bool(cfg["live_switch_enabled"]),
                        stock_code=str(o["stock_code"]),
                        side=str(o["side"]),
                        quantity=int(o["quantity"]),
                        limit_price=float(o["limit_price"]),
                        max_single_order_yuan=float(cfg["max_single_order_yuan"]),
                        max_daily_buy_yuan=float(cfg["max_daily_buy_yuan"]),
                        today_buy_yuan=today_buy,
                        max_daily_loss_pct=float(cfg["max_daily_loss_pct"]),
                        current_drawdown_pct=dd_pct,
                        has_recent_duplicate=False,
                    )
                    if not ok:
                        conn.execute(
                            text("UPDATE st_live_order_queue SET status='BLOCKED', broker_msg=:m WHERE id=:id"),
                            {"m": "；".join(reasons)[:250], "id": o["id"]},
                        )
                        continue

                    qcode = _to_qmt_code(str(o["stock_code"]))
                    order_type = xtconstant.STOCK_BUY if str(o["side"]).upper() == "BUY" else xtconstant.STOCK_SELL
                    px_type = xtconstant.LATEST_PRICE if str(o["price_type"]).upper() == "LATEST" else xtconstant.FIX_PRICE
                    oid = trader.order_stock(
                        acc,
                        qcode,
                        order_type,
                        int(o["quantity"]),
                        px_type,
                        float(o["limit_price"]),
                        "probiga_semi_auto",
                        str(o["order_uid"]),
                    )
                    if oid and int(oid) > 0:
                        if str(o["side"]).upper() == "BUY":
                            today_buy += float(o["est_amount"] or 0)
                        conn.execute(
                            text(
                                "UPDATE st_live_order_queue SET status='SUBMITTED', broker_order_id=:boid, "
                                "broker_msg='已成功报送国金证券MiniQMT' WHERE id=:id"
                            ),
                            {"boid": str(oid), "id": o["id"]},
                        )
                        print(f"[ORDER SUBMITTED] {o['side']} {qcode} qty={o['quantity']} px={o['limit_price']} oid={oid}")
                    else:
                        conn.execute(
                            text(
                                "UPDATE st_live_order_queue SET status='REJECTED', "
                                "broker_msg=:m WHERE id=:id"
                            ),
                            {"m": f"国金MiniQMT拒单(返回值={oid})", "id": o["id"]},
                        )

            print(f"[{datetime.now().strftime('%H:%M:%S')}] Synced asset=¥{total_asset:,.2f} cash=¥{cash:,.2f} pos={len(positions)} mode={bridge_mode}")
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
