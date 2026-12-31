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
import uuid
from datetime import datetime
from pathlib import Path

from dotenv import dotenv_values
from sqlalchemy import create_engine

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.engine.gj_live_broker import (
    KEY_CONFIG, _default_config, _kv_get, _kv_set, ack_bridge_order,
    is_live_broker_enabled, sync_from_bigqmt_bridge,
)
from tools.PROBIGA_LIVE_BROKER import _to_qmt_code, account_reference, check_broker_account, execution_rejection


def _mask_account(acc: str) -> str:
    s = str(acc or "").strip()
    return s if len(s) <= 4 else f"{s[:2]}****{s[-4:]}"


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


def _recheck_order(trader, acc, account_id, order, response, source_at, instance, local_armed):
    """Query failures before submission are definite non-executions."""
    try:
        latest = trader.query_stock_asset(acc)
        current_positions = trader.query_stock_positions(acc)
        check_broker_account(account_id, latest, current_positions)
        holdings = [
            {"stock_code": p.stock_code.split(".")[0], "qty": p.volume, "can_use_qty": p.can_use_volume}
            for p in current_positions
        ]
        return execution_rejection(
            order, dict(response, source_at=source_at), account_reference(account_id), instance,
            local_armed and is_live_broker_enabled(), time.time(), latest.total_asset, latest.cash, holdings,
        )
    except Exception:
        return "报送前账户或持仓复核失败，未下单"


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

    account_ref = account_reference(account_id)
    instance = uuid.uuid4().hex
    try:
        while True:
            source_at = time.time()
            try:
                asset = trader.query_stock_asset(acc)
                raw_pos = trader.query_stock_positions(acc)
                check_broker_account(account_id, asset, raw_pos)
            except Exception as exc:
                print(f"[ERROR] MiniQMT账户或持仓查询失败（{type(exc).__name__}），本轮未同步、未领取委托")
                if args.once:
                    return 3
                time.sleep(max(3, int(args.interval)))
                continue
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
            response = sync_from_bigqmt_bridge(
                eng, account_mask=_mask_account(account_id), account_ref=account_ref,
                bridge_instance=instance, source_at=source_at, total_asset=total_asset, cash=cash,
                market_value=mkt_val, frozen_cash=frozen, positions=positions, bridge_mode=bridge_mode,
                bridge_note=f"已连接国金MiniQMT（持仓 {len(positions)} 只 · 可用 ¥{cash:,.0f}）",
            )
            for order in response["queued_orders"]:
                uid = order["order_uid"]
                reason = _recheck_order(trader, acc, account_id, order, response, source_at, instance, local_armed)
                status, broker_id = "BLOCKED", ""
                if not reason:
                    direction = xtconstant.STOCK_BUY if order["side"] == "BUY" else xtconstant.STOCK_SELL
                    try:
                        oid = trader.order_stock(
                            acc, _to_qmt_code(order["stock_code"]), direction, order["quantity"],
                            xtconstant.FIX_PRICE, order["limit_price"], "probiga_semi_auto", uid,
                        )
                        if oid and int(oid) > 0:
                            status, broker_id, reason = "SUBMITTED", str(oid), "已报送国金证券MiniQMT"
                        else:
                            status, reason = "REJECTED", "MiniQMT拒单"
                    except Exception:
                        status, reason = "UNKNOWN", "MiniQMT报送结果未知，须先核对柜台"
                ack_bridge_order(eng, order_uid=uid, status=status, broker_order_id=broker_id,
                                 broker_msg=reason, account_ref=account_ref, bridge_instance=instance)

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
