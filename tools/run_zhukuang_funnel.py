#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Standalone daily runner for 竹筐盲选复盘 & 30-day paper scorecard tracking.

Strictly independent from the 4-lane battle chain and general 18:15 review.
NO WeCom push is sent during the 30-trading-day paper observation window.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from typing import Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

SHANGHAI = ZoneInfo("Asia/Shanghai")


def _load_dotenv_bom_safe() -> None:
    for path in (ROOT / ".env", ROOT.parent / "ProBigA" / ".env"):
        if not path.is_file():
            continue
        for raw in path.read_text(encoding="utf-8-sig").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in {"'", '"'}:
                v = v[1:-1]
            if k:
                os.environ.setdefault(k, v)
        return


def _is_trading_day(engine, target_date: str) -> bool:
    try:
        with engine.connect() as conn:
            val = conn.execute(
                text("SELECT is_open FROM si_trade_calendar WHERE trade_date = :d LIMIT 1"),
                {"d": target_date},
            ).scalar()
        if val is not None:
            return bool(int(val))
    except Exception:
        pass
    dt = datetime.strptime(target_date, "%Y-%m-%d")
    return dt.weekday() < 5


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run standalone daily Zhukuang funnel & paper scorecard (no WeCom push).")
    parser.add_argument("--trade-date", default=None, help="Explicit YYYY-MM-DD trade date (default: latest kline date).")
    parser.add_argument("--force", action="store_true", help="Bypass trading-day calendar guard.")
    parser.add_argument("--json", action="store_true", help="Emit JSON summary to stdout.")
    args = parser.parse_args(argv)

    _load_dotenv_bom_safe()
    from server.common.config import get_mysql_url
    from server.common.engine_factory import create_pooled_engine
    from server.engine.zhukuang_funnel import (
        run_daily_zhukuang_funnel,
        update_zhukuang_paper_scorecard,
    )

    today_str = datetime.now(SHANGHAI).strftime("%Y-%m-%d")
    engine = create_pooled_engine(get_mysql_url(required=True), future=True)
    try:
        if not args.trade_date and not args.force and not _is_trading_day(engine, today_str):
            out = {
                "status": "SKIPPED_NON_TRADING_DAY",
                "today": today_str,
                "wecom_push_enabled": False,
            }
            if args.json:
                print(json.dumps(out, ensure_ascii=False))
            else:
                print(f"[zhukuang] Skipped non-trading day {today_str}")
            return 0

        daily = run_daily_zhukuang_funnel(engine, trade_date=args.trade_date, persist=True)
        scorecard = update_zhukuang_paper_scorecard(engine, as_of_date=daily["trade_date"], persist=True)
        summary = {
            "status": "COMPLETE",
            "mode": "PAPER_TRACKING_ONLY",
            "wecom_push_enabled": False,
            "trade_date": daily["trade_date"],
            "cold_pool_size": daily["cold_pool_size"],
            "market_light": daily["market_gate"]["light"],
            "backup_count": len(daily["backup"]),
            "focus_count": len(daily["focus"]),
            "resonance_mainline_count": daily["resonance"]["mainline_resonance_count"],
            "tracked_days": scorecard["tracked_days"],
            "target_days": scorecard["target_days"],
            "fillable_signals": scorecard["fillable_signals"],
        }
        if args.json:
            print(json.dumps(summary, ensure_ascii=False))
        else:
            print(
                f"[zhukuang] {summary['trade_date']} light={summary['market_light']} "
                f"backup={summary['backup_count']} focus={summary['focus_count']} "
                f"tracked={summary['tracked_days']}/{summary['target_days']} (no WeCom push)"
            )
        return 0
    finally:
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
