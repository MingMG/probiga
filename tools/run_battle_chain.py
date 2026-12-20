#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CLI entrypoint for the ProBigA Unified Daily Battle Chain.

Usage:
  python tools/run_battle_chain.py --window premarket --push
  python tools/run_battle_chain.py --window auction --push
  python tools/run_battle_chain.py --window intraday --push
  python tools/run_battle_chain.py --window review --push
  python tools/run_battle_chain.py --window weekly --push
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
import json
import os
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

from sqlalchemy import text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

SHANGHAI = ZoneInfo("Asia/Shanghai")


def _is_trading_day(engine, target: date) -> bool:
    try:
        with engine.connect() as conn:
            val = conn.execute(
                text("SELECT trade_status FROM si_trade_calendar WHERE trade_date = :d LIMIT 1"),
                {"d": target.isoformat()},
            ).scalar()
        if val is not None:
            return int(val) == 1
    except Exception:
        pass
    return target.weekday() < 5


def _is_last_trading_day_of_week(engine, target: date) -> bool:
    if not _is_trading_day(engine, target):
        return False
    # True on Friday, or if no later day in the same ISO week is a trading day.
    cur = target + timedelta(days=1)
    while cur.isocalendar()[:2] == target.isocalendar()[:2]:
        if _is_trading_day(engine, cur):
            return False
        cur += timedelta(days=1)
    return True


def should_skip_scheduled_run(engine, window: str, *, today: date | None = None) -> str | None:
    """Return skip reason on non-trading days or non-Friday weekly slots."""
    day = today or datetime.now(SHANGHAI).date()
    if window == "weekly":
        if not _is_last_trading_day_of_week(engine, day):
            return f"not_weekly_close_day:{day.isoformat()}"
        return None
    if not _is_trading_day(engine, day):
        return f"non_trading_day:{day.isoformat()}"
    return None


def _load_dotenv_bom_safe() -> None:
    env_path = ROOT / ".env"
    if not env_path.is_file():
        return
    try:
        for raw in env_path.read_text(encoding="utf-8-sig").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
    except OSError:
        pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run ProBigA Unified Daily Battle Chain.")
    parser.add_argument(
        "--window",
        required=True,
        choices=("premarket", "auction", "intraday", "review", "weekly"),
    )
    parser.add_argument("--trade-date", default=None)
    parser.add_argument("--push", action="store_true", help="Deliver to Enterprise WeChat.")
    parser.add_argument("--force", action="store_true", help="Force recompute truth and pools.")
    parser.add_argument("--json", action="store_true", help="Print JSON summary.")
    args = parser.parse_args(argv)

    _load_dotenv_bom_safe()
    from server.common.battle_chain_delivery import dispatch_battle_chain
    from server.common.config import get_mysql_url
    from server.common.engine_factory import create_pooled_engine

    engine = create_pooled_engine(get_mysql_url(required=True), future=True)
    try:
        if not args.force and not args.trade_date:
            skip_reason = should_skip_scheduled_run(engine, args.window)
            if skip_reason:
                out = {"status": "SKIPPED", "window": args.window, "reason": skip_reason}
                print(json.dumps(out, ensure_ascii=False))
                return 0
        res = dispatch_battle_chain(
            engine,
            args.window,
            trade_date=args.trade_date,
            push=bool(args.push),
            force_refresh=bool(args.force),
        )
    finally:
        engine.dispose()

    if args.json:
        summary = {k: v for k, v in res.items() if k not in {"market_truth", "event_stream", "action_pool", "scorecard"}}
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    else:
        print(res.get("markdown") or json.dumps(res, ensure_ascii=False))
    return 0 if res.get("status") == "OK" else 2


if __name__ == "__main__":
    raise SystemExit(main())
