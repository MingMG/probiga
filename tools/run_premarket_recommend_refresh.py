#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""08:30 Premarket refresh for the main recommended pool (strictly <= 08:30 cutoff)."""
from __future__ import annotations

import argparse
from datetime import date, datetime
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="08:30 主推荐池盘前刷新（严格截止08:30）")
    parser.add_argument("--execution-date", default="", help="执行交易日 YYYY-MM-DD，默认当天")
    parser.add_argument("--cutoff", default="08:30:00", help="数据截止时间 HH:MM:SS，默认 08:30:00")
    parser.add_argument("--force", action="store_true", help="非交易日也强制运行")
    parser.add_argument("--dry-run", action="store_true", help="只计算不落盘")
    parser.add_argument("--json", action="store_true", help="输出 JSON 摘要")
    args = parser.parse_args(argv)

    _load_dotenv_bom_safe()
    from biz.analysis.premarket_recommend_refresh import refresh_premarket_recommend_pool
    from server.common.batch_db import create_batch_engine

    today = date.fromisoformat(args.execution_date[:10]) if args.execution_date else datetime.now(SHANGHAI).date()
    engine = create_batch_engine()
    try:
        if not args.force and not _is_trading_day(engine, today):
            out = {"status": "SKIPPED", "reason": f"non_trading_day:{today.isoformat()}"}
            print(json.dumps(out, ensure_ascii=False))
            return 0
        res = refresh_premarket_recommend_pool(
            engine,
            execution_date=today.isoformat(),
            cutoff_time=args.cutoff,
            persist=not args.dry_run,
        )
    finally:
        engine.dispose()

    summary = {
        "status": res.get("status"),
        "edition": res.get("edition"),
        "trade_date": res.get("trade_date"),
        "execution_date": res.get("execution_date"),
        "data_cutoff_at": res.get("data_cutoff_at"),
        "action_policy": res.get("action_policy"),
        "premarket_context": res.get("premarket_context"),
        "reason": res.get("reason", ""),
    }
    print(json.dumps(summary if args.json else res, ensure_ascii=False, indent=2, default=str))
    return 0 if res.get("status") == "OK" else 2


if __name__ == "__main__":
    raise SystemExit(main())
