#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Sync portfolio/watch ETFs (e.g. 588000, 562500) into si_etf_code and sm_etf_kline."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _load_dotenv_bom_safe() -> None:
    env_path = ROOT / ".env"
    if not env_path.is_file():
        return
    for raw in env_path.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync portfolio/watch ETF daily klines.")
    parser.add_argument("--codes", default="", help="Comma-separated ETF codes (default: held + 588000,562500).")
    parser.add_argument("--days", type=int, default=90, help="Lookback trading days (default: 90).")
    args = parser.parse_args(argv)

    _load_dotenv_bom_safe()
    from server.common.config import get_mysql_url
    from server.common.engine_factory import create_pooled_engine
    from server.common.etf_kline_sync import sync_portfolio_etf_klines

    codes = [c.strip() for c in args.codes.split(",") if c.strip()] or None
    engine = create_pooled_engine(get_mysql_url(required=True), future=True)
    try:
        res = sync_portfolio_etf_klines(engine, codes=codes, days=args.days)
    finally:
        engine.dispose()
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0 if res.get("total_rows_written", 0) > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
