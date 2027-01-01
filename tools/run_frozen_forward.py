"""Register or advance the frozen simulation. No broker or live order path."""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import sys
import threading

from sqlalchemy import text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.env_config import load_project_env
from server.common.batch_db import create_batch_engine
from server.engine import frozen_ledger as ledger


def run(engine, archive=None):
    with engine.connect() as lock:
        if lock.execute(text("SELECT GET_LOCK(:key, 1)"), dict(key=ledger.KEY)).scalar() != 1:
            raise RuntimeError("冻结组合已有结算任务，请等待本轮结束")
        try:
            if archive:
                return ledger.register(engine, archive)
            return ledger.advance(engine, datetime.now(ledger.CN))
        finally:
            lock.execute(text("SELECT RELEASE_LOCK(:key)"), dict(key=ledger.KEY))


def timeout():
    print("FAILED 冻结模拟账结算超时，保留上次完整断点", flush=True)
    os._exit(124)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--register", metavar="FROZEN_INDUSTRY_CSV")
    group.add_argument("--settle", action="store_true")
    args = parser.parse_args()
    timer = threading.Timer(160, timeout)
    timer.daemon = True
    timer.start()
    load_project_env()
    engine = create_batch_engine(pool_timeout=5, connect_args=dict(connect_timeout=5, read_timeout=20, write_timeout=10))
    try:
        result = run(engine, args.register)
        print(json.dumps(result, ensure_ascii=False))
        if result.get("status") == "BLOCKED":
            raise SystemExit(2)
    finally:
        timer.cancel()
        engine.dispose()


if __name__ == "__main__":
    main()
