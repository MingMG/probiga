"""Register or advance the 2027 8-arm Plan B forward-test paper matrix. No broker or live order path."""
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
from server.engine import planb_forward_matrix as matrix


def run(engine, register: bool = False):
    with engine.connect() as lock:
        if lock.execute(text("SELECT GET_LOCK(:key, 1)"), {"key": matrix.KEY}).scalar() != 1:
            raise RuntimeError("前瞻矩阵已有结算任务，请等待本轮结束")
        try:
            if register:
                return matrix.register(engine)
            return matrix.advance(engine, datetime.now(matrix.CN))
        finally:
            lock.execute(text("SELECT RELEASE_LOCK(:key)"), {"key": matrix.KEY})


def _timeout():
    print("FAILED 2027前瞻矩阵结算超时，保留上次完整断点", flush=True)
    os._exit(124)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--register", action="store_true")
    group.add_argument("--settle", action="store_true")
    args = parser.parse_args()
    timer = threading.Timer(160, _timeout)
    timer.daemon = True
    timer.start()
    load_project_env()
    engine = create_batch_engine(
        pool_timeout=5, connect_args={"connect_timeout": 5, "read_timeout": 20, "write_timeout": 10}
    )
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
