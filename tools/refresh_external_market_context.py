#!/usr/bin/env python3
"""Fetch and persist one point-in-time external-market snapshot."""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from biz.market_context.external_market import (
    PREMARKET_EXTERNAL_CAPTURE_TIME,
    EXTERNAL_OBSERVATION_SCHEMA,
    external_capture_owner,
    PREMARKET_EXTERNAL_SNAPSHOT_SCHEMA,
    _external_premarket_persisted_proof,
    fetch_external_market_snapshot,
    store_external_market_snapshot,
)
from sqlalchemy import text
from server.common.authoritative_market_clock import (
    PRODUCTION_TIMEZONE, STRATEGY_POOL_PREMARKET_REVISION_TIME,
)
from tools.env_config import create_tool_engine, load_project_env


def _now_shanghai() -> datetime:
    return datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None)


def _capture_premarket_external_snapshot(engine) -> dict:
    started = _now_shanghai()
    session = started.date().isoformat()
    cutoff = datetime.combine(started.date(), STRATEGY_POOL_PREMARKET_REVISION_TIME)
    result = {
        "schema": PREMARKET_EXTERNAL_SNAPSHOT_SCHEMA,
        "status": "FAILED",
        "execution_session_date": session,
        "automatic_real_order_submission": False,
        "real_order_authority": False,
        "canonical_recommendation_writes": False,
    }
    if not PREMARKET_EXTERNAL_CAPTURE_TIME <= started.time() < cutoff.time():
        return {**result, "reason_code": "EXTERNAL_MARKET_CAPTURE_WINDOW_CLOSED"}

    stage = "CALENDAR"
    try:
        with engine.connect() as connection:
            is_open = connection.execute(text(
                "SELECT trade_status FROM si_trade_calendar WHERE trade_date=:session"
            ), {"session": session}).scalar_one_or_none()
        if is_open != 1:
            reason = "EXTERNAL_MARKET_EXCHANGE_CLOSED" if is_open == 0 else "EXTERNAL_MARKET_CALENDAR_UNAVAILABLE"
            return {**result, "reason_code": reason}

        stage = "SOURCE"
        snapshot = None
        last_src_err: Exception | None = None
        for src_try in range(3):
            now_try = started if src_try == 0 else _now_shanghai()
            if now_try >= cutoff:
                break
            try:
                cand_snap = fetch_external_market_snapshot(as_of=now_try)
                if int(cand_snap.get("available_count") or 0) > 0:
                    snapshot = cand_snap
                    break
            except Exception as exc:
                last_src_err = exc
            if src_try < 2 and (_now_shanghai().timestamp() + 5.0) < cutoff.timestamp():
                time.sleep(4.0)
        observed_at = _now_shanghai()
        if not started <= observed_at < cutoff:
            return {**result, "reason_code": "EXTERNAL_MARKET_SOURCE_DEADLINE"}
        if snapshot is None:
            if last_src_err is not None:
                raise last_src_err
            return {**result, "reason_code": "EXTERNAL_MARKET_SOURCE_EMPTY"}
        captured_at = observed_at.replace(microsecond=0)
        snapshot = {**snapshot, "context_date": session, "captured_at": captured_at}

        stage = "STORAGE"
        report = store_external_market_snapshot(engine, snapshot)
        report["source_warnings"] = [str(item)[:300] for item in report["source_warnings"][:20]]
        result["snapshot_id"] = report["snapshot_id"]
        stage = "READBACK"
        digest, missing = _external_premarket_persisted_proof(
            engine, snapshot_id=report["snapshot_id"], captured_at=captured_at,
        )
        stored_at = _now_shanghai()
        if not observed_at <= stored_at <= cutoff:
            return {**result, "reason_code": "EXTERNAL_MARKET_STORAGE_DEADLINE"}
        if missing != report["missing_symbols"]:
            return {**result, "reason_code": "EXTERNAL_MARKET_READBACK_COVERAGE_DIFFERS"}
        return {
            **result, "status": "COMPLETE",
            "captured_at": observed_at.isoformat(),
            "stored_at": stored_at.isoformat(),
            "persisted_sha256": digest,
            "external_market": report,
        }
    except Exception as exc:
        return {**result, "reason_code": f"EXTERNAL_MARKET_{stage}_FAILED", "detail": type(exc).__name__}


def capture_current_observation(engine) -> dict:
    with external_capture_owner(engine):
        snapshot = fetch_external_market_snapshot()
        if int(snapshot.get("available_count") or 0) <= 0:
            raise RuntimeError("EXTERNAL_MARKET_SOURCE_EMPTY")
        observed_at = _now_shanghai().replace(microsecond=0)
        snapshot = {**snapshot, "captured_at": observed_at, "context_date": observed_at.date().isoformat()}
        report = store_external_market_snapshot(engine, snapshot)
        digest, missing = _external_premarket_persisted_proof(
            engine, snapshot_id=report["snapshot_id"], captured_at=observed_at)
        if missing != report["missing_symbols"]:
            raise ValueError("external observation durable coverage differs")
        report.update(
            schema=EXTERNAL_OBSERVATION_SCHEMA,
            persisted_sha256=digest,
            status="COMPLETE" if not missing else ("PARTIAL" if int(report.get("available_count") or 0) > 0 else "FAILED"),
        )
        report["source_warnings"] = [str(item)[:300] for item in report["source_warnings"][:20]]
        return report


_CORE_OBSERVATION_SYMBOLS = frozenset(
    {"nasdaq", "sp500", "dow", "nikkei", "kospi", "hang_seng", "taiwan"}
)


def _observation_exit_code(report: dict) -> int:
    status = str(report.get("status") or "").upper()
    if status == "COMPLETE":
        return 0
    if status == "PARTIAL":
        avail = int(report.get("available_count") or 0)
        missing = {str(s) for s in (report.get("missing_symbols") or [])}
        core_present = len(_CORE_OBSERVATION_SYMBOLS - missing) >= 3
        if avail >= 35 and core_present:
            return 0
    return 3


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--attempts", type=int, default=3)
    parser.add_argument("--retry-delay-seconds", type=float, default=5.0)
    parser.add_argument("--premarket", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if args.premarket and (args.attempts != 1 or not args.json):
        parser.error("premarket requires one attempt and JSON output")
    load_project_env()
    if args.premarket:
        engine = create_tool_engine(
            connect_args={"connect_timeout": 8, "read_timeout": 10, "write_timeout": 10},
        )
        try:
            with external_capture_owner(engine):
                receipt = _capture_premarket_external_snapshot(engine)
        finally:
            engine.dispose()
        print(json.dumps(receipt, ensure_ascii=False, default=str))
        return 0 if receipt["status"] == "COMPLETE" else 2
    engine = create_tool_engine(connect_args={"connect_timeout": 8, "read_timeout": 10, "write_timeout": 10})
    report, errors = None, []
    try:
        for attempt in range(max(1, int(args.attempts))):
            try:
                cand = capture_current_observation(engine)
                if report is None or int(cand.get("available_count") or 0) >= int(report.get("available_count") or 0):
                    report = cand
                if report.get("status") == "COMPLETE":
                    break
            except Exception as exc:
                errors.append(type(exc).__name__+": "+str(exc)[:200])
            if attempt+1 < args.attempts:
                time.sleep(max(0, args.retry_delay_seconds))
    finally:
        engine.dispose()
    if report is None:
        raise RuntimeError("external observation failed: "+"; ".join(errors))
    report["fetch_errors"] = errors
    print(json.dumps(report, ensure_ascii=False, default=str) if args.json else report)
    return _observation_exit_code(report)


if __name__ == "__main__":
    raise SystemExit(main())
