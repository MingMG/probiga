# -*- coding: utf-8 -*-
"""Solo-Trader All-in-One A-Share Cockpit Engine (read-only advisory + WeCom alert).

Strictly consumes the SINGLE unified selection chain (``market_truth`` +
``strategy_four_lanes`` via ``load_unified_battle_bundle``) — never runs a separate
stock-selection or sentiment engine — and persists its rendered payload into
``st_strategy_center_config._solo_cockpit_cache`` (<50ms cached, <1s cold).
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping

import numpy as np
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from server.engine.solo_risk_guard import (
    _PAPER_SCHEMA,
    compute_atr_sizing,
    evaluate_account_drawdown_governor,
    evaluate_external_market_gate,
    evaluate_premarket_health,
    evaluate_sector_crowding,
    get_shadow_and_deviation_summary,
    screen_landmines,
)
from server.engine.verified_strategy import (
    SELECTION_RULE_VERSION,
    S4_HARD_STOP_PCT,
    S4_PARTIAL_TP_PCT,
)

_CACHE_TTL = 1800.0
_DB_CACHE_KEY = "_solo_cockpit_cache"
_CACHE_LOCK = threading.Lock()
# Maps cache_key -> (monotonic_ts, db_source_version, payload) so multi-worker caches never serve stale DB state
_CACHE: dict[str, tuple[float, str, dict[str, Any]]] = {}
_REFRESHING: set[str] = set()
_LOG = logging.getLogger(__name__)


def _db_cache_read(engine, cache_key: str, *, expected_version: str = "") -> tuple[float, dict[str, Any]] | None:
    try:
        from server.engine.gj_live_broker import _kv_get
        with engine.connect() as conn:
            blob = _kv_get(conn, _DB_CACHE_KEY, None)
        if not isinstance(blob, dict) or not isinstance(blob.get("payload"), dict):
            return None
        blob_ver = str(blob.get("source_version") or "")
        if expected_version and blob_ver != expected_version:
            return None
        payload = blob["payload"]
        blob_key = str(blob.get("cache_key") or "")
        payload_td = str(payload.get("trade_date") or "")[:10]
        if blob_key == cache_key or (cache_key != "__LATEST__" and payload_td == cache_key):
            return float(blob.get("ts") or 0.0), payload
    except Exception as exc:
        _LOG.warning("solo_cockpit db cache read failed: %s", exc)
    return None


def _db_cache_write(engine, cache_key: str, payload: dict[str, Any], *, source_version: str = "") -> None:
    if cache_key != "__LATEST__":
        return
    try:
        from server.engine.gj_live_broker import _kv_set
        with engine.begin() as conn:
            _kv_set(
                conn,
                _DB_CACHE_KEY,
                {"cache_key": cache_key, "ts": time.time(), "source_version": source_version, "payload": payload},
                updated_by="solo_cache",
            )
    except Exception as exc:
        _LOG.warning("solo_cockpit db cache write failed: %s", exc)


def invalidate_solo_cockpit_cache(engine=None) -> None:
    """Clear in-process and optional DB cockpit cache immediately after portfolio changes."""
    with _CACHE_LOCK:
        _CACHE.clear()
    if engine is not None:
        try:
            from server.engine.gj_live_broker import _kv_set
            with engine.begin() as conn:
                _kv_set(conn, _DB_CACHE_KEY, {}, updated_by="solo_cache_invalidate")
        except Exception as exc:
            _LOG.debug("solo_cockpit db cache invalidate skipped: %s", exc)


_REPORT_ERRORS = (ValueError, KeyError, TypeError, AttributeError, OSError, RuntimeError, OverflowError)


def _report_bytes(path: Path, *, limit: int) -> bytes:
    if path.resolve(strict=True) != path or not path.is_file():
        raise ValueError("invalid report path")
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("report exceeds size limit")
    return raw


def _review_status(folder, digest, cutoff):
    try:
        # A receipt includes replay evidence plus the prompts and responses of all four reviews.
        receipt = json.loads(_report_bytes(folder / "review" / "receipt.json", limit=4 << 20))
        seen = datetime.fromisoformat(receipt["last_progress_at"])
        if seen > cutoff:
            return "NOT_STARTED"
        if receipt["input_sha256"] != digest or receipt["status"] not in ("COMPLETE", "RUNNING", "FAILED", "BLOCKED"):
            return "BLOCKED"
        if receipt["status"] == "COMPLETE":
            for name in ("blind_codex", "blind_gemini", "cross_codex", "cross_gemini"):
                unit = receipt["units"][name]
                if (unit["status"] != "COMPLETE" or json.loads(unit["raw"]) != unit["answer"]
                        or hashlib.sha256(unit["raw"].encode()).hexdigest() != unit["provider"]["raw_sha256"]):
                    return "BLOCKED"
        return receipt["status"]
    except FileNotFoundError:
        return "NOT_STARTED"
    except _REPORT_ERRORS:
        return "BLOCKED"


_TOP3_FIELDS = ("h1_trades", "h1_return_pct", "h2_trades", "h2_return_pct",
                "top3_count", "top3_pnl_cny", "ex_top3_pct")
_HALF_FIELDS = tuple(f"{half}_{key}" for half in ("h1", "h2")
                     for key in ("start_equity", "top3_count", "top3_pnl_cny", "ex_top3_pct"))


def _profit_diagnostics(source, row):
    """Validate only aggregate metrics. Neither orders nor omission reasons leave the job."""
    has_halves = "cross_half_position" in source or any(k in source for k in _HALF_FIELDS)
    if not has_halves and not any(k in source for k in _TOP3_FIELDS):
        return {}
    metrics = {k: source[k] for k in (_TOP3_FIELDS + _HALF_FIELDS if has_halves else _TOP3_FIELDS)}
    for k, value in metrics.items():
        if value is None:
            continue
        if k.endswith(("_trades", "_count")):
            if type(value) is not int or not 0 <= value <= row["trades"]:
                raise ValueError("invalid profit diagnostic count")
        elif type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError("invalid profit diagnostic metric")
    n1, h1, n2, h2, count, amount, remainder = (metrics[k] for k in _TOP3_FIELDS)
    if ((not row["missing"] and n1 is not None and n2 is not None and n1 + n2 != row["trades"])
            or (h1 is not None and not n1) or (h2 is not None and not n2)):
        raise ValueError("invalid half-year trades")
    if h1 is not None and h2 is not None:
        # The halves are contiguous parts of one account. Each percentage was rounded once.
        tolerance = 1e-6 * (2 + abs(h1) / 100 + abs(h2) / 100)
        if row["return_pct"] is None or abs(h1 + h2 + h1*h2/100 - row["return_pct"]) > tolerance:
            raise ValueError("inconsistent half-year returns")
    best = row.get("best_pnl_cny")
    if count is not None and (count > 3 or best is None or (best > 0) != bool(count)):
        raise ValueError("invalid top three profit count")
    if count == 3:
        if (amount is None or remainder is None or not best < amount <= 3 * best + 1e-6
                or abs(row["return_pct"] - amount / 500 - remainder) > 1.1e-6):
            raise ValueError("inconsistent top three profit contribution")
    elif amount is not None or remainder is not None:
        raise ValueError("insufficient winning trades")
    if has_halves:
        crossing = source["cross_half_position"]
        if type(crossing) is not bool:
            raise ValueError("invalid cross-half position")
        metrics["cross_half_position"] = crossing
        for half, trades, gain in (("h1", n1, h1), ("h2", n2, h2)):
            equity = metrics[half + "_start_equity"]
            winners = metrics[half + "_top3_count"]
            profit = metrics[half + "_top3_pnl_cny"]
            rest = metrics[half + "_ex_top3_pct"]
            if equity is not None:
                expected = 50000 if half == "h1" else (50000 + h1 * 500 if h1 is not None else None)
                if equity <= 0 or (expected is not None and abs(expected - equity) > .005):
                    raise ValueError("invalid half-year starting balance")
            if winners is not None and (crossing or best is None or equity is None
                                        or winners > min(3, trades or 0)):
                raise ValueError("invalid half-year winner count")
            if winners != 3 and profit is None and rest is None:
                continue
            if (winners != 3 or gain is None
                    or amount is None or profit is None or rest is None or not 0 < profit <= amount
                    or abs(gain - profit * 100 / equity - rest) > 1.1e-6):
                raise ValueError("invalid half-year profit contribution")
    return metrics


def _report_rows(rows, expanded=False, *, policy_snapshot=None, expected_pairs=None):
    from server.engine.causal_replay import _STRATEGIES
    allowed = set(_STRATEGIES)
    if expanded:
        from server.engine.selection_study import policies
        known = policies()
        snapshot = known if policy_snapshot is None else policy_snapshot
        if (not isinstance(snapshot, dict) or not snapshot or not snapshot.keys() <= known.keys()
                or any(not isinstance(rule, dict) for rule in snapshot.values())):
            raise ValueError("unknown research policy")
        # A completed report binds the policy set at execution time. New
        # hypotheses must not create new required rows in older receipts.
        allowed.update(snapshot)

    result, seen = [], set()
    for source in rows:
        key = (source["strategy"], source["cost_bps"])
        if (key[0] not in allowed or type(key[1]) is not int or key[1] not in (25, 50, 100)
                or key in seen):
            raise ValueError("unknown scenario")
        seen.add(key)
        row = dict(strategy=key[0], cost_bps=key[1])
        if expanded:
            n, total = source["eligible_days"], source["decision_days"]
            if type(n) is not int or type(total) is not int or not 0 <= n <= total <= 366:
                raise ValueError("invalid coverage days")
            row.update(eligible_days=n, decision_days=total)
        for k in ("trades", "open_positions", "missing"):
            if type(source[k]) is not int or source[k] < 0:
                raise ValueError("invalid count")
            row[k] = source[k]
        for k in ("return_pct", "max_drawdown_pct", "best_pnl_cny", "ex_best_pct"):
            n = source.get(k) if k in ("best_pnl_cny", "ex_best_pct") else source[k]
            if n is not None and (type(n) not in (int, float) or not math.isfinite(n)):
                raise ValueError("invalid metric")
            row[k] = None if row["missing"] or not row["trades"] else n
        best, remainder = row["best_pnl_cny"], row["ex_best_pct"]
        if (row["open_positions"] or row["return_pct"] is None or row["max_drawdown_pct"] is None
                or best is None or remainder is None):
            row["best_pnl_cny"] = row["ex_best_pct"] = None
        # The two percentage values can each be rounded to six decimal places.
        elif best < 0 or abs(row["return_pct"] - 100 * best / 50_000 - remainder) > 1.1e-6:
            raise ValueError("inconsistent profit contribution")
        row.update(_profit_diagnostics(source, row))
        result.append(row)
    if expected_pairs is None:
        expected_pairs = {(name,cost) for name in allowed for cost in (25,50,100)}
    if seen != expected_pairs:
        raise ValueError("incomplete scenario grid")
    return result


def _stress_tests(report, summary):
    """A historical numerical screen only, shared by the cockpit and both reviewers."""
    if report.get("excluded_buy_prefixes") != ["688"] or "history_from" not in report["request"]:
        return {}
    snapshot = report["policies"]
    names = {r["strategy"] for r in summary if r["cost_bps"] in (50,100) and (r["ex_best_pct"] or 0) > 0}
    single = _report_rows(report["without_winner_summary"], True, policy_snapshot=snapshot,
                          expected_pairs={(name,cost) for name in names for cost in (50,100)})
    result = {"without_winner_summary": [
        {k:v for k,v in r.items() if k not in ("best_pnl_cny", "ex_best_pct", *_TOP3_FIELDS,
                                              *_HALF_FIELDS, "cross_half_position")} for r in single]}
    if "without_top3_summary" not in report and not any("top3_count" in r for r in summary):
        return result  # Archived reports are bound to their original, single-omission test.
    full = {r["strategy"]:r for r in summary if r["cost_bps"] == 100}
    if (report["request"]["capital"] != 50_000 or not full
            or any("top3_count" not in r for r in full.values())):
        raise ValueError("incomplete stress inputs")
    def omissions(field, targets, order_count):
        raw = report[field]
        reruns = _report_rows(raw, True, policy_snapshot=snapshot, expected_pairs=targets)
        by_name = {r["strategy"]:r for r in raw}
        for row in reruns:
            name = row["strategy"]
            source = by_name[name]
            counts = {k:source[k] for k in ("omitted_count","blocked_count","unreached_count")}
            if (any(type(n) is not int or n < 0 for n in counts.values())
                    or not counts["omitted_count"] or sum(counts.values()) != order_count
                    or (counts["unreached_count"] and not row["missing"])
                    or any(row[k] != full[name][k] for k in ("eligible_days", "decision_days"))
                    or ("cross_half_position" in row) != ("cross_half_position" in full[name])):
                raise ValueError("invalid omission accounting")
            row.update(counts)
        result[field] = reruns
        return {r["strategy"]:r for r in reruns}

    def known(row):
        # Contribution is emitted only for an audited, flat book. The report's
        # global checks also include unrelated strategies and cost levels.
        return (row and row["trades"] and not row["open_positions"] and not row["missing"]
                and row["return_pct"] is not None and row["max_drawdown_pct"] is not None
                and row["best_pnl_cny"] is not None
                and 0 <= row["max_drawdown_pct"] <= 100 and row["eligible_days"])

    def screen(row, rerun, *, halves=False):
        if not known(row) or (rerun and (rerun["missing"] or rerun["open_positions"])):
            return "UNKNOWN"
        # Missing a third winner cannot erase an observed loss or drawdown.
        returns = [row["return_pct"], row["h1_return_pct"], row["h2_return_pct"]]
        returns.extend([row["h1_ex_top3_pct"], row["h2_ex_top3_pct"]] if halves else [row["ex_top3_pct"]])
        if row["max_drawdown_pct"] > 10 or any(value is not None and value <= 0 for value in returns):
            return "FAIL"
        if None in returns or not known(rerun):
            return "UNKNOWN"
        if rerun["return_pct"] <= 0 or rerun["max_drawdown_pct"] > 10:
            return "FAIL"
        if halves:
            replayed = (rerun["h1_return_pct"], rerun["h2_return_pct"])
            if any(value is not None and value <= 0 for value in replayed):
                return "FAIL"
            if rerun["cross_half_position"] or None in replayed:
                return "UNKNOWN"
        return "PASS"

    targets = {(name,100) for name,r in full.items() if r["top3_count"] == 3
               and (r["ex_top3_pct"] > 0 or name == "C_TIME")}
    dynamic = omissions("without_top3_summary", targets, 3)
    result["stress_100"] = {name:screen(r, dynamic.get(name)) for name,r in full.items()}
    if "without_half_top3_summary" in report or any("cross_half_position" in r for r in full.values()):
        controls = ("CT_GREEN", "CT_TAKE", "C_TIME")
        scope = report.get("half_top3_scope")
        if scope not in (None, "ALL_ELIGIBLE") or (scope is None and "PB_SPACE" in snapshot):
            raise ValueError("invalid half-year omission scope")
        targets = {(name,100) for name,r in full.items()
                   if r["h1_ex_top3_pct"] is not None and r["h2_ex_top3_pct"] is not None
                   and (scope == "ALL_ELIGIBLE" or name in controls or min(r["h1_ex_top3_pct"], r["h2_ex_top3_pct"]) > 0)}
        six = omissions("without_half_top3_summary", targets, 6)
        result["half_stress_100"] = {name:screen(r, six.get(name), halves=True) for name,r in full.items()}
    return result


def _replay_scorecard(engine, requested_date=None):
    """Read the last completed job available at the requested time, without loading books or quotes."""
    try:
        now = datetime.now(timezone(timedelta(hours=8)))
        cutoff = min(now, datetime.combine(date.fromisoformat(requested_date) + timedelta(days=1),
                                           datetime.min.time(), now.tzinfo)) if requested_date else now
        with engine.connect() as conn:
            job = conn.execute(text("""
                SELECT /*+ MAX_EXECUTION_TIME(1500) */ job_id,result_ref FROM st_job_v2
                WHERE job_type='CAUSAL_REPLAY' AND status='COMPLETED' AND finished_at < :until
                ORDER BY finished_at DESC, job_id DESC LIMIT 1
            """), {"until": cutoff.replace(tzinfo=None)}).first()
        if not job:
            return {"status": "NOT_STARTED"}
        root = Path(os.environ["PROBIGA_JOB_LOG_ROOT"])
        if not root.is_absolute() or not re.fullmatch("[0-9a-f]{32}", job.job_id):
            raise ValueError("bad job location")
        folder = root.resolve(strict=True) / "causal-research" / job.job_id
        raw = _report_bytes(folder / "replay.json", limit=2 << 20)
        if hashlib.sha256(raw).hexdigest() != job.result_ref:
            raise ValueError("report digest mismatch")
        report = json.loads(raw)
        request = report["request"]
        dates = [date.fromisoformat(d) for d in report["dates"]]
        if (report["mode"] != "HISTORICAL_REPLAY" or request["capital"] != 50000
                or hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()[:32] != job.job_id
                or not dates or sorted(set(dates)) != dates or dates[-1] != date.fromisoformat(request["end"])
                or dates[-1] >= cutoff.date()):
            raise ValueError("report identity mismatch")
        checks = {k: report["checks"][k] for k in ("cash", "positions", "causality", "coverage", "out_of_sample")}
        if any(type(v) is not bool for v in checks.values()):
            raise ValueError("bad checks")
        expanded = "history_from" in request
        snapshot = report.get("policies", {})
        if not isinstance(snapshot, dict) or bool(snapshot) != expanded:
            raise ValueError("policy snapshot does not match report type")

        def rows(field):
            return _report_rows(report[field], expanded, policy_snapshot=snapshot)

        card = dict(status="COMPLETE", mode="HISTORICAL_REPLAY", checks=checks, funding_eligible=False,
                    performance_conclusion="UNKNOWN", real_order_authority=False,
                    period=f"{dates[0]} ~ {dates[-1]}", trading_days=len(dates),
                    summary=rows("summary"), review_status=_review_status(folder, job.result_ref, cutoff))
        if report.get("excluded_buy_prefixes") == ["688"]:
            card["excluded_buy_prefixes"] = ["688"]
            card.update(_stress_tests(report, card["summary"]))
        if len(dates) > 40:
            card.update(recent_summary=rows("recent_summary"), recent_period=f"{dates[-40]} ~ {dates[-1]}")
        for field in ("first40_summary", "middle40_summary"):
            if field in report:
                rows(field)
        return card
    except _REPORT_ERRORS + (SQLAlchemyError,) as exc:
        _LOG.warning("replay scorecard unavailable (%s)", type(exc).__name__)
        return {"status": "BLOCKED"}


def _load_ai_theme_radar(engine, trade_date: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Load top AI news catalyst themes from research_radar for cross-linkage (non-blocking)."""
    try:
        from biz.research_radar.radar import build_research_radar

        radar = build_research_radar(engine, trade_date or None) or {}
        raw_themes = list(radar.get("themes") or [])
        top_themes: list[dict[str, Any]] = []
        for t in raw_themes:
            if not t.get("active") and str(t.get("rank_tier") or "") not in ("S", "A"):
                continue
            top_themes.append({
                "rank": t.get("rank"),
                "id": str(t.get("id") or ""),
                "name": str(t.get("name") or ""),
                "category": str(t.get("category") or ""),
                "rank_tier": str(t.get("rank_tier") or "观察"),
                "score": t.get("score"),
                "status": str(t.get("status") or ""),
                "keywords": list(t.get("keywords") or []),
                "stock_codes": {
                    str(s.get("code") or "").split(".")[0].zfill(6)
                    for s in (t.get("stocks") or [])
                    if s and s.get("code")
                },
            })
        return top_themes, raw_themes
    except Exception:
        return [], []


def _match_stock_ai_themes(
    stock_code: str,
    stock_name: str,
    industry: str,
    themes: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    code = str(stock_code or "").split(".")[0].zfill(6)
    hay = f"{stock_name or ''} {industry or ''}".lower()
    matched: list[dict[str, Any]] = []
    for t in themes:
        hit = code in (t.get("stock_codes") or set())
        if not hit and hay.strip():
            for kw in (t.get("keywords") or []):
                k = str(kw or "").strip().lower()
                if len(k) >= 2 and k in hay:
                    hit = True
                    break
        if hit:
            matched.append({
                "name": t.get("name") or "",
                "rank_tier": t.get("rank_tier") or "A",
                "score": t.get("score"),
            })
            if len(matched) >= 2:
                break
    return matched


def _safe_float(v: Any, nd: int = 2) -> float | None:
    try:
        f = float(v)
        if np.isnan(f) or np.isinf(f):
            return None
        return round(f, nd)
    except (TypeError, ValueError):
        return None


def _resolve_date(conn, requested_date: str | None) -> str | None:
    req = str(requested_date or "").strip()[:10]
    if req:
        try:
            date.fromisoformat(req)
        except ValueError:
            req = ""
    if req:
        val = conn.execute(
            text(
                "SELECT trade_date FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date <= :d "
                "ORDER BY trade_date DESC LIMIT 1"
            ),
            {"d": req},
        ).scalar()
    else:
        val = conn.execute(
            text(
                "SELECT trade_date FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 "
                "ORDER BY trade_date DESC LIMIT 1"
            )
        ).scalar()
    return str(val)[:10] if val is not None else None


def diagnose_holding_bar(
    *,
    close: float,
    open_px: float,
    high: float,
    change_pct: float,
    ma5: float | None,
    ma20: float | None,
    vol_ratio_5d: float | None,
    turnover_ratio: float | None,
    boards_6d: int = 0,
) -> dict[str, Any]:
    """Classify a holding into actionable Zhukuang/Yeren/Champion risk states."""
    intraday_pullback = ((close / high - 1.0) * 100.0) if high > 0 else 0.0
    open_to_close = ((close / open_px - 1.0) * 100.0) if open_px > 0 else 0.0
    is_limit_up = change_pct >= 9.5

    alerts: list[str] = []
    if open_px > 0 and open_to_close <= -3.0:
        alerts.append(f"高开低走({open_to_close:+.1f}%)")
    if intraday_pullback <= -3.5 and not is_limit_up:
        alerts.append(f"冲高回落({intraday_pullback:+.1f}%)")
    if vol_ratio_5d is not None and vol_ratio_5d >= 2.5 and -2.0 <= change_pct <= 3.5:
        alerts.append(f"放量滞涨(量比{vol_ratio_5d:.1f}x)")

    if is_limit_up:
        state = "HOLD_ACCELERATE"
        label = "主升加速 · 锁仓"
        severity = "safe"
        action = "连板封死继续锁仓不乱做T；次日不板或炸板回封无力果断兑现。"
    elif alerts:
        state = "WARN_REDUCE_T0"
        label = "⚠️ " + " / ".join(alerts[:2])
        severity = "danger"
        stop_ref = ma5 or (close * 0.96)
        action = f"短线抛压明显，次日反抽无力先减仓/做T防越套越深；硬防守 {stop_ref:.2f}。"
    elif ma20 is not None and close < ma20 * 0.995:
        state = "RISK_DEAD_HOLD"
        label = "🔴 破位死扛风险"
        severity = "danger"
        action = f"已跌破20日趋势线({ma20:.2f})，严禁补仓摊平；反抽站不回 {ma20:.2f} 果断止损。"
    elif ma20 is not None and close >= ma20 and (vol_ratio_5d is None or vol_ratio_5d <= 0.95):
        state = "HOLD_HEALTHY"
        label = "🟢 拿得住（缩量健康）"
        severity = "safe"
        action = f"缩量整理未破20日线({ma20:.2f})，按筐哥纪律拿住不动、别乱做T，跌破 {ma20:.2f} 再切。"
    elif ma5 is not None and close < ma5:
        state = "WATCH_EDGE"
        label = "🟡 临界防守边缘"
        severity = "warning"
        stop_ref = ma20 or (close * 0.96)
        action = f"微破5日线({ma5:.2f})，站回5日线可留，放量跌破 {stop_ref:.2f} 果断减仓。"
    else:
        state = "HOLD_NORMAL"
        label = "🟢 趋势正常"
        severity = "safe"
        stop_ref = ma5 or ma20 or (close * 0.95)
        action = f"沿均线正常持有，防守位 {stop_ref:.2f}。"

    return {
        "state": state,
        "label": label,
        "severity": severity,
        "alerts": alerts,
        "intraday_pullback_pct": round(intraday_pullback, 2),
        "open_to_close_pct": round(open_to_close, 2),
        "action": action,
    }


def evaluate_auction_light(
    *,
    track: str,
    prev_close: float,
    live_open: float | None,
    live_price: float | None,
    is_same_day_live: bool,
    verified: bool = False,
    requires_market_open_up_pct: float | None = None,
    max_market_open_up_pct: float | None = None,
    market_open_up_pct: float | None = None,
    gap_up_skip_pct: float | None = None,
    gap_down_skip_pct: float | None = None,
    is_20cm: bool = False,
) -> dict[str, str]:
    """Compute 09:26 auction / intraday traffic light for a candidate."""
    if not is_same_day_live or not live_open or prev_close <= 0:
        return {"code": "STANDBY", "label": "⚪ 待次日09:26竞价", "tone": "neutral"}
    gap = (live_open / prev_close - 1.0) * 100.0
    if verified:
        if requires_market_open_up_pct and market_open_up_pct is None:
            return {"code": "STANDBY", "label": "⚪ 待09:26全市场红开确认", "tone": "neutral"}
        from server.engine.verified_strategy import (
            GAP_DOWN_SKIP_PCT,
            GAP_UP_SKIP_PCT,
            auction_gate as verified_auction_gate,
        )

        lim_gap = 19.7 if is_20cm else 9.7
        st, note = verified_auction_gate(
            gap,
            at_limit=gap >= lim_gap,
            requires_market_open_up_pct=requires_market_open_up_pct,
            max_market_open_up_pct=max_market_open_up_pct,
            market_open_up_pct=market_open_up_pct,
            gap_up_skip_pct=float(gap_up_skip_pct) if gap_up_skip_pct is not None else GAP_UP_SKIP_PCT,
            gap_down_skip_pct=float(gap_down_skip_pct) if gap_down_skip_pct is not None else GAP_DOWN_SKIP_PCT,
        )
        if st == "EXECUTABLE":
            return {"code": "GREEN", "label": note, "tone": "safe"}
        return {"code": "RED", "label": f"🔴 {note}", "tone": "danger"}
    if track == "DRAGON":
        if 1.5 <= gap <= 5.5:
            return {"code": "GREEN", "label": f"🟢 竞价弱转强 ({gap:+.1f}%)", "tone": "safe"}
        if gap > 7.5:
            return {"code": "RED", "label": f"🔴 过高禁追 ({gap:+.1f}%)", "tone": "danger"}
        if gap < -1.5:
            return {"code": "RED", "label": f"🔴 竞价不及预期 ({gap:+.1f}%)", "tone": "danger"}
        return {"code": "YELLOW", "label": f"🟡 竞价观察 ({gap:+.1f}%)", "tone": "warning"}
    if -2.0 <= gap <= 2.5:
        return {"code": "GREEN", "label": f"🟢 低吸达标 ({gap:+.1f}%)", "tone": "safe"}
    if gap > 3.5:
        return {"code": "RED", "label": f"🔴 高开偏离禁追 ({gap:+.1f}%)", "tone": "danger"}
    return {"code": "YELLOW", "label": f"🟡 弱势观察 ({gap:+.1f}%)", "tone": "warning"}


def invalidate_solo_cockpit_cache(engine=None) -> None:
    """Clear memory and DB solo-cockpit caches immediately after a real trade fill or statement import."""
    with _CACHE_LOCK:
        _CACHE.clear()
    try:
        from server.engine.follow_market import invalidate_follow_market_cache

        invalidate_follow_market_cache()
    except Exception:
        pass
    if engine is not None:
        try:
            with engine.begin() as conn:
                conn.execute(
                    text("DELETE FROM st_strategy_center_config WHERE strategy_key = :k"),
                    {"k": _DB_CACHE_KEY},
                )
        except Exception:
            pass


def _with_live_quotes(engine, payload: dict[str, Any], *, fast: bool = False) -> dict[str, Any]:
    """Attach fresh <3ms sm_stock_current live quotes on a shallow-cloned solo_cockpit payload."""
    if not isinstance(payload, dict) or payload.get("status") != "ok":
        return payload
    try:
        from server.engine.market_truth import (
            attach_capital_flow_breakdown,
            build_candidate_window_labels,
            enrich_candidates_live_news_and_badges,
            overlay_live_quotes_on_items,
            resolve_next_trade_date,
            resolve_style_bucket,
        )
        td = str(payload.get("trade_date") or "")[:10]
        close_td = str(payload.get("close_trade_date") or td)[:10]
        app_td = str(payload.get("applicable_trade_date") or "")[:10] or (resolve_next_trade_date(engine, close_td) if close_td else "")
        out = dict(payload)
        out["close_trade_date"] = close_td
        out["applicable_trade_date"] = app_td
        pb = dict(payload.get("playbooks") or {})
        dragons = [dict(x) for x in (pb.get("dragons") or []) if isinstance(x, dict)]
        pullbacks = [dict(x) for x in (pb.get("pullbacks") or []) if isinstance(x, dict)]
        pb["dragons"] = dragons
        pb["pullbacks"] = pullbacks
        out["playbooks"] = pb

        aw = dict(payload.get("all_weather") or {})
        aw_cands = [dict(x) for x in (aw.get("candidates") or []) if isinstance(x, dict)]
        aw["candidates"] = aw_cands
        out["all_weather"] = aw

        all_items: list[dict[str, Any]] = dragons + pullbacks + aw_cands
        flow_targets: list[dict[str, Any]] = list(all_items)

        hg = dict(payload.get("holdings_guard") or {})
        raw_hg_items = [dict(x) for x in (hg.get("items") or []) if isinstance(x, dict)]
        hg_items = [x for x in raw_hg_items if x.get("source") != "PAPER_V2"]
        hg_legacy = [dict(x) for x in (hg.get("legacy_paper_v2_items") or []) if isinstance(x, dict)]
        if not hg_legacy:
            hg_legacy = [x for x in raw_hg_items if x.get("source") == "PAPER_V2"]
        hg["items"] = hg_items
        hg["count"] = len(hg_items)
        hg["alert_count"] = sum(1 for h in hg_items if h.get("severity") == "danger")
        hg["legacy_paper_v2_count"] = len(hg_legacy)
        hg["legacy_paper_v2_items"] = hg_legacy
        out["holdings_guard"] = hg
        flow_targets.extend(hg_items)
        flow_targets.extend(hg_legacy)

        dp = payload.get("daily_playbook")
        if isinstance(dp, dict):
            dp_c = dict(dp)
            rhd = [dict(x) for x in (dp_c.get("real_holdings_diagnosis") or []) if isinstance(x, dict)]
            dp_c["real_holdings_diagnosis"] = rhd
            out["daily_playbook"] = dp_c
            flow_targets.extend(rhd)

        ut = payload.get("unified_truth")
        ap_meta = (ut.get("action_pool") if isinstance(ut, dict) else None) or {}
        if isinstance(ut, dict):
            ut_c = dict(ut)
            if isinstance(ut.get("action_pool"), dict):
                ap_c = dict(ut["action_pool"])
                flat_c = [dict(x) for x in (ap_c.get("flat_items") or []) if isinstance(x, dict)]
                lanes_c = {
                    lk: [dict(x) for x in (lv or []) if isinstance(x, dict)]
                    for lk, lv in (ap_c.get("lanes") or {}).items()
                }
                ap_c["flat_items"] = flat_c
                ap_c["lanes"] = lanes_c
                ut_c["action_pool"] = ap_c
                all_items.extend(flat_c)
                flow_targets.extend(flat_c)
                for lv in lanes_c.values():
                    all_items.extend(lv)
                    flow_targets.extend(lv)
            if isinstance(ut.get("daily_playbook"), dict):
                ut_dp = dict(ut["daily_playbook"])
                ut_rhd = [dict(x) for x in (ut_dp.get("real_holdings_diagnosis") or []) if isinstance(x, dict)]
                ut_dp["real_holdings_diagnosis"] = ut_rhd
                ut_c["daily_playbook"] = ut_dp
                flow_targets.extend(ut_rhd)
            out["unified_truth"] = ut_c

        ed_v = payload.get("edition") or ap_meta.get("edition") or "post_close"
        st_v = payload.get("stage") or ap_meta.get("stage") or "PRE_AUCTION_WATCH"
        obs_v = payload.get("observed_at") or ap_meta.get("observed_at") or ""
        cut_v = payload.get("data_cutoff_at") or ap_meta.get("data_cutoff_at") or ""
        auc_v = payload.get("auction_confirmed_at") or ap_meta.get("auction_confirmed_at")
        for it in all_items:
            sb, sb_lbl = resolve_style_bucket(it)
            it["style_bucket"] = sb
            it["style_bucket_label"] = sb_lbl
            it.update(
                build_candidate_window_labels(
                    edition=ed_v,
                    stage=it.get("stage") or st_v,
                    lane=it.get("lane") or it.get("engine") or "swing",
                    observed_at=obs_v,
                    data_cutoff_at=cut_v,
                    close_trade_date=close_td,
                    applicable_trade_date=app_td,
                    premarket_adjustment=it.get("premarket_adjustment"),
                    auction_confirmed_at=auc_v,
                )
            )

        if not fast:
            enrich_candidates_live_news_and_badges(engine, all_items)
            attach_capital_flow_breakdown(engine, flow_targets, trade_date=close_td)
        lm = overlay_live_quotes_on_items(engine, all_items + hg_items, pool_trade_date=td)
        for h in hg_items:
            lpx = _safe_float(h.get("live_price"))
            cpx = _safe_float(h.get("cost_price"))
            if lpx and lpx > 0:
                h["close"] = round(lpx, 4 if lpx < 5 else 2)
                if h.get("live_change_pct") is not None:
                    h["change_pct"] = round(float(h["live_change_pct"]), 2)
                if cpx and cpx > 0:
                    live_pnl = round((lpx / cpx - 1.0) * 100.0, 2)
                    h["pnl_pct"] = live_pnl
                    live_chg = float(h.get("change_pct") or 0.0)
                    ma10_v = _safe_float(h.get("ma10"))
                    if live_pnl <= S4_HARD_STOP_PCT:
                        h["verdict"] = "EXIT_STOP"
                        h["severity"] = "danger"
                        h["label"] = f"🔴 硬止损红线 ({live_pnl:+.2f}%)"
                        h["action"] = (
                            f"单票浮亏 {live_pnl:+.2f}% 已破 {S4_HARD_STOP_PCT:.0f}% 硬红线（EXIT_STOP），"
                            "严禁补仓死扛，反抽减仓/果断止损。"
                        )
                    elif ma10_v and lpx < ma10_v * 0.985 and live_pnl < 0:
                        h["verdict"] = "EXIT_STOP"
                        if h.get("severity") != "danger":
                            h["severity"] = "danger"
                            h["label"] = "🔴 破10日线止损警示"
                            h["action"] = f"现价 {lpx:.2f} 低于 MA10({ma10_v}) 且浮亏 {live_pnl:+.2f}%，反抽减仓/止损控回撤。"
                    elif live_pnl >= S4_PARTIAL_TP_PCT and live_chg < 9.5 and h.get("severity") != "danger":
                        be_px = round(cpx * 1.003, 2)
                        h["severity"] = "safe"
                        h["label"] = f"🟢 达+{S4_PARTIAL_TP_PCT:.1f}%先卖一半提保本 ({live_pnl:+.2f}%)"
                        h["action"] = (
                            f"浮盈 {live_pnl:+.2f}% 已达 S4 首档兑现位：先卖 50% 锁安全垫，"
                            f"余仓止损上移保本({be_px:.2f})，沿 MA5/MA10 拿主升。"
                        )
        hg["alert_count"] = sum(1 for h in hg_items if h.get("severity") == "danger")
        out["quote_is_live"] = bool(lm.get("quote_is_live"))
        out["live_snapshot_at"] = lm.get("live_snapshot_at")
        now_cn = datetime.now(timezone(timedelta(hours=8))).replace(tzinfo=None)
        out["server_now"] = now_cn.strftime("%Y-%m-%d %H:%M:%S")
        out["fast_mode"] = bool(fast)
        snap_ts = str(lm.get("live_snapshot_at") or "").strip()[:19]
        q_age = None
        if out["quote_is_live"] and len(snap_ts) >= 16:
            try:
                q_age = max(0, int((now_cn - datetime.fromisoformat(snap_ts)).total_seconds()))
            except ValueError:
                q_age = None
        out["quote_age_seconds"] = q_age
        try:
            with engine.connect() as sconn:
                last_sync = sconn.execute(
                    text("SELECT MAX(etl_sync_at) FROM st_user_portfolio WHERE is_holding = 1")
                ).scalar()
                if not last_sync:
                    last_sync = sconn.execute(
                        text("SELECT MAX(trans_date) FROM st_trade_flow WHERE source IN ('watchlist', 'broker_import')")
                    ).scalar()
            out["holdings_last_synced_at"] = str(last_sync)[:19] if last_sync else ""
        except Exception:
            out.setdefault("holdings_last_synced_at", "")
        try:
            from server.engine.follow_market import compute_compound_brake_state

            out["compound_sizing"] = compute_compound_brake_state(
                engine,
                holdings_items=(out.get("holdings_guard") or {}).get("items"),
            )
        except Exception:
            out.setdefault("compound_sizing", {})
        if not fast:
            try:
                from server.engine.intraday_pulse import apply_live_quotes_to_radar, build_live_intraday_pulse

                pulse = build_live_intraday_pulse(
                    engine,
                    close_trade_date=close_td,
                    mainline_radar=out.get("mainline_radar"),
                    decision=out.get("decision"),
                )
                out["live_intraday_pulse"] = pulse
                if pulse.get("active"):
                    out["mainline_radar"] = apply_live_quotes_to_radar(out.get("mainline_radar"), pulse)
            except Exception:
                out.setdefault("live_intraday_pulse", {"active": False})
            try:
                from server.engine.ai_copilot import get_ai_trading_copilot

                out["ai_copilot"] = get_ai_trading_copilot(engine, out, force_refresh=False, allow_async_llm=True)
            except Exception:
                out.setdefault("ai_copilot", {"status": "UNAVAILABLE", "text": ""})
            try:
                from server.engine.arena_evolution import build_arena_leaderboard, load_daily_self_review

                out["arena_leaderboard"] = build_arena_leaderboard(engine, champion_ledger=out.get("unified_paper_ledger"))
                out["self_review"] = load_daily_self_review(engine)
            except Exception:
                out.setdefault("arena_leaderboard", {"rows": []})
                out.setdefault("self_review", {})
        return out
    except Exception:
        return payload


def build_solo_cockpit(engine, requested_date: str | None = None, *, _force: bool = False) -> dict[str, Any]:
    # A completed replay or review can change independently of market data.
    base = _cached_cockpit(engine, requested_date, _force=_force)
    return dict(base, backtest_scorecard=_replay_scorecard(engine, requested_date))


def build_solo_cockpit_fast(engine, requested_date: str | None = None, *, _force: bool = False) -> dict[str, Any]:
    """Low-latency (<300ms cached) trading-desk snapshot: skips heavy replay scorecard, AI LLM & arena."""
    return _cached_cockpit(engine, requested_date, _force=_force, fast=True)


def _pool_rule_audit(pool: Mapping[str, Any]) -> dict[str, Any] | None:
    """Only display the rule description frozen with this exact candidate pool."""
    context = pool.get("verified_plan_context") or {}
    version = pool.get("selection_rule_version")
    audit = context.get("ablation_audit") or pool.get("ablation_audit")
    if (version and context.get("selection_rule_version", version) == version
            and isinstance(audit, dict) and audit.get("selection_rule_version") == version):
        return audit
    return None


def evaluate_market_mode_guidance(
    *,
    amount_yi: float | None,
    avg_20d_yi: float | None,
    ew_above_ma20: bool | None,
    crash_lock: bool = False,
    icepoint_on: bool = False,
    market_open_up_pct: float | None = None,
) -> dict[str, Any]:
    """Read-only market volume/trend/open-up mode routing & first-dip danger guard."""
    from server.engine.market_behavior_engine import EMPIRICAL_7Y_CAPACITY, classify_capacity_tier

    amt = _safe_float(amount_yi, 1)
    avg20 = _safe_float(avg_20d_yi, 1)
    open_up = _safe_float(market_open_up_pct, 1)
    amt_wan_yi = round(amt / 10000.0, 2) if (amt is not None and amt > 0) else None
    vs_20d_pct = round((amt / avg20 - 1.0) * 100.0, 1) if (amt is not None and avg20 is not None and avg20 > 0) else None
    tier_key = classify_capacity_tier(amt_wan_yi) if amt_wan_yi is not None else "unknown"
    tier_meta = EMPIRICAL_7Y_CAPACITY.get(tier_key) if tier_key in EMPIRICAL_7Y_CAPACITY else None
    tier_label = str(tier_meta["label"]) if tier_meta else "量能未知"

    shrink_gt_10 = vs_20d_pct is not None and vs_20d_pct < -10.0
    below_ma20 = ew_above_ma20 is False
    open_ge_50 = open_up is not None and open_up >= 50.0

    triggered: list[dict[str, str]] = []
    if shrink_gt_10:
        triggered.append({
            "code": "VOL_SHRINK_GT10",
            "label": f"全市场缩量 {vs_20d_pct:+.1f}%（低于20日均额90%）",
            "detail": "2026实测全市场缩量>10%时首阴胜率仅14.3%、均值-3.57%",
        })
    if below_ma20:
        triggered.append({
            "code": "BELOW_MA20",
            "label": "全A等权跌破20日线",
            "detail": "2026实测破20日线时首阴均值-2.13%，2024-2025样本外同为负",
        })
    if open_ge_50:
        triggered.append({
            "code": "OPEN_UP_GE50",
            "label": f"09:26 全市场红开 {open_up:.1f}%（≥50%）",
            "detail": "2026实测次日红开≥50%时首阴胜率仅12.5%、均值-3.30%（资金转向主线一致）",
        })

    if amt_wan_yi is None:
        cap_note = "全市场成交额未知"
    elif 1.5 <= amt_wan_yi < 2.0:
        cap_note = f"成交 {amt_wan_yi:.2f}万亿（1.5~2.0万亿活跃区间）"
    elif amt_wan_yi >= 2.0:
        cap_note = f"成交 {amt_wan_yi:.2f}万亿（≥2万亿放量区间，主线承载力强，首阴需严控缩量与红开）"
    else:
        cap_note = f"成交 {amt_wan_yi:.2f}万亿（<1.5万亿存量区间，控制出手频率）"

    if triggered:
        fd_status, fd_tone = "WARNING", "danger"
        fd_headline = "⚠️ 首阴触发高危环境（" + " + ".join(t["label"] for t in triggered) + "）"
        fd_action = "建议跳过首阴低吸（仅作只读避雷提醒，未改动原有选股参数）"
    elif vs_20d_pct is None and ew_above_ma20 is None:
        fd_status, fd_tone = "UNKNOWN", "neutral"
        fd_headline = "首阴量能/趋势基准暂缺"
        fd_action = "待成交额与20日线数据完备后再核对首阴环境"
    else:
        fd_status, fd_tone = "SAFE", "safe"
        fd_headline = "✅ 未触发首阴三大高危雷区（非缩量 + 20日线上" + (" + 红开<50%" if open_up is not None else "，待09:26确认红开<50%") + "）"
        fd_action = "若09:26全市场红开低于50%且个股达标，可按A级小仓计划观察"

    if crash_lock:
        mode_code, mode_label, tone = "DEFENSE", "🛑 极端回撤熔断 · 空仓防守", "danger"
        summary = "全市场10日回撤触发熔断，暂停所有新开仓。"
    elif icepoint_on:
        mode_code, mode_label, tone = "ICEPOINT", "🔥 冰点出清 · 优先冰点承接", "safe"
        summary = f"连续弱势出清触发冰点窗口；{cap_note}。"
    elif open_up is not None:
        if 50.0 <= open_up < 85.0:
            mode_code, mode_label, tone = "MAINLINE_OFFENSE", "🔥 红开50%~85% · 主线进攻（首阴回避）", "safe"
            summary = f"09:26 红开 {open_up:.1f}% 落在主线进攻带，优先看S级主线；红开≥50%时首阴历史胜率低，建议跳过首阴。"
        elif open_up >= 85.0:
            mode_code, mode_label, tone = "OVERHEATED_DEFENSE", "⚠️ 竞价过热(≥85%) · 谨防一致兑现", "danger"
            summary = f"09:26 红开 {open_up:.1f}% 过热，主线不追高、首阴同步回避。"
        elif not shrink_gt_10 and ew_above_ma20 is True:
            mode_code, mode_label, tone = "FIRST_DIP_WINDOW", "⚡ 分歧且非缩量/站20日线 · 仅看首阴分歧", "warning"
            summary = f"09:26 红开 {open_up:.1f}% 低于主线门槛，但全市场未明显缩量且站上20日线，仅适合A级首阴小仓观察。"
        else:
            mode_code, mode_label, tone = "DEFENSE", "🛡️ 分歧叠加缩量/破20日线 · 空仓防守", "danger"
            summary = f"09:26 红开 {open_up:.1f}% 偏弱且触发缩量或破20日线，主线与首阴均建议防守等待。"
    else:
        if shrink_gt_10 or below_ma20:
            mode_code, mode_label, tone = "CAUTIOUS_DEFENSE", "🛡️ 缩量/20日线下 · 偏防守（首阴建议跳过）", "danger"
            summary = f"{cap_note}；次日主线仍以09:26红开50%~85%为准，首阴触发避雷建议跳过。"
        elif amt_wan_yi is not None and amt_wan_yi >= 1.5:
            mode_code, mode_label, tone = "READY_DUAL", "💧 量能充沛 + 20日线上 · 次日按09:26红开分流", "safe"
            summary = f"{cap_note}；次日09:26红开50%~85%优先做主线，红开<50%才观察首阴。"
        else:
            mode_code, mode_label, tone = "READY_MODERATE", "💧 存量平稳 + 20日线上 · 严守09:26红开分流", "warning"
            summary = f"{cap_note}；次日09:26红开50%~85%优先主线，红开<50%轻仓观察首阴。"

    return {
        "available": amt is not None or ew_above_ma20 is not None,
        "advisory_only": True,
        "amount_yi": amt,
        "amount_wan_yi": amt_wan_yi,
        "avg_20d_yi": avg20,
        "vs_20d_pct": vs_20d_pct,
        "tier_key": tier_key,
        "tier_label": tier_label,
        "ew_above_ma20": ew_above_ma20,
        "market_open_up_pct": open_up,
        "mode_code": mode_code,
        "mode_label": mode_label,
        "tone": tone,
        "summary": summary,
        "first_dip_guard": {
            "status": fd_status,
            "tone": fd_tone,
            "triggered_rules": triggered,
            "headline": fd_headline,
            "action_hint": fd_action,
            "capacity_note": cap_note,
        },
    }


def build_market_mode_guidance(
    engine,
    td: str,
    *,
    market_ctx: Mapping[str, Any] | None = None,
    ew_above_ma20: bool | None = None,
    crash_lock: bool = False,
    icepoint_on: bool = False,
    market_open_up_pct: float | None = None,
) -> dict[str, Any]:
    """Query prior-20d market turnover from verified daily bars and build mode guidance."""
    amt_yi: float | None = None
    avg_20d_yi: float | None = None
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT /*+ MAX_EXECUTION_TIME(2500) */ trade_date, SUM(amount)/1e8 AS amt_yi "
                    "FROM sm_stock_kline "
                    "WHERE k_type = 1 AND adjust_type = 0 AND trade_date <= :td AND amount > 0 "
                    "GROUP BY trade_date ORDER BY trade_date DESC LIMIT 22"
                ),
                {"td": td},
            ).fetchall()
        if rows:
            ordered = list(reversed([(str(r[0])[:10], float(r[1] or 0.0)) for r in rows if float(r[1] or 0.0) > 0]))
            if ordered:
                amt_yi = ordered[-1][1]
                prior_20 = [a for _, a in ordered[:-1][-20:]]
                avg_20d_yi = (sum(prior_20) / len(prior_20)) if len(prior_20) >= 10 else None
    except Exception:
        pass
    if amt_yi is None and isinstance(market_ctx, Mapping):
        amt_yi = _safe_float(market_ctx.get("total_amount_yi"), 1)
    if avg_20d_yi is None and isinstance(market_ctx, Mapping):
        avg_20d_yi = _safe_float(market_ctx.get("amt_ma20_yi"), 1)
    return evaluate_market_mode_guidance(
        amount_yi=amt_yi,
        avg_20d_yi=avg_20d_yi,
        ew_above_ma20=ew_above_ma20,
        crash_lock=crash_lock,
        icepoint_on=icepoint_on,
        market_open_up_pct=market_open_up_pct,
    )


def _cached_cockpit(engine, requested_date, *, _force: bool, fast: bool = False) -> dict[str, Any]:
    """Build single-screen solo-trader cockpit strictly from the unified 4-lane chain (<1s cold, <50ms cached)."""
    from server.engine.market_truth import SCHEMA as MT_SCHEMA, read_unified_db_version, resolve_latest_trade_date
    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION as _VER_VER

    expected_latest_td = "" if requested_date else resolve_latest_trade_date(engine)

    def _cockpit_schema_ok(doc: Any) -> bool:
        if not isinstance(doc, dict):
            return False
        if doc.get("verified_strategy_version") and doc.get("verified_strategy_version") != _VER_VER:
            return False
        if doc.get("verified_strategy_version") and "selection_rule_version" not in doc:
            return False
        if doc.get("selection_rule_version") not in (None, SELECTION_RULE_VERSION):
            return False
        if doc.get("ablation_audit") and not _pool_rule_audit(doc):
            return False
        if isinstance(doc.get("market"), dict) and "market_mode_guidance" not in doc:
            return False
        mt_s = ((doc.get("unified_truth") or {}).get("market_truth") or {}).get("schema")
        if mt_s and mt_s != MT_SCHEMA:
            return False
        etf_w = doc.get("etf_trend_wallet")
        if isinstance(etf_w, dict) and etf_w.get("status") == "READY" and "rebalance_status_label" not in etf_w:
            return False
        upl_d = doc.get("unified_paper_ledger")
        if (not isinstance(upl_d, dict) or upl_d.get("schema") != _PAPER_SCHEMA
                or "tri_wallet_summary" not in upl_d or "backtest_scorecard" in doc):
            return False
        hg_items = ((doc.get("holdings_guard") or {}).get("items") or [])
        if hg_items and any("drive_nature" not in h for h in hg_items if isinstance(h, dict)):
            return False
        if expected_latest_td:
            doc_td = str(doc.get("close_trade_date") or doc.get("trade_date") or "")[:10]
            if doc_td and doc_td < expected_latest_td:
                return False
        return True

    cache_key = str(requested_date or "").strip()[:10] or "__LATEST__"
    now = time.monotonic()
    live_ver = read_unified_db_version(engine)
    if not _force:
        with _CACHE_LOCK:
            hit = _CACHE.get(cache_key)
            if hit:
                hit_ts, hit_ver, hit_payload = hit
                if _cockpit_schema_ok(hit_payload) and ((live_ver and hit_ver == live_ver and (now - hit_ts) < _CACHE_TTL) or (not live_ver and (now - hit_ts) < _CACHE_TTL)):
                    return _with_live_quotes(engine, hit_payload, fast=True) if fast else _with_live_quotes(engine, hit_payload)
                _CACHE.pop(cache_key, None)
        db_hit = _db_cache_read(engine, cache_key, expected_version=live_ver)
        if db_hit and _cockpit_schema_ok(db_hit[1]):
            db_ts, db_payload = db_hit
            with _CACHE_LOCK:
                _CACHE[cache_key] = (now, live_ver, db_payload)
                if (time.time() - db_ts) >= _CACHE_TTL and cache_key not in _REFRESHING:
                    _REFRESHING.add(cache_key)
                    def _bg_db():
                        try:
                            _cached_cockpit(engine, requested_date=requested_date, _force=True)
                        except Exception:
                            pass
                        finally:
                            with _CACHE_LOCK:
                                _REFRESHING.discard(cache_key)
                    threading.Thread(target=_bg_db, daemon=True).start()
            return _with_live_quotes(engine, db_payload, fast=True) if fast else _with_live_quotes(engine, db_payload)

    from server.common.battle_chain_delivery import load_unified_battle_bundle
    from server.engine.strategy_four_lanes import evaluate_holding_handoffs

    unified_bundle = load_unified_battle_bundle(engine, trade_date=requested_date)
    mt = unified_bundle.get("market_truth") or {}
    td = str(unified_bundle.get("trade_date") or mt.get("trade_date") or "")
    if not td or unified_bundle.get("status") != "READY":
        return {
            "status": "unavailable",
            "reason": "unified_market_truth_unavailable",
            "trade_date": td,
            "automatic_real_order_submission": False,
            "real_order_authority": False,
        }

    pool = unified_bundle.get("action_pool") or {}
    lanes = pool.get("lanes") or {}
    mt_metrics = mt.get("metrics") or {}
    mt_sent = mt.get("sentiment") or {}
    mt_gate = mt.get("no_trade_gate") or {}
    mt_policy = mt.get("action_policy") or pool.get("action_policy") or {}
    mt_mainlines = list(mt.get("mainlines") or [])

    dragon_pool_items = list(lanes.get("short_term") or []) + list(lanes.get("mainline") or [])
    pullback_pool_items = list(lanes.get("swing") or []) + list(lanes.get("main_wave") or [])
    all_cand_codes = list({
        str(c["stock_code"]).zfill(6)
        for c in (dragon_pool_items + pullback_pool_items)
        if c.get("stock_code")
    })

    start_40d = (date.fromisoformat(td) - timedelta(days=45)).isoformat()
    with engine.connect() as conn:
        # Lightweight 5-row nuclear limit-down feedback
        nuc_rows = conn.execute(
            text(
                """
                SELECT k.stock_code, s.short_name, s.industry,
                       ROUND(k.close,2) AS cls, ROUND(k.change_pct,2) AS pct,
                       ROUND(k.amount/1e8,2) AS amt_yi
                FROM sm_stock_kline k
                LEFT JOIN sm_stock_snapshot s ON k.stock_code = s.stock_code
                WHERE k.k_type = 1 AND k.adjust_type = 0 AND k.trade_date = :d AND k.change_pct <= -9.5
                  AND COALESCE(s.short_name,'') NOT LIKE '%ST%'
                ORDER BY k.amount DESC
                LIMIT 5
                """
            ),
            {"d": td},
        ).mappings().all()

        # Live snapshot for auction traffic light on the 8 unified candidates only
        cand_snap_map: dict[str, dict[str, Any]] = {}
        if all_cand_codes:
            c_ph = ",".join(f":cc{i}" for i in range(len(all_cand_codes)))
            c_rows = conn.execute(
                text(
                    f"SELECT stock_code, trade_date AS snap_date, open AS snap_open, price AS snap_price, "
                    f"COALESCE(turnover_ratio, 0) AS turn_pct, COALESCE(main_net_inflow, 0)/1e8 AS net_yi "
                    f"FROM sm_stock_snapshot WHERE stock_code IN ({c_ph})"
                ),
                {f"cc{i}": c for i, c in enumerate(all_cand_codes)},
            ).mappings().all()
            cand_snap_map = {str(r["stock_code"]).zfill(6): dict(r) for r in c_rows}
            # Overlay live >=09:25 auction/intraday quotes from sm_stock_current (real production DDL columns only)
            try:
                cur_rows = conn.execute(
                    text(
                        f"SELECT stock_code, price AS cur_price, snapshot_at, etl_sync_at "
                        f"FROM sm_stock_current WHERE stock_code IN ({c_ph})"
                    ),
                    {f"cc{i}": c for i, c in enumerate(all_cand_codes)},
                ).mappings().all()
                for cr in cur_rows:
                    cc = str(cr["stock_code"]).zfill(6)
                    ts = str(cr.get("snapshot_at") or cr.get("etl_sync_at") or "").strip()[:19]
                    cdt = ts[:10]
                    if cdt > td and (len(ts) < 16 or ts[11:16] >= "09:25") and float(cr.get("cur_price") or 0) > 0:
                        base_sn = dict(cand_snap_map.get(cc) or {"stock_code": cc})
                        prev_sd = str(base_sn.get("snap_date") or "")[:10]
                        if prev_sd != cdt:
                            # Never leak D-1 snapshot open into D's live auction/intraday quote row.
                            base_sn["snap_open"] = None
                        base_sn["snap_date"] = cdt
                        # Only treat sm_stock_current.price as auction open during official 09:25..09:29 auction window.
                        if (len(ts) >= 16 and "09:25" <= ts[11:16] < "09:30") and not float(base_sn.get("snap_open") or 0):
                            base_sn["snap_open"] = cr.get("cur_price")
                        base_sn["snap_price"] = cr.get("cur_price")
                        cand_snap_map[cc] = base_sn
            except Exception as exc:
                import logging
                logging.getLogger(__name__).warning("solo_cockpit sm_stock_current overlay failed: %s", exc)

        # Holdings Guard: User Main Portfolio (st_user_portfolio) + Guojin QMT Real + V2 paper open lots
        from server.common.battle_chain_delivery import load_merged_real_positions

        merged_real_hold = load_merged_real_positions(conn)
        v2_hold_raw = conn.execute(
            text(
                """
                SELECT stock_code,
                       ROUND(SUM(cost_price * remaining_quantity)/NULLIF(SUM(remaining_quantity),0), 2) AS cost_price,
                       SUM(remaining_quantity) AS qty
                FROM st_position_lot_v2
                WHERE remaining_quantity > 0
                GROUP BY stock_code
                """
            )
        ).mappings().all()
        v2_meta: dict[str, dict[str, Any]] = {}
        if v2_hold_raw:
            v2_codes = [str(r["stock_code"]) for r in v2_hold_raw]
            v2_ph = ",".join(f":vc{i}" for i in range(len(v2_codes)))
            v2_snap = conn.execute(
                text(f"SELECT stock_code, short_name, industry FROM sm_stock_snapshot WHERE stock_code IN ({v2_ph})"),
                {f"vc{i}": c for i, c in enumerate(v2_codes)},
            ).mappings().all()
            v2_meta = {str(r["stock_code"]): dict(r) for r in v2_snap}
        v2_hold = [
            {
                "stock_code": str(r["stock_code"]),
                "short_name": (v2_meta.get(str(r["stock_code"])) or {}).get("short_name") or str(r["stock_code"]),
                "industry": (v2_meta.get(str(r["stock_code"])) or {}).get("industry") or "",
                "source": "PAPER_V2",
                "cost_price": r["cost_price"],
                "qty": r["qty"],
            }
            for r in v2_hold_raw
        ]

        # Keep distinct (stock_code, source) entries so main portfolio + Guojin small account both appear
        hold_entries: list[dict[str, Any]] = []
        seen_hold_keys: set[tuple[str, str]] = set()
        hold_map: dict[str, dict[str, Any]] = {}
        for r in list(merged_real_hold) + list(v2_hold):
            c = str(r["stock_code"]).strip().zfill(6)
            src = str(r.get("source") or "REAL")
            if (c, src) in seen_hold_keys:
                continue
            seen_hold_keys.add((c, src))
            rec = {**dict(r), "stock_code": c, "source": src}
            hold_entries.append(rec)
            if c not in hold_map or src in {"USER_MAIN_PORTFOLIO", "GUOJIN_REAL"}:
                hold_map[c] = rec

        holdings_diag: list[dict[str, Any]] = []
        if hold_entries:
            h_codes = sorted({e["stock_code"] for e in hold_entries})
            ph = ",".join(f":hc{i}" for i in range(len(h_codes)))
            h_params = {"s40": start_40d, "d": td, **{f"hc{i}": c for i, c in enumerate(h_codes)}}
            h_rows = conn.execute(
                text(
                    f"""
                    WITH recent AS (
                        SELECT stock_code, trade_date, open, high, low, close, volume, amount, change_pct,
                               ROW_NUMBER() OVER (PARTITION BY stock_code ORDER BY trade_date DESC) AS rn
                        FROM sm_stock_kline
                        WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s40 AND :d AND stock_code IN ({ph})
                    )
                    SELECT stock_code,
                           MAX(CASE WHEN rn=1 THEN open END) AS opn,
                           MAX(CASE WHEN rn=1 THEN high END) AS hi,
                           MAX(CASE WHEN rn=1 THEN close END) AS cls,
                           MAX(CASE WHEN rn=1 THEN change_pct END) AS pct,
                           MAX(CASE WHEN rn=1 THEN amount END) AS amt,
                           MAX(CASE WHEN rn=1 THEN volume END) AS vol1,
                           AVG(CASE WHEN rn BETWEEN 2 AND 6 THEN volume END) AS avg_vol5,
                           AVG(CASE WHEN rn<=5 THEN close END) AS ma5,
                           AVG(CASE WHEN rn<=10 THEN close END) AS ma10,
                           AVG(CASE WHEN rn<=20 THEN close END) AS ma20
                    FROM recent WHERE rn <= 20
                    GROUP BY stock_code
                    """
                ),
                h_params,
            ).mappings().all()
            bar_stats: dict[str, dict[str, Any]] = {str(r["stock_code"]).zfill(6): dict(r) for r in h_rows}

            # ETF holdings (e.g., 588000, 562500) live in sm_etf_kline
            missing_etf = [c for c in h_codes if c not in bar_stats]
            if missing_etf:
                eph = ",".join(f":ec{i}" for i in range(len(missing_etf)))
                e_params = {"s40": start_40d, "d": td, **{f"ec{i}": c for i, c in enumerate(missing_etf)}}
                try:
                    e_rows = conn.execute(
                        text(
                            f"""
                            WITH recent AS (
                                SELECT etf_code AS stock_code, trade_date, open, high, low, close, volume, amount, change_pct,
                                       ROW_NUMBER() OVER (PARTITION BY etf_code ORDER BY trade_date DESC) AS rn
                                FROM sm_etf_kline
                                WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s40 AND :d AND etf_code IN ({eph})
                            )
                            SELECT stock_code,
                                   MAX(CASE WHEN rn=1 THEN open END) AS opn,
                                   MAX(CASE WHEN rn=1 THEN high END) AS hi,
                                   MAX(CASE WHEN rn=1 THEN close END) AS cls,
                                   MAX(CASE WHEN rn=1 THEN change_pct END) AS pct,
                                   MAX(CASE WHEN rn=1 THEN amount END) AS amt,
                                   MAX(CASE WHEN rn=1 THEN volume END) AS vol1,
                                   AVG(CASE WHEN rn BETWEEN 2 AND 6 THEN volume END) AS avg_vol5,
                                   AVG(CASE WHEN rn<=5 THEN close END) AS ma5,
                                   AVG(CASE WHEN rn<=10 THEN close END) AS ma10,
                                   AVG(CASE WHEN rn<=20 THEN close END) AS ma20
                            FROM recent WHERE rn <= 20
                            GROUP BY stock_code
                            """
                        ),
                        e_params,
                    ).mappings().all()
                    for er in e_rows:
                        bar_stats[str(er["stock_code"]).zfill(6)] = dict(er)
                except Exception:
                    pass

            for hm in hold_entries:
                code = hm["stock_code"]
                hr = bar_stats.get(code)
                if hr:
                    cls = float(hr["cls"] or 0)
                    opn = float(hr["opn"] or cls)
                    hi = float(hr["hi"] or cls)
                    pct = float(hr["pct"] or 0)
                    ma5 = _safe_float(hr["ma5"], 4) if cls < 5 else _safe_float(hr["ma5"])
                    ma10 = _safe_float(hr["ma10"], 4) if cls < 5 else _safe_float(hr["ma10"])
                    ma20 = _safe_float(hr["ma20"], 4) if cls < 5 else _safe_float(hr["ma20"])
                    vr5 = (
                        _safe_float(float(hr["vol1"]) / float(hr["avg_vol5"]))
                        if (hr["vol1"] is not None and hr["avg_vol5"])
                        else None
                    )
                else:
                    cls = float(hm.get("last_price") or 0)
                    opn, hi, pct = cls, cls, 0.0
                    ma5 = ma10 = ma20 = vr5 = None
                cost = _safe_float(hm.get("cost_price"), 4)
                qty = int(hm["qty"]) if hm.get("qty") else None
                mv = round(cls * qty, 2) if (cls > 0 and qty) else _safe_float(hm.get("market_value"))
                if cost and cost > 0 and cls > 0:
                    pnl_pct = round((cls / cost - 1.0) * 100.0, 2)
                elif hm.get("pnl_pct") is not None:
                    pnl_pct = round(float(hm["pnl_pct"]), 2)
                else:
                    pnl_pct = None
                diag = diagnose_holding_bar(
                    close=cls, open_px=opn, high=hi, change_pct=pct,
                    ma5=ma5, ma20=ma20, vol_ratio_5d=vr5, turnover_ratio=None,
                )
                verdict = "HOLD"
                if pnl_pct is not None and pnl_pct <= S4_HARD_STOP_PCT:
                    verdict = "EXIT_STOP"
                    diag = {
                        **diag,
                        "severity": "danger",
                        "label": f"🔴 硬止损红线 ({pnl_pct:+.2f}%)",
                        "action": f"单票浮亏 {pnl_pct:+.2f}% 已破 {S4_HARD_STOP_PCT:.0f}% 硬红线（EXIT_STOP），严禁补仓死扛，反抽减仓/果断止损。",
                    }
                elif ma10 and cls > 0 and cls < ma10 * 0.985 and (pnl_pct or 0) < 0:
                    verdict = "EXIT_STOP"
                    if diag.get("severity") != "danger":
                        diag = {
                            **diag,
                            "severity": "danger",
                            "label": "🔴 破10日线止损警示",
                            "action": f"收盘低于 MA10({ma10}) 且浮亏 {pnl_pct:+.2f}%，反抽减仓/止损控回撤。",
                        }
                elif pnl_pct is not None and pnl_pct >= S4_PARTIAL_TP_PCT and pct < 9.5 and diag.get("severity") != "danger":
                    be_px = round(cost * 1.003, 2) if cost else cls
                    diag = {
                        **diag,
                        "severity": "safe",
                        "label": f"🟢 达+{S4_PARTIAL_TP_PCT:.1f}%先卖一半提保本 ({pnl_pct:+.2f}%)",
                        "action": f"浮盈 {pnl_pct:+.2f}% 已达 S4 首档兑现位：先卖 50% 锁安全垫，余仓止损上移保本({be_px:.2f})，沿 MA5/MA10 拿主升。",
                    }
                holdings_diag.append({
                    "stock_code": code,
                    "stock_name": hm["short_name"],
                    "industry": hm.get("industry") or "",
                    "source": hm["source"],
                    "qty": qty,
                    "cost_price": cost,
                    "market_value": mv,
                    "close": round(cls, 4 if cls < 5 else 2) if cls > 0 else None,
                    "change_pct": round(pct, 2),
                    "pnl_pct": pnl_pct,
                    "ma5": ma5,
                    "ma10": ma10,
                    "ma20": ma20,
                    "vol_ratio_5d": vr5,
                    "verdict": verdict,
                    **diag,
                })
            sev_ord = {"danger": 0, "warning": 1, "safe": 2}
            holdings_diag.sort(key=lambda x: (sev_ord.get(x["severity"], 9), -(x.get("market_value") or 0.0), x["stock_code"]))
            # Classify Active / Follower / Passive drive nature for all real holdings (~1-3ms indexed 1m query)
            try:
                from server.engine.verified_strategy import classify_drive_nature as _classify_dn
                h_dn_map = _classify_dn(engine, td, [h["stock_code"] for h in holdings_diag])
            except Exception:
                h_dn_map = {}
            for h_it in holdings_diag:
                dn_h = h_dn_map.get(h_it["stock_code"])
                h_it["drive_nature"] = dn_h
                if isinstance(dn_h, dict) and dn_h.get("code"):
                    if dn_h["code"] == "ACTIVE_DOWN":
                        h_it["action"] = f"{h_it['action']}【{dn_h['label']}：{dn_h.get('reason', '')}，非大盘误杀】"
                    elif dn_h["code"] == "PASSIVE_DOWN" and h_it.get("verdict") != "EXIT_STOP":
                        h_it["action"] = f"{h_it['action']}【{dn_h['label']}：{dn_h.get('reason', '')}，明显抗跌先看均线承接】"
                    elif dn_h["code"] == "FOLLOWER_UP" and h_it.get("verdict") != "EXIT_STOP":
                        h_it["action"] = f"{h_it['action']}【{dn_h['label']}：{dn_h.get('reason', '')}，防次日板块分歧回落】"

        external_gate = evaluate_external_market_gate(conn)
        drawdown_governor = evaluate_account_drawdown_governor(conn)
        premarket_health = evaluate_premarket_health(conn, td)
        leading_sectors = [
            {
                "industry": str(m.get("name") or ""),
                "cnt": int(m.get("strong_count") or 0),
                "avg_pct": float(m.get("change_pct") or 0.0),
                "up_ratio": 100.0 if float(m.get("change_pct") or 0.0) > 0 else 0.0,
                "limit_up_cnt": int(m.get("limit_up_count") or 0),
                "net_inflow_yi": float(m.get("net_inflow_yi") or 0.0),
                "stage": str(m.get("stage") or ""),
                "stage_label": str(m.get("stage_label") or ""),
            }
            for m in mt_mainlines[:5]
        ]
        crowding_map = evaluate_sector_crowding(conn, td, [str(s["industry"]) for s in leading_sectors if s.get("industry")])
        for s in leading_sectors:
            cr = crowding_map.get(str(s["industry"]))
            if cr:
                s["crowding"] = cr

        snap_flow_map = {
            c: (float((cand_snap_map.get(c) or {}).get("net_yi") or 0), float((cand_snap_map.get(c) or {}).get("turn_pct") or 0))
            for c in all_cand_codes
        }
        landmine_map = screen_landmines(conn, all_cand_codes, td, snap_flow_map)
        atr_bars: dict[str, tuple[list[float], list[float], list[float]]] = {}
        if all_cand_codes:
            a_ph = ",".join(f":at{i}" for i in range(len(all_cand_codes)))
            a_rows = conn.execute(
                text(
                    f"""
                    SELECT stock_code, high, low, close
                    FROM sm_stock_kline
                    WHERE k_type = 1 AND adjust_type = 0 AND stock_code IN ({a_ph}) AND trade_date BETWEEN :s40 AND :d
                    ORDER BY stock_code, trade_date DESC
                    """
                ),
                {"s40": start_40d, "d": td, **{f"at{i}": c for i, c in enumerate(all_cand_codes)}},
            ).mappings().all()
            for ar in a_rows:
                sc = str(ar["stock_code"]).zfill(6)
                hs, ls, cs = atr_bars.setdefault(sc, ([], [], []))
                if len(cs) < 21:
                    hs.append(float(ar["high"] or ar["close"] or 0))
                    ls.append(float(ar["low"] or ar["close"] or 0))
                    cs.append(float(ar["close"] or 0))
        shadow_ledger = get_shadow_and_deviation_summary(conn, td, set(hold_map.keys()))
        from server.engine.solo_risk_guard import get_unified_paper_ledger_summary
        unified_paper_ledger = get_unified_paper_ledger_summary(conn)
        shadow_ledger["unified_paper_ledger"] = unified_paper_ledger

    try:
        from server.engine.daily_ops_log import build_system_ops_health_summary
        system_ops_health = build_system_ops_health_summary(engine)
    except Exception:
        system_ops_health = None

    # Derive market block EXCLUSIVELY from MarketTruthSnapshot + unified effective_caps (single source of truth)
    eff_caps = dict(unified_bundle.get("effective_caps") or {})
    total = int(mt_metrics.get("total_count") or 1)
    up_cnt = int(mt_metrics.get("up_count") or 0)
    down_cnt = int(mt_metrics.get("down_count") or 0)
    limit_up = int(mt_metrics.get("limit_up_count") or 0)
    limit_down = int(mt_metrics.get("limit_down_count") or 0)
    amt_yi = float(mt_metrics.get("total_amount_yi") or 0.0)
    breadth_pct = float(mt_metrics.get("up_coverage_pct") or 0.0)
    pos_cap_pct = int(
        eff_caps.get("effective_position_cap_pct")
        if eff_caps.get("effective_position_cap_pct") is not None
        else (mt_policy.get("position_cap_pct") if mt_policy.get("position_cap_pct") is not None else 0)
    )
    single_cap_pct = int(
        eff_caps.get("effective_single_cap_pct")
        if eff_caps.get("effective_single_cap_pct") is not None
        else (mt_policy.get("single_stock_cap_pct") if mt_policy.get("single_stock_cap_pct") is not None else 0)
    )
    cap_binding_source = str(eff_caps.get("binding_source") or mt_policy.get("cap_binding_source") or "action_policy")
    cap_binding_label = str(eff_caps.get("binding_label") or mt_policy.get("cap_binding_label") or "")
    gov_scale = float(drawdown_governor.get("position_scale", 1.0))

    ver_mode = bool(pool.get("verified_strategy_version") and isinstance(pool.get("decision"), dict) and pool.get("decision"))
    ver_dec = dict(pool.get("decision") or {}) if ver_mode else {}
    if ver_mode:
        cycle_code = str(ver_dec.get("status") or "CASH")
        cycle = str(ver_dec.get("regime_label") or ("空仓等待" if cycle_code != "TRADE" else "双钱包开放"))
        action_label = str(mt_policy.get("action_label") or cycle)
        style_route = f"总仓≤{pos_cap_pct}% / 单票≤{single_cap_pct}%" if pos_cap_pct > 0 else "今天不买新票（总仓≤0%）"
        headline = str(ver_dec.get("headline") or f"已验证双钱包：{cycle}")
        market_light = str(ver_dec.get("light") or "YELLOW")
        market_no_trade = cycle_code != "TRADE"
        defensive_etf_alloc: dict[str, Any] = {}
        aw_action_label = f"已验证双钱包 · {action_label}"
    else:
        cycle_code = str(mt_sent.get("cycle") or "EBB")
        cycle = f"{cycle_code} · {mt_sent.get('label', cycle_code)}"
        action_label = str(mt_policy.get("action_label") or "轻仓试错")
        bind_suffix = f" · {cap_binding_label}" if cap_binding_label and cap_binding_label != action_label else ""
        style_route = f"{action_label}（总仓≤{pos_cap_pct}% / 单票≤{single_cap_pct}%{bind_suffix}）"
        headline = str(mt_gate.get("headline") or f"统一真相层：{cycle} · {action_label}（生效总仓上限 ≤{pos_cap_pct}%{bind_suffix}）")
        market_light = str(mt_gate.get("light") or mt_policy.get("light") or "YELLOW")
        market_no_trade = bool(mt_gate.get("no_trade") or mt_policy.get("no_trade"))
        defensive_etf_alloc = mt.get("defensive_etf_allocation") or {}
        aw_action_label = f"统一四赛道 · {action_label}"

    top3_mainlines = {str(m.get("name") or "") for m in mt_mainlines[:3]}
    ai_themes_index, _ = _load_ai_theme_radar(engine, td)
    landmines_blocked: list[dict[str, Any]] = []

    def _confirmed_or_live_light(item: dict[str, Any], *, track: str, cls: float, sn: dict[str, Any]) -> dict[str, Any]:
        ast = str(item.get("auction_status") or "").upper()
        anote = str(item.get("auction_note") or "").strip()
        aop = _safe_float(item.get("auction_open"))
        if ast == "EXECUTABLE":
            return {"code": "GREEN", "label": anote or "🟢 09:26竞价通过", "tone": "safe", "live_open": aop}
        if ast in {"INVALIDATED", "PREMARKET_EXCLUDED"}:
            return {"code": "RED", "label": f"🔴 {anote or ('09:26竞价放弃' if ast == 'INVALIDATED' else '盘前避雷剔除')}", "tone": "danger", "live_open": aop}
        if ast == "WATCH_ONLY":
            return {"code": "YELLOW", "label": f"🟡 {anote or '仅观察不买入'}", "tone": "warning", "live_open": aop}
        snap_same = str(sn.get("snap_date") or "")[:10] > td
        lo = _safe_float(sn.get("snap_open"))
        vp_it = item.get("verified_plan") if isinstance(item.get("verified_plan"), dict) else {}
        sk_it = str(vp_it.get("strategy_key") or item.get("strategy_key") or "")
        req_open_up = _safe_float(vp_it.get("requires_market_open_up_pct"))
        max_open_up = _safe_float(vp_it.get("max_market_open_up_pct"))
        if req_open_up is None and sk_it == "domestic_mainline":
            req_open_up = 50.0
        if max_open_up is None and sk_it == "domestic_mainline":
            max_open_up = 85.0
        mkt_open_up = pool.get("market_open_up_pct")
        if mkt_open_up is None and isinstance(pool.get("auction_summary"), dict):
            mkt_open_up = (pool.get("auction_summary") or {}).get("market_open_up_pct")
        if mkt_open_up is None:
            mkt_open_up = pool.get("auction_market_open_up_pct")
        sc_it = str(item.get("stock_code") or "").zfill(6)
        lt = evaluate_auction_light(
            track=track, prev_close=cls,
            live_open=lo, live_price=_safe_float(sn.get("snap_price")),
            is_same_day_live=snap_same, verified=ver_mode,
            requires_market_open_up_pct=req_open_up,
            max_market_open_up_pct=max_open_up,
            market_open_up_pct=_safe_float(mkt_open_up),
            gap_up_skip_pct=_safe_float(vp_it.get("gap_up_skip_pct")),
            gap_down_skip_pct=_safe_float(vp_it.get("gap_down_skip_pct")),
            is_20cm=bool(vp_it.get("is_20cm")) or sc_it.startswith(("30", "68")),
        )
        if snap_same and lo:
            lt = {**lt, "live_open": lo}
        return lt

    dragons = []
    for item in dragon_pool_items:
        code = str(item["stock_code"]).zfill(6)
        if code in landmine_map:
            landmines_blocked.append({"stock_code": code, "stock_name": str(item.get("stock_name") or code), "track": item.get("lane_name") or "短线/主线", "reasons": landmine_map[code]})
        cls = float(item.get("close") or 0.0)
        ind = str(item.get("industry") or item.get("mainline_name") or "")
        sn = cand_snap_map.get(code) or {}
        light = _confirmed_or_live_light(item, track="DRAGON", cls=cls, sn=sn)
        hard_stop = float(item.get("stop_loss_price") or item.get("hard_stop_price") or round(cls * 0.94, 2))
        hs, ls, cs = atr_bars.get(code, ([cls * 1.04], [cls * 0.96], [cls]))
        vp_d = item.get("verified_plan") if isinstance(item.get("verified_plan"), dict) else None
        if ver_mode and vp_d:
            atr_sz = compute_atr_sizing(hs, ls, cs, hard_stop, max_risk_pct=1.0, max_single_pct=float(vp_d.get("weight_pct") or single_cap_pct or 12.5), governor_scale=1.0)
            atr_sz["rec_pos_pct"] = round(float(vp_d.get("weight_pct") or 12.5), 1)
        else:
            atr_sz = compute_atr_sizing(hs, ls, cs, hard_stop, max_risk_pct=1.0, max_single_pct=float(single_cap_pct), governor_scale=gov_scale)
        dragons.append({
            "lane": item.get("lane"),
            "lane_name": item.get("lane_name"),
            "style_bucket": item.get("style_bucket") or ("ELASTIC" if item.get("lane") == "short_term" else "STEADY"),
            "style_bucket_label": item.get("style_bucket_label") or ("⚡ 弹性试错" if item.get("lane") == "short_term" else "🛡️ 稳健趋势"),
            "sub_strategy": item.get("sub_strategy"),
            "stock_code": code,
            "stock_name": str(item.get("stock_name") or code),
            "industry": ind,
            "in_mainline": bool(item.get("mainline_name") or ind in top3_mainlines),
            "crowding_overheated": bool((crowding_map.get(ind) or {}).get("overheated")),
            "score": float(item.get("score") or 0.0),
            "close": cls,
            "change_pct": float(item.get("change_pct") or 0.0),
            "amount_yi": float(item.get("amount_yi") or 0.0),
            "turnover_pct": float(sn.get("turn_pct") or 0.0),
            "net_inflow_yi": _safe_float(item.get("net_inflow_yi")),
            "cf5_yi": item.get("cf5_yi"),
            "cf5_ratio_pct": item.get("cf5_ratio_pct"),
            "vol20": item.get("vol20"),
            "role": str(item.get("role") or item.get("lane_name") or ""),
            "reason": str(item.get("reason") or item.get("entry_reason") or ""),
            "trigger": str(item.get("entry_rule") or ""),
            "stop_rule": str((vp_d or {}).get("sell_instruction") or item.get("invalidation_condition") or item.get("exit_rule") or ""),
            "stop_price": item.get("stop_price") or hard_stop,
            "hard_stop": hard_stop,
            "auction_status": item.get("auction_status"),
            "watch_only": bool(item.get("watch_only")),
            "auction_open": item.get("auction_open"),
            "auction_note": item.get("auction_note"),
            "premarket_adjustment": item.get("premarket_adjustment"),
            "wallet": item.get("wallet"),
            "wallet_label": item.get("wallet_label"),
            "strategy_key": item.get("strategy_key"),
            "strategy_label": item.get("strategy_label"),
            "action_tier": item.get("action_tier") or (vp_d or {}).get("action_tier"),
            "tier_badge": item.get("tier_badge") or (vp_d or {}).get("tier_badge"),
            "verified_plan": item.get("verified_plan"),
            "take_profit_1": item.get("take_profit_1"),
            "risk_reward_ratio": item.get("risk_reward_ratio"),
            "action_level": item.get("action_level"),
            "execution_plan": item.get("execution_plan"),
            "drive_nature": item.get("drive_nature"),
            "atr_sizing": atr_sz,
            "auction_light": light,
            "ai_themes": _match_stock_ai_themes(code, str(item.get("stock_name") or code), ind, ai_themes_index),
        })

    pullbacks = []
    for item in pullback_pool_items:
        code = str(item["stock_code"]).zfill(6)
        if code in landmine_map:
            landmines_blocked.append({"stock_code": code, "stock_name": str(item.get("stock_name") or code), "track": item.get("lane_name") or "波段/主升浪", "reasons": landmine_map[code]})
        cls = float(item.get("close") or 0.0)
        ind = str(item.get("industry") or item.get("mainline_name") or "")
        sn = cand_snap_map.get(code) or {}
        light = _confirmed_or_live_light(item, track="PULLBACK", cls=cls, sn=sn)
        hard_stop = float(item.get("stop_loss_price") or item.get("hard_stop_price") or round(cls * 0.94, 2))
        hs, ls, cs = atr_bars.get(code, ([cls * 1.03], [cls * 0.97], [cls]))
        vp_p = item.get("verified_plan") if isinstance(item.get("verified_plan"), dict) else None
        if ver_mode and vp_p:
            atr_sz = compute_atr_sizing(hs, ls, cs, hard_stop, max_risk_pct=1.2, max_single_pct=float(vp_p.get("weight_pct") or single_cap_pct or 10.0), governor_scale=1.0)
            atr_sz["rec_pos_pct"] = round(float(vp_p.get("weight_pct") or 10.0), 1)
            pb_stop_rule = f"止损参考 {hard_stop:.2f} · {vp_p.get('sell_instruction') or '第2日收盘卖出'}"
        else:
            atr_sz = compute_atr_sizing(hs, ls, cs, hard_stop, max_risk_pct=1.2, max_single_pct=float(single_cap_pct), governor_scale=gov_scale)
            tp1 = item.get("take_profit_1")
            rr1 = item.get("risk_reward_ratio")
            pb_stop_rule = (
                f"结构止损 {hard_stop} / 目标 {tp1} / 盈亏比 {rr1}:1"
                if (tp1 is not None and rr1 is not None)
                else str(item.get("invalidation_condition") or item.get("exit_rule") or f"结构止损 {hard_stop}")
            )
        pullbacks.append({
            "lane": item.get("lane"),
            "lane_name": item.get("lane_name"),
            "style_bucket": item.get("style_bucket") or "STEADY",
            "style_bucket_label": item.get("style_bucket_label") or "🛡️ 稳健趋势",
            "sub_strategy": item.get("sub_strategy"),
            "engine": str(item.get("lane") or "swing"),
            "engine_label": f"统一主链 · {item.get('lane_name') or '波段'}",
            "stock_code": code,
            "stock_name": str(item.get("stock_name") or code),
            "industry": ind,
            "in_mainline": bool(item.get("mainline_name") or ind in top3_mainlines),
            "crowding_overheated": bool((crowding_map.get(ind) or {}).get("overheated")),
            "score": float(item.get("score") or 0.0),
            "close": cls,
            "change_pct": float(item.get("change_pct") or 0.0),
            "amount_yi": float(item.get("amount_yi") or 0.0),
            "cf5_yi": item.get("cf5_yi"),
            "cf5_ratio_pct": item.get("cf5_ratio_pct"),
            "vol20": item.get("vol20"),
            "reason": str(item.get("reason") or item.get("entry_reason") or ""),
            "trigger": str(item.get("entry_rule") or ""),
            "stop_rule": pb_stop_rule,
            "stop_price": item.get("stop_price") or hard_stop,
            "hard_stop": hard_stop,
            "auction_status": item.get("auction_status"),
            "watch_only": bool(item.get("watch_only")),
            "auction_open": item.get("auction_open"),
            "auction_note": item.get("auction_note"),
            "premarket_adjustment": item.get("premarket_adjustment"),
            "wallet": item.get("wallet"),
            "wallet_label": item.get("wallet_label"),
            "strategy_key": item.get("strategy_key"),
            "strategy_label": item.get("strategy_label"),
            "action_tier": item.get("action_tier") or (vp_p or {}).get("action_tier"),
            "tier_badge": item.get("tier_badge") or (vp_p or {}).get("tier_badge"),
            "verified_plan": item.get("verified_plan"),
            "take_profit_1": item.get("take_profit_1"),
            "risk_reward_ratio": item.get("risk_reward_ratio"),
            "action_level": item.get("action_level"),
            "execution_plan": item.get("execution_plan"),
            "drive_nature": item.get("drive_nature"),
            "atr_sizing": atr_sz,
            "auction_light": light,
            "ai_themes": _match_stock_ai_themes(code, str(item.get("stock_name") or code), ind, ai_themes_index),
        })

    ai_themes_top = [
        {
            "rank": t.get("rank"),
            "name": t.get("name"),
            "category": t.get("category"),
            "rank_tier": t.get("rank_tier"),
            "score": t.get("score"),
            "status": t.get("status"),
        }
        for t in ai_themes_index[:8]
    ]
    real_holdings_items = [h for h in holdings_diag if h.get("source") != "PAPER_V2"]
    legacy_v2_items = [h for h in holdings_diag if h.get("source") == "PAPER_V2"]
    holding_handoffs = evaluate_holding_handoffs(real_holdings_items, mt)
    from server.engine.verified_strategy import attach_etf_real_holdings_diff
    etf_trend_wallet_view = attach_etf_real_holdings_diff(
        pool.get("etf_trend_wallet") or {},
        real_holdings_items,
        engine=engine,
        trade_date=td,
    )

    miss_dn_cands = [x for x in (dragons + pullbacks) if not x.get("drive_nature") and x.get("stock_code")]
    if miss_dn_cands:
        try:
            from server.engine.verified_strategy import classify_drive_nature as _classify_dn
            c_dn_map = _classify_dn(engine, td, [str(x["stock_code"]).zfill(6) for x in miss_dn_cands])
            for x in miss_dn_cands:
                x["drive_nature"] = c_dn_map.get(str(x["stock_code"]).zfill(6))
        except Exception:
            pass

    all_anom_targets = dragons + pullbacks + real_holdings_items
    all_anom_codes = sorted({str(x["stock_code"]).zfill(6) for x in all_anom_targets if x.get("stock_code")})
    if all_anom_codes:
        try:
            from server.engine.market_behavior_engine import batch_regulatory_anomaly_map

            with engine.connect() as conn:
                anom_map = batch_regulatory_anomaly_map(conn, all_anom_codes, td)
            for x in all_anom_targets:
                sc = str(x.get("stock_code") or "").zfill(6)
                if sc in anom_map:
                    x["regulatory_anomaly"] = anom_map[sc]
        except Exception:
            pass

    ver_mkt_ctx = (pool.get("verified_plan_context") or {}).get("market") if isinstance(pool.get("verified_plan_context"), dict) else {}
    if not isinstance(ver_mkt_ctx, dict):
        ver_mkt_ctx = {}
    mt20_raw = mt.get("market_trend_20d") if isinstance(mt.get("market_trend_20d"), dict) else {}
    if ver_mode and "ew_above_ma20" in ver_mkt_ctx:
        ew_above_val: bool | None = bool(ver_mkt_ctx.get("ew_above_ma20"))
    elif "above_ma20" in mt20_raw and mt20_raw.get("above_ma20") is not None:
        ew_above_val = bool(mt20_raw.get("above_ma20"))
    else:
        ew_above_val = None
    pool_open_up = pool.get("market_open_up_pct")
    if pool_open_up is None and isinstance(pool.get("auction_summary"), dict):
        pool_open_up = (pool.get("auction_summary") or {}).get("market_open_up_pct")
    if pool_open_up is None:
        pool_open_up = pool.get("auction_market_open_up_pct")
    market_mode_guidance = build_market_mode_guidance(
        engine,
        td,
        market_ctx={**ver_mkt_ctx, "total_amount_yi": ver_mkt_ctx.get("total_amount_yi") or amt_yi},
        ew_above_ma20=ew_above_val,
        crash_lock=bool(ver_mkt_ctx.get("crash_lock")),
        icepoint_on=bool(ver_mkt_ctx.get("icepoint_on")),
        market_open_up_pct=_safe_float(pool_open_up, 2),
    )

    payload = {
        "status": "ok",
        "trade_date": td,
        "close_trade_date": str(unified_bundle.get("close_trade_date") or mt.get("close_trade_date") or td),
        "applicable_trade_date": str(unified_bundle.get("applicable_trade_date") or mt.get("applicable_trade_date") or ""),
        "edition": str(pool.get("edition") or "post_close"),
        "stage": str(pool.get("stage") or "PRE_AUCTION_WATCH"),
        "observed_at": str(pool.get("observed_at") or ""),
        "auction_confirmed_at": pool.get("auction_confirmed_at"),
        "data_cutoff_at": str(pool.get("data_cutoff_at") or ""),
        "verified_strategy_version": pool.get("verified_strategy_version"),
        "selection_rule_version": pool.get("selection_rule_version"),
        "selection_rule_current": pool.get("selection_rule_version") == SELECTION_RULE_VERSION,
        "ablation_audit": _pool_rule_audit(pool),
        "market_mode_guidance": market_mode_guidance,
        "decision": pool.get("decision") or {},
        "mainline_radar": pool.get("mainline_radar") or {},
        "etf_trend_wallet": etf_trend_wallet_view,
        "flow_coverage": pool.get("flow_coverage"),
        "action_policy": mt_policy,
        "effective_position_cap_pct": pos_cap_pct,
        "effective_single_cap_pct": single_cap_pct,
        "cap_binding_source": cap_binding_source,
        "cap_binding_label": cap_binding_label,
        "effective_caps": eff_caps,
        "active_styles": list(pool.get("active_styles") or mt_policy.get("active_styles") or []),
        "dormant_styles": list(pool.get("dormant_styles") or mt_policy.get("dormant_styles") or []),
        "style_switch_facts": mt.get("style_switch_facts") or {},
        "daily_playbook": unified_bundle.get("daily_playbook"),
        "live_vs_pool_ledger": unified_bundle.get("live_vs_pool_ledger"),
        "cash_strategy": unified_bundle.get("cash_strategy"),
        "cool_off_guard": unified_bundle.get("cool_off_guard"),
        "sector_concentration_cap_pct": int(pool.get("sector_concentration_cap_pct") or 20),
        "intraday_time_windows": list(pool.get("intraday_time_windows") or []),
        "unified_truth": unified_bundle,
        "holding_handoffs": holding_handoffs,
        "premarket_health": premarket_health,
        "external_gate": external_gate,
        "drawdown_governor": drawdown_governor,
        "landmines_blocked": landmines_blocked,
        "shadow_ledger": shadow_ledger,
        "unified_paper_ledger": unified_paper_ledger,
        "system_ops_health": system_ops_health,
        "market": {
            "up_count": up_cnt,
            "down_count": down_cnt,
            "total_count": total,
            "breadth_pct": breadth_pct,
            "limit_up": limit_up,
            "limit_down": limit_down,
            "total_amount_yi": amt_yi,
            "cycle": cycle,
            "light": market_light,
            "no_trade": market_no_trade,
            "style_route": style_route,
            "position_cap_pct": pos_cap_pct,
            "single_stock_cap_pct": single_cap_pct,
            "headline": headline,
            "nuclear_feedback": [dict(r) for r in nuc_rows],
            "market_trend_20d": (
                {
                    **(dict(mt.get("market_trend_20d") or {})),
                    "above_ma20": bool(((pool.get("verified_plan_context") or {}).get("market") or {}).get("ew_above_ma20")),
                    "bear_gate_active": not bool(((pool.get("verified_plan_context") or {}).get("market") or {}).get("ew_above_ma20")),
                    "label": (
                        "全市场等权指数站上20日线 · 主仓进攻窗口"
                        if ((pool.get("verified_plan_context") or {}).get("market") or {}).get("ew_above_ma20")
                        else "全市场等权指数在20日线下方 · 防守控仓"
                    ),
                }
                if (ver_mode and isinstance(((pool.get("verified_plan_context") or {}).get("market")), dict) and "ew_above_ma20" in ((pool.get("verified_plan_context") or {}).get("market") or {}))
                else (mt.get("market_trend_20d") or {})
            ),
            "defensive_etf_allocation": defensive_etf_alloc,
            "mode_guidance": market_mode_guidance,
        },
        "all_weather": {
            "action": str(mt_policy.get("action_level") or "LIGHT_TRIAL"),
            "action_label": aw_action_label,
            "regime": {
                "cycle": cycle_code,
                "action_level": mt_policy.get("action_level"),
                "position_cap_pct": pos_cap_pct,
                "single_stock_cap_pct": single_cap_pct,
                "cap_binding_source": cap_binding_source,
                "cap_binding_label": cap_binding_label,
            },
            "candidates": pullback_pool_items,
        },
        "sector_rotation": {
            "leading": leading_sectors,
            "lagging": [],
        },
        "playbooks": {
            "dragons": dragons,
            "pullbacks": pullbacks,
        },
        "ai_themes_top": ai_themes_top,
        "holdings_guard": {
            "count": len(real_holdings_items),
            "alert_count": sum(1 for h in real_holdings_items if h["severity"] == "danger"),
            "items": real_holdings_items,
            "legacy_paper_v2_count": len(legacy_v2_items),
            "legacy_paper_v2_items": legacy_v2_items,
        },
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }
    with _CACHE_LOCK:
        _CACHE[cache_key] = (now, live_ver, payload)
        if len(_CACHE) > 24:
            _CACHE.pop(next(iter(_CACHE)))
    _db_cache_write(engine, cache_key, payload, source_version=live_ver)
    return _with_live_quotes(engine, payload, fast=True) if fast else _with_live_quotes(engine, payload)


def diagnose_single_stock(
    engine,
    stock_code: str,
    requested_date: str | None = None,
    *,
    with_ai: bool = False,
) -> dict[str, Any]:
    """Instant (<300ms) actionable stock diagnosis for '明天怎么走'."""
    code = str(stock_code or "").strip()[:6]
    if not code.isdigit() or len(code) != 6:
        return {"status": "error", "error": "请输入 6 位股票代码"}

    with engine.connect() as conn:
        td = _resolve_date(conn, requested_date)
        if not td:
            return {"status": "error", "error": "无可用行情数据"}
        snap = conn.execute(
            text(
                "SELECT short_name, industry, turnover_ratio, main_net_inflow, market_cap "
                "FROM sm_stock_snapshot WHERE stock_code = :c"
            ),
            {"c": code},
        ).mappings().first()
        start_40d = (date.fromisoformat(td) - timedelta(days=50)).isoformat()
        bars = conn.execute(
            text(
                """
                SELECT trade_date, open, high, low, close, volume, amount, change_pct
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0 AND stock_code = :c AND trade_date BETWEEN :s AND :e
                ORDER BY trade_date DESC
                LIMIT 25
                """
            ),
            {"c": code, "s": start_40d, "e": td},
        ).mappings().all()
        if not bars:
            bars = conn.execute(
                text(
                    """
                    SELECT trade_date, open, high, low, close, volume, amount, change_pct
                    FROM sm_etf_kline
                    WHERE k_type = 1 AND adjust_type = 0 AND etf_code = :c AND trade_date BETWEEN :s AND :e
                    ORDER BY trade_date DESC
                    LIMIT 25
                    """
                ),
                {"c": code, "s": start_40d, "e": td},
            ).mappings().all()
            if bars and not snap:
                etf_meta = conn.execute(
                    text("SELECT short_name, asset_class AS industry FROM si_etf_code WHERE etf_code = :c LIMIT 1"),
                    {"c": code},
                ).mappings().first()
                if etf_meta:
                    snap = {"short_name": etf_meta["short_name"], "industry": etf_meta["industry"]}

    if not bars:
        return {"status": "error", "error": f"未找到 {code} 的历史行情"}

    latest = bars[0]
    cls = float(latest["close"] or 0.0)
    opn = float(latest["open"] or cls)
    hi = float(latest["high"] or cls)
    pct = float(latest["change_pct"] or 0.0)
    amt_yi = round(float(latest["amount"] or 0.0) / 1e8, 2)
    closes = [float(b["close"] or 0.0) for b in bars]
    highs = [float(b["high"] or b["close"] or 0.0) for b in bars]
    lows = [float(b["low"] or b["close"] or 0.0) for b in bars]
    vols = [float(b["volume"] or 0.0) for b in bars]

    ma5 = round(float(np.mean(closes[:5])), 2) if len(closes) >= 5 else None
    ma10 = round(float(np.mean(closes[:10])), 2) if len(closes) >= 10 else None
    ma20 = round(float(np.mean(closes[:20])), 2) if len(closes) >= 20 else None
    vr5 = round(vols[0] / float(np.mean(vols[1:6])), 2) if len(vols) >= 6 and np.mean(vols[1:6]) > 0 else None
    chg5 = round((closes[0] / closes[5] - 1.0) * 100.0, 1) if len(closes) > 5 and closes[5] > 0 else None
    chg20 = round((closes[0] / closes[19] - 1.0) * 100.0, 1) if len(closes) >= 20 and closes[19] > 0 else None
    res20 = round(max(highs[:20]), 2) if highs else cls
    boards_6d = sum(1 for b in bars[:6] if float(b["change_pct"] or 0.0) >= 9.5)

    diag = diagnose_holding_bar(
        close=cls, open_px=opn, high=hi, change_pct=pct,
        ma5=ma5, ma20=ma20, vol_ratio_5d=vr5,
        turnover_ratio=_safe_float((snap or {}).get("turnover_ratio")),
        boards_6d=boards_6d,
    )
    support = ma5 if (ma5 and cls >= ma5) else (ma20 or round(cls * 0.96, 2))
    hard_stop = ma20 if (ma20 and cls >= ma20) else round(cls * 0.95, 2)
    atr_sz = compute_atr_sizing(highs, lows, closes, hard_stop, max_risk_pct=1.2, max_single_pct=15.0)
    with engine.connect() as conn:
        lm = screen_landmines(conn, [code], str(latest["trade_date"])[:10])
    landmine_alerts = lm.get(code) or []

    scenarios = [
        f"强剧本（弱转强/放量突破）：明日竞价高开 +1%~+4% 且开盘 15 分钟放量站稳 {max(cls, res20):.2f}，顺势看高一线，沿 5 日线（{ma5 or cls:.2f}）持有。",
        f"中性剧本（缩量回踩低吸）：明日小幅低开或回踩 {support:.2f} 附近明显缩量企稳，按 ATR 建议仓位 ≤{atr_sz.get('rec_pos_pct', 10)}% 试错，不追高。",
        f"弱剧本（破位/高开低走防守）：若高开低走或放量有效跌破 {hard_stop:.2f}，按纪律果断减仓/止损，绝不死扛摊平。",
    ]

    result_doc: dict[str, Any] = {
        "status": "ok",
        "trade_date": str(latest["trade_date"])[:10],
        "stock_code": code,
        "stock_name": str((snap or {}).get("short_name") or code),
        "industry": str((snap or {}).get("industry") or "—"),
        "metrics": {
            "close": round(cls, 2),
            "change_pct": round(pct, 2),
            "amount_yi": amt_yi,
            "turnover_pct": _safe_float((snap or {}).get("turnover_ratio")),
            "net_inflow_yi": _safe_float(float((snap or {}).get("main_net_inflow") or 0) / 1e8),
            "ma5": ma5,
            "ma10": ma10,
            "ma20": ma20,
            "vol_ratio_5d": vr5,
            "chg_5d_pct": chg5,
            "chg_20d_pct": chg20,
            "resistance_20d": res20,
            "support_ref": round(support, 2),
            "hard_stop": round(hard_stop, 2),
            "boards_6d": boards_6d,
            "atr_pct": atr_sz.get("atr_pct"),
            "rec_pos_pct": atr_sz.get("rec_pos_pct"),
        },
        "landmine_alerts": landmine_alerts,
        "diagnosis": diag,
        "scenarios": scenarios,
        "real_order_authority": False,
    }
    if with_ai:
        try:
            import json as _json
            from server.engine.ai_copilot import generate_local_llm_text

            ai_txt, ai_src, ai_mdl = generate_local_llm_text(
                "以下是该股最新真实量化数据，请用 3 句极简大白话给出【走势定性】【买点/持仓处理】【硬止损红线】，总字数 150 字以内，严禁编造数据：\n"
                + _json.dumps(
                    {
                        "code": code,
                        "name": result_doc["stock_name"],
                        "industry": result_doc["industry"],
                        "trade_date": result_doc["trade_date"],
                        "metrics": result_doc["metrics"],
                        "diagnosis": diag,
                        "landmines": landmine_alerts,
                    },
                    ensure_ascii=False,
                ),
                system_instruction="你是 A 股实战交易参谋，直接讲人话、给清晰价格纪律，不写废话。",
                timeout_sec=30,
            )
            result_doc["ai_verdict"] = {"text": ai_txt, "source": ai_src, "model": ai_mdl}
        except Exception as exc:
            result_doc["ai_verdict"] = {"text": "", "source": "unavailable", "note": str(exc)[:80]}
    return result_doc
