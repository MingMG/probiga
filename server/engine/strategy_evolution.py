"""Living Pool Lifecycle, Calibrated A/B/C Scenario Probabilities, and Bounded Self-Evolution Engine.

Single source of truth for:
1. Calibrated A/B/C daily scenario probabilities (Bayesian blend of cycle prior + historical transitions).
2. Daily self-review scorecard + Fast/Slow dual-layer adaptive lane weights (strictly bounded [0.70, 1.30])
   + Pitfall memory + Shadow Baseline Control Group with automatic 10-day underperformance rollback
   + Human-Machine co-evolution (user's real buys vs skipped pool picks).
3. Unified Living Pool API payload (real/paper in-car + multi-day continuous tracking + today's new entries
   + exited/eliminated items with manual kick/restore persistence).

NOTE: Strictly read/research/weight-calibration only. Never touches real broker execution or auto-order gates.
"""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timedelta, timezone
from typing import Any, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine

EVOLUTION_STATE_KEY = "_strategy_evolution_state"
LIVING_POOL_KICKS_KEY = "_living_pool_kicks"
ACTION_POOL_KEY = "_daily_action_pool"
PLAYBOOK_HISTORY_KEY = "_daily_playbook_history"
EVOLUTION_SCHEMA = "probiga.strategy-evolution.v1"

LANES: tuple[str, ...] = ("short_term", "mainline", "swing", "main_wave")
LANE_META: dict[str, dict[str, str]] = {
    "short_term": {"label": "⚡ 短线", "group": "弹性试错", "bucket": "ELASTIC"},
    "mainline": {"label": "⚡ 主线", "group": "弹性试错", "bucket": "ELASTIC"},
    "swing": {"label": "🛡️ 波段", "group": "稳健趋势", "bucket": "STEADY"},
    "main_wave": {"label": "🛡️ 主升浪", "group": "稳健趋势", "bucket": "STEADY"},
}
WEIGHT_MIN = 0.70
WEIGHT_MAX = 1.30
AUTO_WEIGHT_EVOLUTION_FROZEN = True
AUTO_ROLLBACK_STREAK = 10
MAX_EVOLUTION_DAYS = 90
MAX_VERSIONS = 40


def _now_shanghai() -> datetime:
    return datetime.now(timezone(timedelta(hours=8)))


def _safe_float(v: Any, default: float | None = None) -> float | None:
    try:
        if v is None or v == "":
            return default
        f = float(v)
        return f if math.isfinite(f) else default
    except (TypeError, ValueError):
        return default


def _kv_read(engine: Engine, key: str) -> dict[str, Any] | None:
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT config_json FROM st_strategy_center_config WHERE strategy_key = :k LIMIT 1"),
                {"k": key},
            ).fetchone()
        if not row or not row[0]:
            return None
        data = json.loads(row[0]) if isinstance(row[0], str) else row[0]
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _kv_write(engine: Engine, key: str, payload: dict[str, Any], *, updated_by: str = "strategy_evolution") -> None:
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO st_strategy_center_config (strategy_key, config_json, version, updated_by, updated_at)
                VALUES (:k, :j, 1, :u, NOW())
                ON DUPLICATE KEY UPDATE
                    config_json = VALUES(config_json),
                    version = COALESCE(version, 0) + 1,
                    updated_by = VALUES(updated_by),
                    updated_at = NOW()
                """
            ),
            {"k": key, "j": raw, "u": updated_by},
        )


def _normalize_lane(raw_lane: Any, style_bucket: Any = "") -> str:
    s = str(raw_lane or "").strip().lower()
    if s in LANES:
        return s
    if "主线" in s or "mainline" in s:
        return "mainline"
    if "主升" in s or "main_wave" in s or "uptrend" in s:
        return "main_wave"
    if "波段" in s or "swing" in s or "pullback" in s:
        return "swing"
    if "短线" in s or "short" in s or "dragon" in s:
        return "short_term"
    return "short_term" if str(style_bucket or "").upper() == "ELASTIC" else "swing"


# ---------------------------------------------------------------------------
# 1. Calibrated A/B/C Scenario Probabilities
# ---------------------------------------------------------------------------

def compute_scenario_probabilities(
    *,
    cycle: str,
    metrics: Mapping[str, Any],
    facts: Mapping[str, Any],
    mainlines_count: int,
    history_by_date: Mapping[str, Mapping[str, Any]] | None = None,
    global_macro_tilt: str = "NEUTRAL",
) -> dict[str, Any]:
    """Compute calibrated A/B/C probabilities summing to 100% with honest sample-size labeling."""
    cyc = str(cycle or "").upper()
    up_pct = _safe_float(metrics.get("up_coverage_pct"), 50.0) or 50.0
    rot_chaos = bool(facts.get("rotation_chaos"))
    hud_col = bool(facts.get("huddle_collapse"))

    # Cycle-based transparent prior (A=顺势发酵, B=风格切换, C=缩量不及预期)
    prior_map: dict[str, tuple[float, float, float]] = {
        "START": (0.48, 0.27, 0.25),
        "FERMENT": (0.52, 0.28, 0.20),
        "CLIMAX": (0.28, 0.42, 0.30),
        "DIVERGENCE": (0.32, 0.38, 0.30),
        "EBB": (0.22, 0.28, 0.50),
        "ICE": (0.35, 0.25, 0.40),
    }
    p_a, p_b, p_c = prior_map.get(cyc, (0.36, 0.30, 0.34))

    # Observable state adjustments (bounded, no look-ahead)
    if mainlines_count >= 1 and not rot_chaos:
        p_a += 0.06
        p_c -= 0.06
    elif rot_chaos:
        p_c += 0.08
        p_a -= 0.08
    if hud_col:
        p_b += 0.12
        p_a -= 0.08
        p_c -= 0.04
    if up_pct >= 60.0:
        p_a += 0.05
        p_c -= 0.05
    elif up_pct < 30.0:
        p_c += 0.05
        p_a -= 0.05
    tilt = str(global_macro_tilt or "").upper()
    if tilt == "BEARISH":
        p_c += 0.07
        p_a -= 0.07
    elif tilt == "BULLISH":
        p_a += 0.05
        p_c -= 0.05

    p_a, p_b, p_c = max(0.08, p_a), max(0.08, p_b), max(0.08, p_c)
    s0 = p_a + p_b + p_c
    p_a, p_b, p_c = p_a / s0, p_b / s0, p_c / s0

    # Historical transition counts for the same cycle from playbook history
    counts = {"A": 0, "B": 0, "C": 0}
    if history_by_date:
        dates = sorted(history_by_date.keys())
        for i in range(1, len(dates)):
            prev_doc = history_by_date.get(dates[i - 1]) or {}
            cur_doc = history_by_date.get(dates[i]) or {}
            prev_cyc = str(prev_doc.get("cycle") or "").upper()
            matched = str((cur_doc.get("postmortem") or {}).get("matched_scenario") or "").upper()
            if prev_cyc == cyc and matched in counts:
                counts[matched] += 1

    n_samples = counts["A"] + counts["B"] + counts["C"]
    prior_strength = 10.0
    post_a = (p_a * prior_strength + counts["A"]) / (prior_strength + n_samples)
    post_b = (p_b * prior_strength + counts["B"]) / (prior_strength + n_samples)
    post_c = (p_c * prior_strength + counts["C"]) / (prior_strength + n_samples)

    # Convert to integer percentages guaranteed to sum to 100
    raw_pcts = {"A": post_a * 100.0, "B": post_b * 100.0, "C": post_c * 100.0}
    int_pcts = {k: int(round(v)) for k, v in raw_pcts.items()}
    diff = 100 - sum(int_pcts.values())
    if diff != 0:
        top_k = max(raw_pcts, key=lambda k: raw_pcts[k])
        int_pcts[top_k] += diff

    ranked = sorted(["A", "B", "C"], key=lambda k: (-int_pcts[k], k))
    role_map = {ranked[0]: "主推", ranked[1]: "次选", ranked[2]: "防守"}
    if n_samples >= 20:
        cal_label = f"历史校准概率（同周期样本 {n_samples} 天）"
        cal_status = "CALIBRATED"
    elif n_samples > 0:
        cal_label = f"模型参考概率（同周期样本 {n_samples} 天积累中）"
        cal_status = "ACCUMULATING"
    else:
        cal_label = "模型先验参考（历史样本积累中）"
        cal_status = "PRIOR_ONLY"

    return {
        "probs": int_pcts,
        "roles": role_map,
        "sample_count": n_samples,
        "historical_counts": counts,
        "calibration_status": cal_status,
        "calibration_label": cal_label,
        "summary": f"剧本A {int_pcts['A']}% · 剧本B {int_pcts['B']}% · 剧本C {int_pcts['C']}%（{cal_label}）",
    }


# ---------------------------------------------------------------------------
# 2. Bounded Fast+Slow Self-Evolution Engine & Shadow Baseline Control Group
# ---------------------------------------------------------------------------

def get_active_lane_weights(engine: Engine) -> dict[str, float]:
    """Return active lane weights. Frozen at 1.0x while verified rules are locked."""
    if AUTO_WEIGHT_EVOLUTION_FROZEN:
        return {lane: 1.0 for lane in LANES}
    state = _kv_read(engine, EVOLUTION_STATE_KEY) or {}
    w = state.get("lane_weights") or {}
    return {
        lane: round(max(WEIGHT_MIN, min(WEIGHT_MAX, float(_safe_float(w.get(lane), 1.0) or 1.0))), 3)
        for lane in LANES
    }


def _fetch_kline_bars_for_date(engine: Engine, codes: Sequence[str], trade_date: str) -> dict[str, dict[str, float]]:
    clean = sorted({str(c).zfill(6) for c in codes if c})
    if not clean or not trade_date:
        return {}
    out: dict[str, dict[str, float]] = {}
    placeholders = ", ".join(f":c{i}" for i in range(len(clean)))
    params: dict[str, Any] = {"td": trade_date}
    for i, c in enumerate(clean):
        params[f"c{i}"] = c
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                f"""
                SELECT stock_code, open, high, low, close, change_pct
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0
                  AND trade_date = :td
                  AND stock_code IN ({placeholders})
                """
            ),
            params,
        ).mappings().all()
    for r in rows:
        code = str(r["stock_code"]).zfill(6)
        out[code] = {
            "open": float(r["open"] or 0.0),
            "high": float(r["high"] or 0.0),
            "low": float(r["low"] or 0.0),
            "close": float(r["close"] or 0.0),
            "change_pct": float(r["change_pct"] or 0.0),
        }
    return out


def _evaluate_human_vs_pool(
    engine: Engine,
    pool_by_date: Mapping[str, Mapping[str, Any]],
    *,
    as_of_date: str,
) -> dict[str, Any]:
    """Compare user's real buys in st_trade_flow vs skipped pool candidates over recent 30 days."""
    try:
        start_d = (date.fromisoformat(as_of_date) - timedelta(days=45)).isoformat()
    except Exception:
        return {"status": "NO_DATA", "by_lane": {}, "summary": "暂无近期交割对照样本"}

    try:
        with engine.connect() as conn:
            buys = conn.execute(
                text(
                    """
                    SELECT stock_code, short_name, price AS trade_price, shares AS trade_shares, trans_date AS td
                    FROM st_trade_flow
                    WHERE LOWER(COALESCE(trans_type, '')) = 'buy'
                      AND COALESCE(source, '') != 'simulation'
                      AND trans_date BETWEEN :s AND :e
                    ORDER BY trans_date DESC, id DESC
                    LIMIT 120
                    """
                ),
                {"s": start_d, "e": as_of_date},
            ).mappings().all()
    except Exception:
        buys = []

    if not buys:
        return {"status": "NO_TRADES", "by_lane": {}, "summary": "近30日暂无实盘买入记录，积累后自动开启人机共进化对比"}

    # Map stock_code -> latest lane seen in recent pools
    code_lane: dict[str, str] = {}
    for d in sorted(pool_by_date.keys())[-30:]:
        pdoc = pool_by_date.get(d) or {}
        pc = (pdoc.get("editions") or {}).get("post_close") or pdoc.get("post_close") or pdoc
        for it in (pc.get("flat_items") or []):
            c = str(it.get("stock_code") or "").zfill(6)
            if c:
                code_lane[c] = _normalize_lane(it.get("lane"), it.get("style_bucket"))

    codes = list({str(b["stock_code"]).zfill(6) for b in buys if b.get("stock_code")})
    latest_bars = _fetch_kline_bars_for_date(engine, codes, as_of_date)

    by_lane: dict[str, dict[str, Any]] = {}
    pool_matched_rets: list[float] = []
    self_pick_rets: list[float] = []
    for b in buys:
        c = str(b.get("stock_code") or "").zfill(6)
        px = _safe_float(b.get("trade_price"))
        cur = latest_bars.get(c, {}).get("close")
        if not px or px <= 0 or not cur or cur <= 0:
            continue
        ret = (cur / px - 1.0) * 100.0
        lane = code_lane.get(c)
        if lane:
            pool_matched_rets.append(ret)
            bucket = by_lane.setdefault(lane, {"label": LANE_META[lane]["label"], "count": 0, "wins": 0, "rets": []})
            bucket["count"] += 1
            if ret > 0:
                bucket["wins"] += 1
            bucket["rets"].append(ret)
        else:
            self_pick_rets.append(ret)

    clean_lanes: dict[str, Any] = {}
    best_lane = None
    best_avg = -999.0
    for lane, b in by_lane.items():
        avg_r = round(sum(b["rets"]) / len(b["rets"]), 2)
        wr = round(b["wins"] * 100.0 / b["count"], 1)
        clean_lanes[lane] = {"label": b["label"], "count": b["count"], "win_rate_pct": wr, "avg_ret_pct": avg_r}
        if avg_r > best_avg:
            best_avg = avg_r
            best_lane = b["label"]

    summary = (
        f"近30日实盘命中票池 {len(pool_matched_rets)} 笔（均收益 {sum(pool_matched_rets)/len(pool_matched_rets):+.2f}%），"
        f"自选买票 {len(self_pick_rets)} 笔"
        + (f"（均收益 {sum(self_pick_rets)/len(self_pick_rets):+.2f}%）" if self_pick_rets else "")
        + (f"；你最顺手的赛道：{best_lane}（均 {best_avg:+.2f}%）" if best_lane else "")
    ) if pool_matched_rets else f"近30日实盘买入 {len(self_pick_rets)} 笔（暂未与票池重合，积累后自动对比）"

    return {
        "status": "READY",
        "pool_matched_count": len(pool_matched_rets),
        "self_pick_count": len(self_pick_rets),
        "by_lane": clean_lanes,
        "summary": summary,
    }


def evaluate_and_evolve_daily(
    engine: Engine,
    trade_date: str,
    *,
    persist: bool = True,
) -> dict[str, Any]:
    """Run idempotent daily self-review + bounded fast/slow weight evolution + shadow baseline control."""
    td = str(trade_date or "").strip()[:10]
    state = _kv_read(engine, EVOLUTION_STATE_KEY) or {
        "schema": EVOLUTION_SCHEMA,
        "lane_weights": {k: 1.0 for k in LANES},
        "pitfall_tags": {},
        "shadow_baseline": {
            "evolved_nav": 1.0,
            "baseline_nav": 1.0,
            "underperform_streak": 0,
            "auto_rollbacks": 0,
            "curve": [],
        },
        "by_date": {},
        "versions": [],
    }

    by_date: dict[str, dict[str, Any]] = dict(state.get("by_date") or {})
    pool_doc = _kv_read(engine, ACTION_POOL_KEY) or {}
    pool_by_date: dict[str, Any] = dict(pool_doc.get("by_date") or {})
    pb_doc = _kv_read(engine, PLAYBOOK_HISTORY_KEY) or {}
    pb_by_date: dict[str, Any] = dict(pb_doc.get("by_date") or {})

    if not td:
        all_dates = sorted(set(pool_by_date.keys()) | set(pb_by_date.keys()))
        td = all_dates[-1] if all_dates else _now_shanghai().strftime("%Y-%m-%d")

    # Already evaluated for this exact trade_date -> return refreshed human view without double-compounding NAV
    if td in by_date and by_date[td].get("evaluated"):
        from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION

        changed = False
        if state.get("verified_strategy_version") != VERIFIED_STRATEGY_VERSION:
            state["verified_strategy_version"] = VERIFIED_STRATEGY_VERSION
            changed = True
        if state.get("auto_weight_evolution_frozen") != AUTO_WEIGHT_EVOLUTION_FROZEN:
            state["auto_weight_evolution_frozen"] = AUTO_WEIGHT_EVOLUTION_FROZEN
            changed = True
        if AUTO_WEIGHT_EVOLUTION_FROZEN:
            locked_w = {k: 1.0 for k in LANES}
            if state.get("lane_weights") != locked_w:
                state["lane_weights"] = locked_w
                changed = True
            if isinstance(state.get("lane_summary"), dict):
                for k in LANES:
                    if k in state["lane_summary"] and state["lane_summary"][k].get("weight") != 1.0:
                        state["lane_summary"][k]["weight"] = 1.0
                        changed = True
            raw_pt = state.get("pitfall_tags")
            pt_iter = raw_pt.values() if isinstance(raw_pt, dict) else (raw_pt or [])
            for tag in pt_iter:
                if isinstance(tag, dict) and float(tag.get("score_penalty") or 0.0) != 0.0:
                    tag["score_penalty"] = 0.0
                    changed = True
        state["human_vs_pool"] = _evaluate_human_vs_pool(engine, pool_by_date, as_of_date=td)
        if changed and persist:
            _kv_write(engine, EVOLUTION_STATE_KEY, state, updated_by="strategy_evolution_freeze")
        return state

    prior_pool_dates = [d for d in sorted(pool_by_date.keys()) if d < td]
    prev_td = prior_pool_dates[-1] if prior_pool_dates else ""

    prev_weights = {
        lane: round(max(WEIGHT_MIN, min(WEIGHT_MAX, float(_safe_float((state.get("lane_weights") or {}).get(lane), 1.0) or 1.0))), 3)
        for lane in LANES
    }

    # --- A. Yesterday Pool Real T+1 Autopsy ---
    stock_results: list[dict[str, Any]] = []
    lane_today: dict[str, list[float]] = {k: [] for k in LANES}
    tag_today: list[tuple[str, float]] = []

    if prev_td:
        prev_pool_entry = pool_by_date.get(prev_td) or {}
        prev_eds = prev_pool_entry.get("editions") if isinstance(prev_pool_entry.get("editions"), dict) else {}
        prev_pc = prev_eds.get("premarket") or prev_eds.get("post_close") or prev_pool_entry.get("post_close") or prev_pool_entry
        prev_items = [x for x in (prev_pc.get("flat_items") or []) if not x.get("watch_only") and str(x.get("stage") or "") != "PREMARKET_EXCLUDED"]
        codes = [str(x.get("stock_code") or "").zfill(6) for x in prev_items if x.get("stock_code")]
        today_bars = _fetch_kline_bars_for_date(engine, codes, td)

        for it in prev_items:
            c = str(it.get("stock_code") or "").zfill(6)
            bar = today_bars.get(c)
            prev_close = _safe_float(it.get("close"))
            if not bar or not prev_close or prev_close <= 0:
                continue
            opn, cls = bar["open"], bar["close"]
            # Exclude unbuyable one-word limit-up opens (open >= prev_close * 1.095)
            tradable = opn > 0 and (opn < prev_close * 1.095)
            ret_pct = round(((cls / opn) - 1.0) * 100.0, 2) if (tradable and opn > 0) else round(bar["change_pct"], 2)
            lane = _normalize_lane(it.get("lane"), it.get("style_bucket"))
            vp_tag = str(it.get("volume_price_tag") or "").strip()
            stock_results.append({
                "stock_code": c,
                "stock_name": str(it.get("stock_name") or c),
                "lane": lane,
                "tradable": tradable,
                "prev_close": round(prev_close, 2),
                "open": round(opn, 2),
                "close": round(cls, 2),
                "t1_ret_pct": ret_pct,
                "close_chg_pct": round(bar["change_pct"], 2),
                "volume_price_tag": vp_tag,
            })
            if tradable:
                lane_today[lane].append(ret_pct)
                if vp_tag:
                    tag_today.append((f"{lane}:{vp_tag}", ret_pct))

    tradable_rows = [r for r in stock_results if r["tradable"]]
    wins = sum(1 for r in tradable_rows if r["t1_ret_pct"] > 0)
    win_rate = round(wins * 100.0 / len(tradable_rows), 1) if tradable_rows else None
    avg_ret = round(sum(r["t1_ret_pct"] for r in tradable_rows) / len(tradable_rows), 2) if tradable_rows else None

    # --- B. Scenario Probability Accuracy ---
    today_pb = pb_by_date.get(td) or {}
    matched_sc = str((today_pb.get("postmortem") or {}).get("matched_scenario") or "NONE").upper()
    prev_pb = pb_by_date.get(prev_td) or {} if prev_td else {}
    prev_probs = ((prev_pb.get("scenario_probabilities") or {}).get("probs") or {})
    scenario_hit = None
    brier = None
    if matched_sc in ("A", "B", "C") and prev_probs:
        top_pred = max(["A", "B", "C"], key=lambda k: float(prev_probs.get(k, 0)))
        scenario_hit = (top_pred == matched_sc)
        brier = round(
            sum(((float(prev_probs.get(k, 33.3)) / 100.0) - (1.0 if k == matched_sc else 0.0)) ** 2 for k in ("A", "B", "C")),
            4,
        )

    day_rec = {
        "trade_date": td,
        "prev_pool_date": prev_td,
        "evaluated": bool(tradable_rows or matched_sc in ("A", "B", "C")),
        "pool_total": len(stock_results),
        "tradable_count": len(tradable_rows),
        "win_count": wins,
        "win_rate_pct": win_rate,
        "avg_t1_ret_pct": avg_ret,
        "lane_returns": {k: [round(x, 2) for x in v] for k, v in lane_today.items() if v},
        "tag_returns": [[t, round(r, 2)] for t, r in tag_today],
        "matched_scenario": matched_sc,
        "scenario_hit": scenario_hit,
        "brier_score": brier,
        "stock_results": stock_results[:12],
    }
    by_date[td] = day_rec

    # --- C. Fast + Slow Dual-Layer Adaptive Lane Weights ---
    recent_20 = [by_date[d] for d in sorted(by_date.keys())[-20:]]
    recent_3 = recent_20[-3:]
    new_weights = dict(prev_weights)
    changes_log: list[str] = []
    fast_alerts: list[str] = []

    for lane in LANES:
        rets_20: list[float] = []
        for rec in recent_20:
            rets_20.extend(rec.get("lane_returns", {}).get(lane) or [])
        rets_3: list[float] = []
        for rec in recent_3:
            rets_3.extend(rec.get("lane_returns", {}).get(lane) or [])
        rets_1 = lane_today.get(lane) or []

        target_w = prev_weights[lane]
        # Slow layer (20d structural edge)
        if len(rets_20) >= 5:
            wr_20 = sum(1 for x in rets_20 if x > 0) * 100.0 / len(rets_20)
            avg_20 = sum(rets_20) / len(rets_20)
            slow_delta = max(-0.20, min(0.25, ((wr_20 - 50.0) / 100.0) * 0.40 + max(-3.0, min(3.0, avg_20)) * 0.05))
            target_w = round(1.0 + slow_delta, 3)

        # Fast layer (style switch / sudden negative premium brake)
        if len(rets_1) >= 2:
            wr_1 = sum(1 for x in rets_1 if x > 0) * 100.0 / len(rets_1)
            avg_1 = sum(rets_1) / len(rets_1)
            if avg_1 <= -1.5 and wr_1 < 35.0:
                target_w = min(target_w, prev_weights[lane]) - 0.15
                fast_alerts.append(f"{LANE_META[lane]['label']} 昨日负溢价（均 {avg_1:+.2f}% / 胜率 {wr_1:.0f}%），快层触发即时降权刹车")
        elif len(rets_3) >= 4:
            avg_3 = sum(rets_3) / len(rets_3)
            if avg_3 <= -1.2:
                target_w = min(target_w, prev_weights[lane] - 0.08)
                fast_alerts.append(f"{LANE_META[lane]['label']} 近3日连续走弱（均 {avg_3:+.2f}%），快层收紧权重")

        bounded_w = round(max(WEIGHT_MIN, min(WEIGHT_MAX, target_w)), 3)
        if AUTO_WEIGHT_EVOLUTION_FROZEN:
            # Verified dual-wallet rules stay frozen at 1.0x; record alerts without mutating live selection.
            new_weights[lane] = 1.0
        else:
            if abs(bounded_w - prev_weights[lane]) >= 0.01:
                changes_log.append(f"{LANE_META[lane]['label']}: {prev_weights[lane]:.2f}x → {bounded_w:.2f}x")
            new_weights[lane] = bounded_w

    # --- D. Pitfall Memory (observation-only while verified rules are frozen) ---
    tag_stats: dict[str, list[float]] = {}
    for rec in recent_20:
        for pair in (rec.get("tag_returns") or []):
            if isinstance(pair, (list, tuple)) and len(pair) == 2:
                tag_stats.setdefault(str(pair[0]), []).append(float(pair[1]))
    pitfall_tags: dict[str, dict[str, Any]] = {}
    for tag_key, rets in tag_stats.items():
        if len(rets) >= 5:
            wr_t = sum(1 for x in rets if x > 0) * 100.0 / len(rets)
            avg_t = sum(rets) / len(rets)
            if wr_t < 30.0 and avg_t < -0.5:
                pitfall_tags[tag_key] = {
                    "samples": len(rets),
                    "win_rate_pct": round(wr_t, 1),
                    "avg_ret_pct": round(avg_t, 2),
                    "score_penalty": 0.0 if AUTO_WEIGHT_EVOLUTION_FROZEN else -4.0,
                    "label": f"⚠️ 近期吃面观察（近20日 {len(rets)}次 胜率{wr_t:.0f}%，仅提醒不改规则）" if AUTO_WEIGHT_EVOLUTION_FROZEN else f"⚠️ 近期吃面陷阱（近20日 {len(rets)}次 胜率{wr_t:.0f}%）",
                }

    # --- E. Shadow Baseline Control Group & Auto-Rollback ---
    sb = dict(state.get("shadow_baseline") or {})
    evolved_nav = float(_safe_float(sb.get("evolved_nav"), 1.0) or 1.0)
    baseline_nav = float(_safe_float(sb.get("baseline_nav"), 1.0) or 1.0)
    streak = int(sb.get("underperform_streak") or 0)
    auto_rollbacks = int(sb.get("auto_rollbacks") or 0)
    curve = list(sb.get("curve") or [])
    auto_rollback_now = False

    if tradable_rows:
        base_ret = sum(r["t1_ret_pct"] for r in tradable_rows) / len(tradable_rows)
        w_sum = sum(prev_weights.get(r["lane"], 1.0) for r in tradable_rows)
        evo_ret = (
            sum(r["t1_ret_pct"] * prev_weights.get(r["lane"], 1.0) for r in tradable_rows) / w_sum
            if w_sum > 0 else base_ret
        )
        # Assume conservative 30% portfolio deployment for NAV curve readability
        baseline_nav = round(baseline_nav * (1.0 + (base_ret / 100.0) * 0.30), 4)
        evolved_nav = round(evolved_nav * (1.0 + (evo_ret / 100.0) * 0.30), 4)
        if evolved_nav < baseline_nav - 0.0001:
            streak += 1
        else:
            streak = 0
        curve = [c for c in curve if c.get("date") != td]
        curve.append({
            "date": td,
            "evolved_nav": evolved_nav,
            "baseline_nav": baseline_nav,
            "evolved_day_pct": round(evo_ret, 2),
            "baseline_day_pct": round(base_ret, 2),
        })
        curve = curve[-60:]

        if streak >= AUTO_ROLLBACK_STREAK:
            new_weights = {k: 1.0 for k in LANES}
            streak = 0
            auto_rollbacks += 1
            auto_rollback_now = True
            changes_log.append(f"🛡️ 触发影子对照自动回退（连续 {AUTO_ROLLBACK_STREAK} 日跑输基准，全部权重重置为 1.00x）")

    versions = list(state.get("versions") or [])
    if changes_log or fast_alerts or auto_rollback_now or not versions:
        ver_id = f"v{len(versions) + 1}"
        versions.append({
            "version": ver_id,
            "trade_date": td,
            "updated_at": _now_shanghai().strftime("%Y-%m-%d %H:%M:%S"),
            "weights_before": prev_weights,
            "weights_after": new_weights,
            "changes": changes_log or ["初始化/维持当前权重（无显著偏移）"],
            "fast_alerts": fast_alerts,
            "auto_rollback": auto_rollback_now,
            "day_win_rate_pct": win_rate,
            "day_avg_ret_pct": avg_ret,
        })
        versions = versions[-MAX_VERSIONS:]

    # Rolling 20-day lane summary & scenario accuracy summary
    lane_summary: dict[str, Any] = {}
    for lane in LANES:
        r20: list[float] = []
        r5: list[float] = []
        for idx, rec in enumerate(recent_20):
            vals = rec.get("lane_returns", {}).get(lane) or []
            r20.extend(vals)
            if idx >= len(recent_20) - 5:
                r5.extend(vals)
        lane_summary[lane] = {
            "label": LANE_META[lane]["label"],
            "group": LANE_META[lane]["group"],
            "weight": new_weights[lane],
            "samples_20d": len(r20),
            "win_rate_20d_pct": round(sum(1 for x in r20 if x > 0) * 100.0 / len(r20), 1) if r20 else None,
            "avg_ret_20d_pct": round(sum(r20) / len(r20), 2) if r20 else None,
            "samples_5d": len(r5),
            "win_rate_5d_pct": round(sum(1 for x in r5 if x > 0) * 100.0 / len(r5), 1) if r5 else None,
            "avg_ret_5d_pct": round(sum(r5) / len(r5), 2) if r5 else None,
        }

    sc_hits = [rec["scenario_hit"] for rec in recent_20 if rec.get("scenario_hit") is not None]
    sc_briers = [rec["brier_score"] for rec in recent_20 if rec.get("brier_score") is not None]
    scenario_summary = {
        "samples_20d": len(sc_hits),
        "hit_rate_20d_pct": round(sum(1 for x in sc_hits if x) * 100.0 / len(sc_hits), 1) if sc_hits else None,
        "avg_brier_20d": round(sum(sc_briers) / len(sc_briers), 4) if sc_briers else None,
    }

    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION

    trimmed_by_date = {k: by_date[k] for k in sorted(by_date.keys())[-MAX_EVOLUTION_DAYS:]}
    next_state = {
        "schema": EVOLUTION_SCHEMA,
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "auto_weight_evolution_frozen": AUTO_WEIGHT_EVOLUTION_FROZEN,
        "trade_date": td,
        "updated_at": _now_shanghai().strftime("%Y-%m-%d %H:%M:%S"),
        "lane_weights": new_weights,
        "lane_summary": lane_summary,
        "pitfall_tags": pitfall_tags,
        "fast_alerts": fast_alerts,
        "scenario_accuracy": scenario_summary,
        "shadow_baseline": {
            "evolved_nav": evolved_nav,
            "baseline_nav": baseline_nav,
            "alpha_pct": round((evolved_nav - baseline_nav) * 100.0, 2),
            "underperform_streak": streak,
            "auto_rollback_threshold": AUTO_ROLLBACK_STREAK,
            "auto_rollbacks": auto_rollbacks,
            "curve": curve,
        },
        "human_vs_pool": _evaluate_human_vs_pool(engine, pool_by_date, as_of_date=td),
        "latest_day": day_rec,
        "by_date": trimmed_by_date,
        "versions": versions,
    }
    if persist:
        _kv_write(engine, EVOLUTION_STATE_KEY, next_state, updated_by="strategy_evolution")
    return next_state


def rollback_evolution_weights(engine: Engine, *, reason: str = "用户手动一键回滚至基准权重") -> dict[str, Any]:
    """One-click rollback of all adaptive lane weights to 1.00x baseline."""
    state = _kv_read(engine, EVOLUTION_STATE_KEY) or {
        "schema": EVOLUTION_SCHEMA,
        "lane_weights": {k: 1.0 for k in LANES},
        "versions": [],
    }
    prev_w = dict(state.get("lane_weights") or {k: 1.0 for k in LANES})
    reset_w = {k: 1.0 for k in LANES}
    versions = list(state.get("versions") or [])
    versions.append({
        "version": f"v{len(versions) + 1}",
        "trade_date": str(state.get("trade_date") or _now_shanghai().strftime("%Y-%m-%d")),
        "updated_at": _now_shanghai().strftime("%Y-%m-%d %H:%M:%S"),
        "weights_before": prev_w,
        "weights_after": reset_w,
        "changes": [f"↩️ {reason}（全部赛道重置为 1.00x）"],
        "fast_alerts": [],
        "auto_rollback": False,
    })
    state["lane_weights"] = reset_w
    if isinstance(state.get("lane_summary"), dict):
        for k in LANES:
            if k in state["lane_summary"]:
                state["lane_summary"][k]["weight"] = 1.0
    if isinstance(state.get("shadow_baseline"), dict):
        state["shadow_baseline"]["underperform_streak"] = 0
    state["versions"] = versions[-MAX_VERSIONS:]
    state["updated_at"] = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    _kv_write(engine, EVOLUTION_STATE_KEY, state, updated_by="strategy_evolution_rollback")
    return {"status": "ok", "lane_weights": reset_w, "version": versions[-1]["version"]}


# ---------------------------------------------------------------------------
# 3. Unified Living Pool Builder + Manual Kick / Restore
# ---------------------------------------------------------------------------

def kick_living_pool_stock(engine: Engine, stock_code: str, *, stock_name: str = "", reason: str = "手动踢出观察池") -> dict[str, Any]:
    code = str(stock_code or "").split(".")[0].strip().zfill(6)
    doc = _kv_read(engine, LIVING_POOL_KICKS_KEY) or {"kicks": {}}
    kicks = dict(doc.get("kicks") or {})
    kicks[code] = {
        "stock_code": code,
        "stock_name": stock_name or code,
        "reason": reason,
        "kicked_at": _now_shanghai().strftime("%Y-%m-%d %H:%M:%S"),
    }
    _kv_write(engine, LIVING_POOL_KICKS_KEY, {"kicks": kicks}, updated_by="living_pool")
    return {"status": "ok", "stock_code": code, "kicked": True}


def restore_living_pool_stock(engine: Engine, stock_code: str) -> dict[str, Any]:
    code = str(stock_code or "").split(".")[0].strip().zfill(6)
    doc = _kv_read(engine, LIVING_POOL_KICKS_KEY) or {"kicks": {}}
    kicks = dict(doc.get("kicks") or {})
    removed = kicks.pop(code, None)
    _kv_write(engine, LIVING_POOL_KICKS_KEY, {"kicks": kicks}, updated_by="living_pool")
    return {"status": "ok", "stock_code": code, "restored": bool(removed)}


def _load_live_quotes_and_ma(engine: Engine, codes: Sequence[str], trade_date: str) -> dict[str, dict[str, Any]]:
    clean = sorted({str(c).zfill(6) for c in codes if c})
    if not clean:
        return {}
    out: dict[str, dict[str, Any]] = {}
    placeholders = ", ".join(f":c{i}" for i in range(len(clean)))
    params: dict[str, Any] = {f"c{i}": c for i, c in enumerate(clean)}
    with engine.connect() as conn:
        # 1. Latest snapshot / live current price
        cur_rows = conn.execute(
            text(
                f"""
                SELECT stock_code, short_name, price, change_pct
                FROM sm_stock_current
                WHERE stock_code IN ({placeholders})
                """
            ),
            params,
        ).mappings().all()
        for r in cur_rows:
            c = str(r["stock_code"]).zfill(6)
            out[c] = {
                "stock_name": str(r.get("short_name") or c),
                "price": _safe_float(r.get("price")),
                "change_pct": _safe_float(r.get("change_pct")),
                "sector": "",
            }
        try:
            ind_rows = conn.execute(
                text(
                    f"""
                    SELECT stock_code, industry
                    FROM sm_stock_snapshot
                    WHERE stock_code IN ({placeholders})
                    """
                ),
                params,
            ).mappings().all()
            for r in ind_rows:
                c = str(r["stock_code"]).zfill(6)
                if r.get("industry"):
                    out.setdefault(c, {})["sector"] = str(r["industry"])
        except Exception:
            pass
        # 2. Recent 12 daily klines for MA5 / MA10 & fallback close
        start_d = (date.fromisoformat(trade_date) - timedelta(days=25)).isoformat() if trade_date else "2026-01-01"
        k_params = dict(params, s=start_d, e=trade_date or "2099-12-31")
        k_rows = conn.execute(
            text(
                f"""
                SELECT stock_code, trade_date, close, change_pct
                FROM sm_stock_kline
                WHERE k_type = 1 AND adjust_type = 0
                  AND stock_code IN ({placeholders})
                  AND trade_date BETWEEN :s AND :e
                ORDER BY stock_code, trade_date DESC
                """
            ),
            k_params,
        ).mappings().all()
        by_c: dict[str, list[dict[str, Any]]] = {}
        for r in k_rows:
            c = str(r["stock_code"]).zfill(6)
            lst = by_c.setdefault(c, [])
            if len(lst) < 12:
                lst.append({"close": float(r["close"] or 0.0), "change_pct": float(r["change_pct"] or 0.0)})
        for c, bars in by_c.items():
            entry = out.setdefault(c, {})
            closes = [b["close"] for b in bars if b["close"] > 0]
            if closes:
                if not entry.get("price"):
                    entry["price"] = closes[0]
                if entry.get("change_pct") is None:
                    entry["change_pct"] = bars[0]["change_pct"]
                if len(closes) >= 5:
                    entry["ma5"] = round(sum(closes[:5]) / 5.0, 2)
                if len(closes) >= 10:
                    entry["ma10"] = round(sum(closes[:10]) / 10.0, 2)
    return out


def build_living_pool(engine: Engine, *, requested_date: str | None = None) -> dict[str, Any]:
    """Build the unified single-table Living Pool payload (real/paper + continuous tracking + new + exited)."""
    from server.engine.market_truth import attach_capital_flow_breakdown
    from server.engine.solo_cockpit import build_solo_cockpit
    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION

    cockpit = build_solo_cockpit(engine, requested_date=requested_date)
    td = str(cockpit.get("close_trade_date") or cockpit.get("trade_date") or _now_shanghai().strftime("%Y-%m-%d"))[:10]
    applicable_td = str(cockpit.get("applicable_trade_date") or "")
    cur_pool_doc = ((cockpit.get("unified_truth") or {}).get("action_pool") or {})
    cur_ver = str(cur_pool_doc.get("verified_strategy_version") or "")

    # Ensure daily evolution is up-to-date (idempotent)
    evo_state = evaluate_and_evolve_daily(engine, td, persist=True)
    pitfall_tags = evo_state.get("pitfall_tags") or {}

    pool_doc = _kv_read(engine, ACTION_POOL_KEY) or {}
    pool_by_date: dict[str, Any] = dict(pool_doc.get("by_date") or {})
    kicks_doc = _kv_read(engine, LIVING_POOL_KICKS_KEY) or {}
    kicks: dict[str, Any] = dict(kicks_doc.get("kicks") or {})

    # Locate previous pool date (for 连续跟踪 & broken-stop auto-exits); never leak pre-upgrade or expired 2-day picks
    prior_dates = [d for d in sorted(pool_by_date.keys()) if d < td]
    prev_td = prior_dates[-1] if prior_dates else ""
    prev_pool_items: dict[str, dict[str, Any]] = {}
    if prev_td and not cur_ver:
        p_entry = pool_by_date.get(prev_td) or {}
        p_pc = (p_entry.get("editions") or {}).get("post_close") or p_entry.get("post_close") or p_entry
        for it in (p_pc.get("flat_items") or []):
            c = str(it.get("stock_code") or "").zfill(6)
            if c:
                prev_pool_items[c] = dict(it)

    # Accurate trading-day counter helper
    def _calc_days_in_pool(start_dt: str | None) -> int:
        s = str(start_dt or "").strip()[:10]
        if not s or not td:
            return 1
        try:
            d0 = date.fromisoformat(s)
            d1 = date.fromisoformat(td)
            if d1 <= d0:
                return 1
            # Count weekdays inclusive as fast trading-day approximation
            cnt = 0
            cur = d0
            while cur <= d1 and cnt < 60:
                if cur.weekday() < 5:
                    cnt += 1
                cur += timedelta(days=1)
            return max(1, cnt)
        except Exception:
            return 1

    # Recent real buy timestamps from st_trade_flow for timeline accuracy
    real_buy_log: dict[str, dict[str, Any]] = {}
    try:
        start_b = (date.fromisoformat(td) - timedelta(days=30)).isoformat()
        with engine.connect() as conn:
            b_rows = conn.execute(
                text(
                    """
                    SELECT stock_code, price, shares, trans_date, trans_time
                    FROM st_trade_flow
                    WHERE LOWER(COALESCE(trans_type, '')) = 'buy'
                      AND COALESCE(source, '') != 'simulation'
                      AND trans_date BETWEEN :s AND :e
                    ORDER BY trans_date DESC, id DESC
                    LIMIT 80
                    """
                ),
                {"s": start_b, "e": td},
            ).mappings().all()
        for br in b_rows:
            bc = str(br["stock_code"]).zfill(6)
            if bc not in real_buy_log:
                real_buy_log[bc] = {
                    "date": str(br["trans_date"])[:10],
                    "time": str(br.get("trans_time") or "")[:5],
                    "price": _safe_float(br.get("price")),
                    "shares": int(br.get("shares") or 0),
                }
    except Exception:
        pass

    # Track earliest entry date & price over recent 10 pool days
    first_seen: dict[str, dict[str, Any]] = {}
    recent_pool_dates = [d for d in sorted(pool_by_date.keys()) if d <= td][-10:]
    for d in recent_pool_dates:
        p_entry = pool_by_date.get(d) or {}
        p_pc = (p_entry.get("editions") or {}).get("post_close") or p_entry.get("post_close") or p_entry
        for it in (p_pc.get("flat_items") or []):
            c = str(it.get("stock_code") or "").zfill(6)
            if c and c not in first_seen:
                first_seen[c] = {
                    "date": d,
                    "given_at": str(it.get("selected_window_label") or f"{d[5:]} 18:15 盘后"),
                    "given_price": _safe_float(it.get("close")),
                    "days": _calc_days_in_pool(d),
                    "lane": _normalize_lane(it.get("lane"), it.get("style_bucket")),
                    "reason": str(it.get("entry_reason") or it.get("role") or it.get("trigger") or ""),
                    "sector": str(it.get("industry") or ""),
                    "stop_price": _safe_float(it.get("stop_price")),
                }

    # Today's active pool items from cockpit
    today_pool_by_code: dict[str, dict[str, Any]] = {}
    pb = cockpit.get("playbooks") or {}
    for bucket_list in (pb.get("dragons") or [], pb.get("pullbacks") or []):
        for it in bucket_list:
            c = str(it.get("stock_code") or "").zfill(6)
            if c and c not in today_pool_by_code:
                today_pool_by_code[c] = dict(it)

    # User's real main-account holdings (st_user_portfolio, shares > 0)
    real_holdings: dict[str, dict[str, Any]] = {}
    try:
        with engine.connect() as conn:
            h_rows = conn.execute(
                text(
                    """
                    SELECT stock_code, short_name, shares, cost_price, position_date
                    FROM st_user_portfolio
                    WHERE shares > 0 AND COALESCE(is_holding, 1) = 1
                    """
                )
            ).mappings().all()
        for r in h_rows:
            c = str(r["stock_code"]).zfill(6)
            real_holdings[c] = {
                "stock_code": c,
                "stock_name": str(r.get("short_name") or c),
                "qty": int(r.get("shares") or 0),
                "cost_price": _safe_float(r.get("cost_price")),
                "position_date": str(r.get("position_date") or "")[:10],
                "holding_source": "USER_MAIN_PORTFOLIO",
            }
    except Exception:
        pass

    # Real holdings diagnosis: match USER_MAIN_PORTFOLIO diagnosis first for main-account stocks so dual-account stocks don't mix
    hg_by_code: dict[str, dict[str, Any]] = {}
    for hg in ((cockpit.get("holdings_guard") or {}).get("items") or []):
        c = str(hg.get("stock_code") or "").zfill(6)
        if not c:
            continue
        hg_src = str(hg.get("source") or "GUOJIN_REAL")
        if c not in hg_by_code or (c in real_holdings and hg_src == real_holdings[c].get("holding_source")):
            hg_by_code[c] = dict(hg)
        if c not in real_holdings:
            real_holdings[c] = {
                "stock_code": c,
                "stock_name": str(hg.get("stock_name") or c),
                "qty": int(hg.get("qty") or 0),
                "cost_price": _safe_float(hg.get("cost_price")),
                "position_date": "",
                "holding_source": hg_src,
            }

    diag_by_code: dict[str, dict[str, Any]] = {}
    for hd in ((cockpit.get("daily_playbook") or {}).get("real_holdings_diagnosis") or []):
        c = str(hd.get("stock_code") or "").zfill(6)
        if c:
            diag_by_code[c] = dict(hd)

    # Unified paper ledger open positions
    upl = cockpit.get("unified_paper_ledger") or {}
    paper_positions: dict[str, dict[str, Any]] = {}
    for pos in (upl.get("open_positions") or []):
        c = str(pos.get("stock_code") or "").zfill(6)
        if c:
            paper_positions[c] = dict(pos)

    # Collect all codes to batch-load live quotes and MA5/MA10 (fill ETF quotes from holdings_guard when absent from stock kline)
    all_codes = sorted(set(real_holdings) | set(paper_positions) | set(today_pool_by_code) | set(prev_pool_items))
    quotes_map = _load_live_quotes_and_ma(engine, all_codes, td)
    for c, hg in hg_by_code.items():
        if c not in quotes_map or not _safe_float((quotes_map.get(c) or {}).get("price")):
            quotes_map[c] = {
                **(quotes_map.get(c) or {}),
                "stock_name": hg.get("stock_name") or c,
                "sector": hg.get("industry") or "ETF",
                "price": _safe_float(hg.get("close")),
                "change_pct": _safe_float(hg.get("change_pct")),
                "ma5": _safe_float(hg.get("ma5")),
                "ma10": _safe_float(hg.get("ma10")),
            }

    items: list[dict[str, Any]] = []
    exited_items: list[dict[str, Any]] = []
    seen_codes: set[str] = set()

    def _mk_item(
        code: str,
        *,
        stage: str,
        name: str,
        sector: str,
        lane: str,
        batch_date: str,
        given_at: str,
        given_price: float | None,
        days: int,
        cost_price: float | None,
        qty: int | None,
        reason: str,
        act_type: str,
        act_label: str,
        act_text: str,
        stop_label: str,
        timeline: list[dict[str, str]] | None = None,
        vp_tag: str = "",
        news_badge: str = "",
        risk_clearance: str = "无 ST / 无立案处罚黑历史 / 量能承接正常",
        verified_plan: Mapping[str, Any] | None = None,
        holding_source: str | None = None,
        drive_nature: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        q = quotes_map.get(code) or {}
        px = _safe_float(q.get("price"))
        chg = _safe_float(q.get("change_pct"))
        since_pct = round(((px / given_price) - 1.0) * 100.0, 2) if (px and given_price and given_price > 0) else None
        pnl_pct = round(((px / cost_price) - 1.0) * 100.0, 2) if (px and cost_price and cost_price > 0) else None
        lm = LANE_META.get(lane, LANE_META["swing"])
        pit = pitfall_tags.get(f"{lane}:{vp_tag}") if vp_tag else None
        vp_d = dict(verified_plan) if isinstance(verified_plan, Mapping) and verified_plan else None
        lane_lbl = str(vp_d.get("strategy_label") or lm["label"]) if vp_d else lm["label"]
        style_grp = str(vp_d.get("wallet_label") or lm["group"]) if vp_d else lm["group"]
        return {
            "stock_code": code,
            "stock_name": name or q.get("stock_name") or code,
            "sector": sector or q.get("sector") or "—",
            "stage": stage,
            "batch_date": batch_date,
            "days_in_pool": max(1, int(days or 1)),
            "lane": lane,
            "lane_label": lane_lbl,
            "style_group": style_grp,
            "style_bucket": lm["bucket"],
            "wallet": vp_d.get("wallet") if vp_d else None,
            "wallet_label": vp_d.get("wallet_label") if vp_d else None,
            "strategy_key": vp_d.get("strategy_key") if vp_d else None,
            "strategy_label": vp_d.get("strategy_label") if vp_d else None,
            "verified_plan": vp_d,
            "given_at": given_at,
            "given_price": round(given_price, 2) if given_price else None,
            "since_given_pct": since_pct,
            "price": round(px, 2) if px else None,
            "change_pct": round(chg, 2) if chg is not None else None,
            "cost_price": round(cost_price, 2) if cost_price else None,
            "qty": qty,
            "pnl_pct": pnl_pct,
            "capital_flow_breakdown": None,
            "reason": reason or "已验证双钱包规则入选",
            "risk_clearance": risk_clearance,
            "pitfall_warning": pit.get("label") if pit else "",
            "news_alert_badge": news_badge,
            "drive_nature": dict(drive_nature) if isinstance(drive_nature, Mapping) else None,
            "action_type": act_type,
            "action_label": act_label,
            "action_text": act_text,
            "stop_price_label": stop_label,
            "holding_source": holding_source,
            "timeline": timeline or [],
        }

    # 1. ⭐ Real Holdings (always pinned, never dropped until sold!)
    for code, rh in real_holdings.items():
        seen_codes.add(code)
        q = quotes_map.get(code) or {}
        fs = first_seen.get(code)
        hd = diag_by_code.get(code) or {}
        hg = hg_by_code.get(code) or {}
        px = _safe_float(q.get("price")) or _safe_float(hg.get("close")) or _safe_float(hd.get("close")) or 0.0
        cost = _safe_float(rh.get("cost_price")) or 0.0
        ma5 = _safe_float(q.get("ma5")) or _safe_float(hg.get("ma5")) or _safe_float(hd.get("ma5"))
        ma10 = _safe_float(q.get("ma10")) or _safe_float(hg.get("ma10")) or _safe_float(hd.get("ma10"))
        pnl = ((px / cost) - 1.0) * 100.0 if (px > 0 and cost > 0) else 0.0

        # Dynamic trailing stop: auto-raise to cost/MA5 when in profit
        if pnl >= 5.0 and cost > 0:
            dyn_stop = max(cost, ma5 or cost)
            stop_lbl = f"{dyn_stop:.2f}（利润保护/5日线）"
            act_type, act_lbl = "hold", "继续拿 · 止损已抬至成本上方"
        elif pnl >= 0 and ma5 and px >= ma5:
            stop_lbl = f"{ma5:.2f}（5日线防守）"
            act_type, act_lbl = "hold", "继续拿 · 守5日线"
        elif pnl <= -5.0:
            stop_lbl = f"{(ma10 or cost * 0.94):.2f}（反死扛止损红线）"
            act_type, act_lbl = "warn", "触及风控 · 反抽减仓/止损"
        else:
            stop_lbl = f"{(ma5 or ma10 or cost * 0.95):.2f}（承接防守位）"
            act_type, act_lbl = "trim" if pnl < 0 else "hold", "弱势观察 · 破位即走" if pnl < 0 else "持有观察"

        act_text = str(hd.get("advice") or f"现价 {px:.2f}，按动态防守位 {stop_lbl} 严格执行。")
        if hg:
            # Mirror cockpit holdings_guard verbatim so 实战交易台 and 票池 never give conflicting advice
            sev = str(hg.get("severity") or "safe")
            act_type = {"danger": "warn", "warning": "trim", "safe": "hold"}.get(sev, act_type)
            act_lbl = str(hg.get("label") or act_lbl)
            act_text = str(hg.get("action") or act_text)
            if hg.get("verdict") == "EXIT_STOP":
                stop_lbl = f"{(ma10 or cost * 0.92):.2f}（反死扛止损红线）"
            elif hg.get("state") == "WARN_REDUCE_T0":
                stop_lbl = f"{(ma5 or px * 0.96):.2f}（短线硬防守）"
            elif hg.get("state") == "HOLD_ACCELERATE":
                stop_lbl = f"{(ma5 or cost):.2f}（封板锁仓/次日不板兑现）"
        elif "集中" in str(hd.get("advice") or "") or "减仓" in str(hd.get("rule") or ""):
            act_type = "trim"

        given_at = fs["given_at"] if fs else (f"实盘自买（{rh['position_date'][5:]}）" if rh.get("position_date") else "实盘自买持仓")
        batch_dt = fs["date"] if fs else "SELF"
        days_cnt = fs["days"] if fs else _calc_days_in_pool(rh.get("position_date"))
        rb = real_buy_log.get(code)
        tl: list[dict[str, str]] = []
        if fs:
            tl.append({"dot": "", "time": fs["given_at"], "title": "首次入池", "note": f"入池成本 {fs['given_price']:.2f}" if fs.get("given_price") else "系统选出"})
        buy_tm = f"{rb['date'][5:]} {rb['time']}".strip() if rb else (rh.get("position_date", "")[5:] or "近期")
        tl.append({"dot": "gold", "time": buy_tm, "title": "⭐ 你实盘买入", "note": f"成本 {cost:.2f} × {rh['qty']} 股"})
        tl.append({"dot": "green" if pnl >= 0 else "red", "time": f"{td[5:]} 最新", "title": f"持仓 {pnl:+.2f}%", "note": f"现价 {px:.2f} · {act_lbl}"})
        reason = fs["reason"] if (fs and fs.get("reason")) else f"实盘持仓跟踪（{hd.get('rule') or '实时盯盘防套牢'}）"
        items.append(_mk_item(
            code,
            stage="real",
            name=rh["stock_name"],
            sector=(fs or {}).get("sector") or q.get("sector") or "—",
            lane=(fs or {}).get("lane") or "swing",
            batch_date=batch_dt,
            given_at=given_at,
            given_price=(fs or {}).get("given_price"),
            days=days_cnt,
            cost_price=cost,
            qty=rh["qty"],
            reason=reason,
            act_type=act_type,
            act_label=act_lbl,
            act_text=act_text,
            stop_label=stop_lbl,
            holding_source=str(rh.get("holding_source") or "USER_MAIN_PORTFOLIO"),
            drive_nature=hg.get("drive_nature") if isinstance(hg.get("drive_nature"), Mapping) else None,
            timeline=tl,
        ))

    # 2. 🤖 Paper Positions (if not already in real)
    for code, pp in paper_positions.items():
        if code in seen_codes:
            continue
        seen_codes.add(code)
        q = quotes_map.get(code) or {}
        fs = first_seen.get(code)
        cost = _safe_float(pp.get("entry_price")) or _safe_float(pp.get("cost_price"))
        stop_p = _safe_float(pp.get("hard_stop")) or _safe_float(pp.get("stop_price")) or _safe_float(q.get("ma10"))
        lane = _normalize_lane(pp.get("lane"), pp.get("style_bucket"))
        entry_dt = str(pp.get("entry_date") or "").strip()[:10]
        batch_dt = (fs or {}).get("date") or entry_dt or td
        days_cnt = _calc_days_in_pool(batch_dt)
        px_p = _safe_float(q.get("price")) or 0.0
        pnl_p = ((px_p / cost) - 1.0) * 100.0 if (px_p > 0 and cost and cost > 0) else 0.0
        tl_p = [
            {"dot": "", "time": (fs or {}).get("given_at") or f"{batch_dt[5:]} 09:26 竞价", "title": "入池并模拟建仓", "note": f"模拟成本 {cost:.2f}" if cost else "09:26 竞价建仓"},
            {"dot": "green" if pnl_p >= 0 else "red", "time": f"{td[5:]} 最新", "title": f"模拟持有第 {days_cnt} 天", "note": f"现价 {px_p:.2f}（{pnl_p:+.2f}%）"},
        ]
        items.append(_mk_item(
            code,
            stage="paper",
            name=str(pp.get("stock_name") or code),
            sector=str(pp.get("industry") or (fs or {}).get("sector") or q.get("sector") or "—"),
            lane=lane,
            batch_date=batch_dt,
            given_at=(fs or {}).get("given_at") or f"{batch_dt[5:]} 09:26 竞价模拟",
            given_price=(fs or {}).get("given_price") or cost,
            days=days_cnt,
            cost_price=cost,
            qty=int(pp.get("shares") or 0),
            reason=(fs or {}).get("reason") or f"统一模拟盘 09:26 竞价确认建仓（{LANE_META[lane]['label']}）",
            act_type="hold",
            act_label=f"模拟仓持有 · 第{days_cnt}天",
            act_text="模拟盘按竞价价持有跟踪，破止损位将在收盘自动平仓结案。",
            stop_label=f"{stop_p:.2f}（模拟止损位）" if stop_p else "按MA10防守",
            timeline=tl_p,
        ))

    # 3. 🆕 Today's New Pool Picks + 🔁 Continuous Tracking
    for code, it in today_pool_by_code.items():
        if code in seen_codes:
            continue
        if code in kicks:
            continue
        seen_codes.add(code)
        fs = first_seen.get(code)
        is_prev = code in prev_pool_items
        stage = "track" if is_prev else "new"
        lane = _normalize_lane(it.get("lane"), it.get("style_bucket"))
        vp_plan = it.get("verified_plan") if isinstance(it.get("verified_plan"), Mapping) else None
        stop_p = _safe_float((vp_plan or {}).get("stop_price")) or _safe_float(it.get("stop_price")) or _safe_float(it.get("hard_stop"))
        chg = _safe_float((quotes_map.get(code) or {}).get("change_pct"))
        vp_tag = str(it.get("volume_price_tag") or "")
        auc_st = str(it.get("auction_status") or "").upper()
        auc_note = str(it.get("auction_note") or "").strip()
        pm_adj = str(it.get("premarket_adjustment") or "").upper()
        if vp_plan:
            reason = str(it.get("reason") or it.get("entry_reason") or f"{vp_plan.get('strategy_label')}（{vp_plan.get('wallet_label')}）")
            if auc_st in {"INVALIDATED", "PREMARKET_EXCLUDED"}:
                act_type = "warn"
                act_lbl = "🔴 09:26竞价放弃" if auc_st == "INVALIDATED" else "🔴 盘前避雷剔除"
                act_text = auc_note or "未通过09:26竞价/盘前过滤，按规则放弃买入。"
            else:
                act_type = "buy"
                act_lbl = f"{vp_plan.get('wallet_label') or '主战'} · {vp_plan.get('rank_label') or '按计划买'}"
                act_text = f"{vp_plan.get('buy_instruction') or ''}；{vp_plan.get('sell_instruction') or ''}"
            max_l = vp_plan.get("max_loss_yuan")
            stop_lbl = f"{stop_p:.2f}（5万账户最多亏约 {int(round(float(max_l)))} 元 · -5%硬止损/+7.5%卖一半提保本）" if (stop_p and max_l is not None) else (f"{stop_p:.2f}（止损参考）" if stop_p else "按计划止损")
        else:
            reason_parts = [
                str(it.get("role") or it.get("engine_label") or ""),
                vp_tag,
                f"综合分 {it['score']}" if it.get("score") else "",
                f"盈亏比 {it['rr_ratio']}:1" if it.get("rr_ratio") else "",
            ]
            reason = " · ".join(p for p in reason_parts if p) or str(it.get("trigger") or "量价与资金达标")
            if auc_st in {"INVALIDATED", "PREMARKET_EXCLUDED"}:
                act_type, act_lbl = "warn", ("🔴 09:26竞价放弃" if auc_st == "INVALIDATED" else "🔴 盘前避雷剔除")
                act_text = auc_note or "竞价或盘前风控未达标，放弃买入。"
            elif chg is not None and chg >= 9.5:
                act_type, act_lbl = "warn", "已涨停加速 · 勿盲目追高"
                act_text = "已拉板加速，没上车者次日严禁盲目追高，只看分歧换手承接。"
            elif stage == "track":
                act_type, act_lbl = "buy", "连续跟踪 · 回踩承接低吸"
                act_text = str(it.get("trigger") or "昨日进池延续走强，分时回踩均线不破可轻仓试错。")
            else:
                act_type, act_lbl = "buy", f"今日新进 · {it.get('watch_window_label') or '09:26看承接'}"
                act_text = str(it.get("trigger") or "观察次日 09:26 竞价承接，符合条件轻仓试错，禁追一字板。")
            stop_lbl = f"{stop_p:.2f}（跌破移出）" if stop_p else "跌破MA5/MA10移出"
        batch_dt = (fs or {}).get("date") or td
        days_cnt = _calc_days_in_pool(batch_dt)
        given_px = (fs or {}).get("given_price") or _safe_float(it.get("close"))
        default_given_at = (
            f"{(applicable_td or td)[5:]} 08:30 盘前增补"
            if pm_adj in {"ADDED_RESONANCE", "ADDED_CATALYST"}
            else f"{td[5:]} 18:15 盘后"
        )
        tl_n = [{"dot": "", "time": (fs or {}).get("given_at") or default_given_at, "title": "盘前增补入池" if pm_adj in {"ADDED_RESONANCE", "ADDED_CATALYST"} else "首次入池", "note": f"入池成本 {given_px:.2f}" if given_px else "盘后入选"}]
        if vp_plan:
            tl_n.append({"dot": "green", "time": f"{str(vp_plan.get('buy_date') or '')[5:]} 9:20-9:25", "title": f"限价 {vp_plan.get('limit_price')} 买 {vp_plan.get('shares')} 股", "note": str(vp_plan.get("rank_label") or "")})
            tl_n.append({"dot": "", "time": f"{str(vp_plan.get('sell_date') or '')[5:]} 14:57", "title": "到期收盘卖出", "note": f"止损参考 {stop_p:.2f}" if stop_p else "按收盘价卖"})
        elif stage == "track":
            tl_n.append({"dot": "green", "time": f"{td[5:]} 收盘", "title": f"连续跟踪第 {days_cnt} 天", "note": act_lbl})
        else:
            tl_n.append({"dot": "green", "time": f"{applicable_td[5:] if applicable_td else '次日'} 09:26", "title": "待竞价确认", "note": "观察竞价承接决定是否试错"})
        items.append(_mk_item(
            code,
            stage=stage,
            name=str(it.get("stock_name") or code),
            sector=str(it.get("industry") or "—"),
            lane=lane,
            batch_date=batch_dt,
            given_at=(fs or {}).get("given_at") or str(it.get("selected_window_label") or f"{td[5:]} 18:15 盘后新给"),
            given_price=given_px,
            days=days_cnt,
            cost_price=None,
            qty=None,
            reason=reason,
            act_type=act_type,
            act_label=act_lbl,
            act_text=act_text,
            stop_label=stop_lbl,
            timeline=tl_n,
            vp_tag=vp_tag,
            news_badge=str(it.get("news_alert_badge") or ""),
            verified_plan=vp_plan,
            drive_nature=it.get("drive_nature") if isinstance(it.get("drive_nature"), Mapping) else None,
        ))

    # 4. Yesterday's pool items NOT in today's pool: keep strong ones in 🔁 连续跟踪, move broken-stop ones to 📦 已移出!
    for code, pit in prev_pool_items.items():
        if code in seen_codes:
            continue
        q = quotes_map.get(code) or {}
        px = _safe_float(q.get("price"))
        chg = _safe_float(q.get("change_pct"))
        ma10 = _safe_float(q.get("ma10"))
        stop_p = _safe_float(pit.get("stop_price"))
        lane = _normalize_lane(pit.get("lane"), pit.get("style_bucket"))
        given_at = (first_seen.get(code) or {}).get("given_at") or f"{prev_td[5:]} 18:15 盘后"

        if code in kicks:
            continue

        broken = bool(
            px and (
                (stop_p and px < stop_p)
                or (ma10 and px < ma10 * 0.985)
                or (chg is not None and chg <= -5.5)
            )
        )
        if broken:
            exited_items.append({
                "stock_code": code,
                "stock_name": str(pit.get("stock_name") or q.get("stock_name") or code),
                "sector": str(pit.get("industry") or q.get("sector") or "—"),
                "given_at": given_at,
                "reason": f"📉 跌破止损/承接线（现价 {px:.2f}），系统自动淘汰移出",
                "time": f"{td[5:]} 收盘",
                "can_restore": False,
            })
        else:
            seen_codes.add(code)
            act_type = "warn" if (chg is not None and chg >= 9.5) else "buy"
            act_lbl = "昨日进池涨停加速 · 勿追高" if act_type == "warn" else "昨日延续跟踪 · 未破止损"
            act_text = (
                "昨日票池标杆今日拉板，未上车者勿追高，等分歧换手。"
                if act_type == "warn"
                else "昨日选出今日未跌破防守线，继续留在池内观察回踩承接。"
            )
            batch_dt = (first_seen.get(code) or {}).get("date") or prev_td or td
            days_cnt = _calc_days_in_pool(batch_dt)
            tl_t = [
                {"dot": "", "time": given_at, "title": "首次入池", "note": f"入池成本 {float(pit.get('close') or 0):.2f}" if pit.get("close") else "昨日入选"},
                {"dot": "green", "time": f"{td[5:]} 收盘", "title": f"连续跟踪第 {days_cnt} 天", "note": act_lbl},
            ]
            items.append(_mk_item(
                code,
                stage="track",
                name=str(pit.get("stock_name") or q.get("stock_name") or code),
                sector=str(pit.get("industry") or q.get("sector") or "—"),
                lane=lane,
                batch_date=batch_dt,
                given_at=given_at,
                given_price=_safe_float(pit.get("close")),
                days=days_cnt,
                cost_price=None,
                qty=None,
                reason=str(pit.get("role") or pit.get("volume_price_tag") or "昨日票池入选且今日趋势完好"),
                act_type=act_type,
                act_label=act_lbl,
                act_text=act_text,
                stop_label=f"{(stop_p or ma10):.2f}（跌破移出）" if (stop_p or ma10) else "破5/10日线移出",
                timeline=tl_t,
            ))

    # 5. Add manually kicked stocks & recent closed real sells into exited_items
    for code, krec in kicks.items():
        if code not in real_holdings:
            exited_items.insert(0, {
                "stock_code": code,
                "stock_name": str(krec.get("stock_name") or code),
                "sector": (quotes_map.get(code) or {}).get("sector") or "—",
                "given_at": (first_seen.get(code) or {}).get("given_at") or "—",
                "reason": f"👋 {krec.get('reason') or '手动踢出观察池'}",
                "time": str(krec.get("kicked_at") or "")[5:16] or "最近",
                "can_restore": True,
            })

    try:
        recent_start = (date.fromisoformat(td) - timedelta(days=7)).isoformat()
        with engine.connect() as conn:
            sells = conn.execute(
                text(
                    """
                    SELECT stock_code, short_name, price AS trade_price, shares AS trade_shares, trans_date, trans_time
                    FROM st_trade_flow
                    WHERE LOWER(COALESCE(trans_type, '')) = 'sell'
                      AND COALESCE(source, '') != 'simulation'
                      AND trans_date BETWEEN :s AND :e
                    ORDER BY trans_date DESC, id DESC
                    LIMIT 12
                    """
                ),
                {"s": recent_start, "e": td},
            ).mappings().all()
        for sr in sells:
            sc = str(sr["stock_code"]).zfill(6)
            if sc in real_holdings:
                continue  # still holding remaining shares
            exited_items.append({
                "stock_code": sc,
                "stock_name": str(sr.get("short_name") or sc),
                "sector": "实盘结案",
                "given_at": (first_seen.get(sc) or {}).get("given_at") or "实盘持仓",
                "reason": f"⭐ 实盘已平仓结案（{float(sr.get('trade_price') or 0):.2f} 卖出 {int(sr.get('trade_shares') or 0)} 股）",
                "time": f"{str(sr.get('trans_date') or '')[5:10]} {str(sr.get('trans_time') or '')[:5]}".strip(),
                "can_restore": False,
            })
    except Exception:
        pass

    mk = cockpit.get("market") or {}
    dp = dict(cockpit.get("daily_playbook") or {})
    pol = cockpit.get("action_policy") or {}
    scenarios = [dict(s) for s in (dp.get("scenarios") or [])]
    sc_probs = dict(dp.get("scenario_probabilities") or {})
    if not sc_probs.get("probs"):
        ut_mt = (cockpit.get("unified_truth") or {}).get("market_truth") or {}
        pb_hist = (_kv_read(engine, PLAYBOOK_HISTORY_KEY) or {}).get("by_date") or {}
        sc_probs = compute_scenario_probabilities(
            cycle=str(mk.get("cycle") or dp.get("cycle") or ""),
            metrics=dict(ut_mt.get("metrics") or {"up_coverage_pct": mk.get("breadth_pct")}),
            facts=dict(ut_mt.get("style_switch_facts") or {}),
            mainlines_count=len(ut_mt.get("mainlines") or []),
            history_by_date=pb_hist,
        )
        for s in scenarios:
            sid = str(s.get("id") or "")
            if sid in (sc_probs.get("probs") or {}):
                s["probability_pct"] = sc_probs["probs"][sid]
                s["role_tag"] = sc_probs["roles"].get(sid, "")
                s["calibration_label"] = sc_probs.get("calibration_label", "")
                s["sample_count"] = sc_probs.get("sample_count", 0)
    stage_order = {"real": 1, "paper": 2, "track": 3, "new": 4}
    items.sort(key=lambda x: (stage_order.get(x["stage"], 9), -(x.get("pnl_pct") or -999)))
    try:
        attach_capital_flow_breakdown(engine, items, trade_date=td)
    except Exception:
        pass

    real_cnt = sum(1 for x in items if x["stage"] == "real")
    paper_cnt = sum(1 for x in items if x["stage"] == "paper")
    track_cnt = sum(1 for x in items if x["stage"] == "track")
    new_cnt = sum(1 for x in items if x["stage"] == "new")

    cur_dec = cur_pool_doc.get("decision") or {}
    pm_ctx = cur_pool_doc.get("premarket_context") or {}

    return {
        "status": "ok",
        "close_trade_date": td,
        "applicable_trade_date": applicable_td,
        "market_summary": {
            "cycle": str(cur_dec.get("regime_label") or mk.get("cycle") or "—"),
            "light": str(cur_dec.get("light") or cur_pool_doc.get("light") or mk.get("light") or "YELLOW"),
            "headline": str(cur_dec.get("headline") or mk.get("headline") or ""),
            "effective_position_cap_pct": cockpit.get("effective_position_cap_pct"),
            "effective_single_cap_pct": cockpit.get("effective_single_cap_pct"),
            "style_mix_label": str(pol.get("action_label") or pol.get("style_mix_label") or ""),
            "verified_strategy_version": cur_pool_doc.get("verified_strategy_version") or VERIFIED_STRATEGY_VERSION,
            "auto_weight_evolution_frozen": AUTO_WEIGHT_EVOLUTION_FROZEN,
            "pool_status": cur_pool_doc.get("status") or "READY",
            "decision": cur_pool_doc.get("decision") or {},
            "mainline_radar": cockpit.get("mainline_radar") or cur_pool_doc.get("mainline_radar") or {},
            "live_intraday_pulse": cockpit.get("live_intraday_pulse") or {},
            "ai_copilot": cockpit.get("ai_copilot") or {},
            "etf_trend_wallet": cockpit.get("etf_trend_wallet") or cur_pool_doc.get("etf_trend_wallet") or {},
            "tri_wallet_summary": upl.get("tri_wallet_summary") or {},
            "flow_coverage": cur_pool_doc.get("flow_coverage"),
            "flow_audit": cur_pool_doc.get("flow_audit") or {},
            "overseas_status": pm_ctx.get("overseas_status") or "",
            "overseas_note": pm_ctx.get("overseas_note") or "",
            "overseas_captured_at": pm_ctx.get("overseas_captured_at") or "",
            "paper_validation_label": upl.get("verified_validation_label") or "",
            "paper_validation_days": upl.get("verified_validation_days") or 0,
            "paper_validation_target_days": upl.get("verified_validation_target_days") or 20,
            "scenarios": scenarios,
            "scenario_probabilities": sc_probs,
            "market_trend_20d": mk.get("market_trend_20d") or {},
        },
        "counts": {
            "all": len(items),
            "hold": real_cnt + paper_cnt,
            "real": real_cnt,
            "paper": paper_cnt,
            "track": track_cnt,
            "new": new_cnt,
            "exit": len(exited_items),
        },
        "items": items,
        "exited_items": exited_items[:20],
        "evolution_snapshot": {
            "lane_weights": evo_state.get("lane_weights") or {},
            "auto_weight_evolution_frozen": AUTO_WEIGHT_EVOLUTION_FROZEN,
            "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
            "fast_alerts": evo_state.get("fast_alerts") or [],
            "shadow_baseline": evo_state.get("shadow_baseline") or {},
        },
    }
