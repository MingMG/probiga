# -*- coding: utf-8 -*-
"""Unified V3 'Follow the Market' 4-Gear Trading Engine.

Single source of truth for:
  Gear 1: Market Weather (reuses market_panorama + solo_cockpit truth, never invents a 2nd score)
  Gear 2: 31 SW1 Industry 5-Stage Radar (3-5d rank trajectory + turnover share + breadth%)
  Gear 3: Active Mainline 3-Bucket Stock Picker (Pioneer / Diverge Anti-Drop 'Ziguang' / Fresh Breakout)
  Gear 4: Empirically-Calibrated Holdings 'Hold vs Exit' Command (Rule 3: +7.5% cushion -> sell half on
          >=4% pullback -> breakeven + MA5 trail; no cushion -> -5% hard stop / lag warning / 2d ebb+MA5)
  Gear 5: One-Screen 6-Line Copyable Action Brief + Honest 2025 IS / 2026 OOS Backtest Disclosure

Design invariants from 2025 IS + 2026 OOS backtests (2.66M kline bars, T+1 next-open, 0.15% cost):
  - Never auto-sell a holding on a single-day sector washout (1-day ebb churn cost -30% in 2025 IS);
    require 2+ weak sector days + broken MA5 or hard stop.
  - Block thin-volume single-day #1 sectors (amount_share < 2.2%, e.g. 12/30 coal 89B) as LOW_VOL_TRAP.
  - High-consensus bursts (>=+3.5% & >=85% breadth) have the strongest multi-day inertia in both 2025
    and 2026 OOS, but require low-open / pullback discipline (-3.5%..+1.5%) rather than chasing >+3% gaps.
  - Pure K-line blind next-open buying still lost money in 2026 OOS; intraday 09:26-09:45 confirmation,
    20-day market trend gate, and main-force flow confirmation remain mandatory decision gates.
"""
from __future__ import annotations

from datetime import datetime
import json
import logging
import math
import threading
import time
from typing import Any, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine

_LOG = logging.getLogger(__name__)

_FOLLOW_CACHE: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
_BUCKET_CACHE: dict[tuple[str, str, str, int], tuple[float, dict[str, Any]]] = {}
_CACHE_LOCK = threading.Lock()

KEY_COMPOUND_CFG = "_solo_compound_account_v1"
DEFAULT_INITIAL_CAPITAL = 50_000.0
DEFAULT_EPOCH_SINCE = "2026-12-31 09:41:00"
_COMM_RATE = 0.0003
_MIN_COMM = 5.0
_STAMP_TAX = 0.0005


def invalidate_follow_market_cache() -> None:
    """Clear follow-market caches immediately after any real trade fill or capital calibration."""
    with _CACHE_LOCK:
        _FOLLOW_CACHE.clear()
        _BUCKET_CACHE.clear()


def load_compound_account_config(engine: Engine) -> dict[str, Any]:
    """Load persisted compound account base capital & epoch (zero-DDL via st_strategy_center_config)."""
    cfg = {
        "initial_capital": DEFAULT_INITIAL_CAPITAL,
        "epoch_since": DEFAULT_EPOCH_SINCE,
        "updated_at": "",
    }
    if engine is None:
        return cfg
    try:
        from server.engine.gj_live_broker import _kv_get

        with engine.connect() as conn:
            saved = _kv_get(conn, KEY_COMPOUND_CFG, None)
        if isinstance(saved, dict):
            cap = _sf(saved.get("initial_capital"))
            if cap is not None and cap >= 1000.0:
                cfg["initial_capital"] = round(cap, 2)
            ep = str(saved.get("epoch_since") or "").strip()
            if ep:
                cfg["epoch_since"] = ep[:19]
            cfg["updated_at"] = str(saved.get("updated_at") or "")[:19]
    except Exception as exc:
        _LOG.debug("load_compound_account_config fallback: %s", exc)
    return cfg


def save_compound_account_config(
    engine: Engine,
    *,
    initial_capital: float,
    reset_epoch_now: bool = False,
    epoch_since: str | None = None,
) -> dict[str, Any]:
    """Persist user's real compounding base capital (and optionally reset streak epoch to now)."""
    from server.engine.gj_live_broker import _kv_set
    from server.engine.market_panorama import _now_cn

    cap = round(float(initial_capital), 2)
    if not (1000.0 <= cap <= 50_000_000.0):
        raise ValueError("初始/基准本金需在 1,000 ~ 50,000,000 元之间")
    cur = load_compound_account_config(engine)
    now_str = _now_cn().strftime("%Y-%m-%d %H:%M:%S")
    new_epoch = now_str if reset_epoch_now else (str(epoch_since or "").strip()[:19] or cur["epoch_since"])
    doc = {
        "initial_capital": cap,
        "epoch_since": new_epoch,
        "updated_at": now_str,
    }
    with engine.begin() as conn:
        _kv_set(conn, KEY_COMPOUND_CFG, doc, updated_by="solo_compound_account")
    invalidate_follow_market_cache()
    return doc


def compute_compound_brake_state(
    engine: Engine,
    *,
    holdings_items: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """True compounding equity + empirically-calibrated SM_BRAKE loss-streak governor.

    - Replays settled real fills in ``st_portfolio_trans_log`` since ``epoch_since`` (ignoring legacy pre-reset
      account history), grouping same-day same-stock sell tranches into 1 settled outcome so split-tranche exits
      never double-trigger a loss streak.
    - Scaling (verified on 2026 1-minute 176-strategy audit where SM_BRAKE was the sole H1+H2 dual-positive rule):
        * 0 consecutive settled losses -> 100% true compound sizing (S 60% / Follow 50% / A 20% of current equity)
        * 1 consecutive settled loss   ->  50% brake (halved budget; restores to 100% after next winning close)
        * 2+ consecutive settled losses -> 25% brake (1/4 trial budget; restores to 100% after next winning close)
        * Drawdown <= -12% from peak   ->   0% circuit breaker (pause new buys until review/reset)
    """
    cfg = load_compound_account_config(engine)
    init_cap = float(cfg["initial_capital"])
    epoch_since = str(cfg["epoch_since"])

    # 1. Replay settled fills since epoch_since
    rows: list[Mapping[str, Any]] = []
    if engine is not None:
        try:
            with engine.connect() as conn:
                rows = list(
                    conn.execute(
                        text(
                            "SELECT id, stock_code, trans_type, price, shares, source, trans_date, created_at "
                            "FROM st_portfolio_trans_log "
                            "WHERE created_at >= :ep "
                            "ORDER BY trans_date ASC, id ASC"
                        ),
                        {"ep": epoch_since},
                    ).mappings().all()
                )
        except Exception as exc:
            _LOG.debug("st_portfolio_trans_log read skipped: %s", exc)

    # Track per-stock weighted average cost and aggregate same-(code, close_date) sells into 1 settled trade
    open_pos: dict[str, list[float]] = {}  # code -> [shares, avg_cost]
    settled_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    settled_order: list[tuple[str, str]] = []

    for r in rows:
        sc = str(r.get("stock_code") or "").strip().zfill(6)
        side = str(r.get("trans_type") or "").strip().lower()
        px = _sf(r.get("price"), 0.0) or 0.0
        sh = int(_sf(r.get("shares"), 0.0) or 0)
        td_s = str(r.get("trans_date") or r.get("created_at") or "")[:10]
        if not sc or px <= 0 or sh <= 0:
            continue
        if side == "buy":
            cur_sh, cur_c = open_pos.get(sc, [0.0, 0.0])
            gross = px * sh
            buy_fee = max(_MIN_COMM, gross * _COMM_RATE)
            new_sh = cur_sh + sh
            new_c = (cur_sh * cur_c + gross + buy_fee) / new_sh if new_sh > 0 else px
            open_pos[sc] = [new_sh, new_c]
        elif side == "sell":
            cur_sh, cur_c = open_pos.get(sc, [0.0, 0.0])
            if cur_sh <= 0 or cur_c <= 0:
                continue  # Sell of a pre-epoch legacy holding -> do not distort new compound epoch
            sell_sh = min(cur_sh, float(sh))
            gross = px * sell_sh
            sell_fee = max(_MIN_COMM, gross * _COMM_RATE) + gross * _STAMP_TAX
            cost_basis = cur_c * sell_sh
            pnl_y = gross - sell_fee - cost_basis
            rem = cur_sh - sell_sh
            if rem <= 1e-6:
                open_pos.pop(sc, None)
            else:
                open_pos[sc] = [rem, cur_c]

            skey = (sc, td_s)
            if skey not in settled_by_key:
                settled_by_key[skey] = {
                    "stock_code": sc,
                    "close_date": td_s,
                    "shares": 0,
                    "cost_basis": 0.0,
                    "pnl_yuan": 0.0,
                }
                settled_order.append(skey)
            rec = settled_by_key[skey]
            rec["shares"] += int(sell_sh)
            rec["cost_basis"] += cost_basis
            rec["pnl_yuan"] += pnl_y

    settled_trades: list[dict[str, Any]] = []
    realized_cum = 0.0
    peak_eq = init_cap
    for skey in settled_order:
        rec = settled_by_key[skey]
        pnl_y = round(rec["pnl_yuan"], 2)
        cb = max(1.0, rec["cost_basis"])
        ret_p = round(pnl_y / cb * 100.0, 2)
        realized_cum += pnl_y
        eq_after = init_cap + realized_cum
        if eq_after > peak_eq:
            peak_eq = eq_after
        settled_trades.append({
            "stock_code": rec["stock_code"],
            "close_date": rec["close_date"],
            "shares": rec["shares"],
            "pnl_yuan": pnl_y,
            "ret_pct": ret_p,
            "is_win": pnl_y >= 0,
        })

    # 2. Compute live open holdings market value & cost (excluding PAPER_V2 and <2k GuoJin tiny residue)
    if holdings_items is None and engine is not None:
        try:
            from server.engine.solo_risk_guard import load_real_holdings

            holdings_items = load_real_holdings(engine) or []
        except Exception:
            holdings_items = []

    open_mv = 0.0
    open_cost = 0.0
    for h in (holdings_items or []):
        if not isinstance(h, Mapping) or h.get("source") == "PAPER_V2":
            continue
        px_h = _sf(h.get("live_price"))
        if px_h is None:
            px_h = _sf(h.get("close"), 0.0) or 0.0
        qty_h = int(_sf(h.get("qty"), 0.0) or 0)
        mv_h = _sf(h.get("market_value"))
        if mv_h is None or mv_h <= 0:
            mv_h = px_h * qty_h if (px_h > 0 and qty_h > 0) else 0.0
        if h.get("source") == "GUOJIN_REAL" and 0 < mv_h < 2000.0:
            continue
        cost_h = _sf(h.get("cost_price"), 0.0) or 0.0
        cost_val = (cost_h * qty_h) if (cost_h > 0 and qty_h > 0) else mv_h
        open_mv += mv_h
        open_cost += cost_val

    floating_pnl = round(open_mv - open_cost, 2)
    realized_pnl = round(realized_cum, 2)
    current_equity = round(max(0.0, init_cap + realized_pnl + floating_pnl), 2)
    available_cash = round(max(0.0, init_cap + realized_pnl - open_cost), 2)
    peak_eq = round(max(peak_eq, current_equity, init_cap), 2)
    drawdown_pct = round((current_equity / peak_eq - 1.0) * 100.0, 2) if peak_eq > 0 else 0.0
    total_return_pct = round((current_equity / init_cap - 1.0) * 100.0, 2) if init_cap > 0 else 0.0

    # 3. Trailing consecutive settled losses -> SM_BRAKE governor
    consec_losses = 0
    for st in reversed(settled_trades):
        if st["pnl_yuan"] < 0:
            consec_losses += 1
        else:
            break

    if drawdown_pct <= -12.0:
        brake_scale = 0.0
        brake_level = 3
        brake_tone = "danger"
        brake_label = f"🚨 回撤 {drawdown_pct:.1f}% 触及 -12% 熔断 · 暂停开仓"
        brake_reason = "账户从高点回撤达到 12% 红线，新开仓已锁定为 0%，先复盘止血或手动校准后恢复。"
    elif consec_losses >= 2:
        brake_scale = 0.25
        brake_level = 2
        brake_tone = "danger"
        brake_label = f"🔴 连亏 {consec_losses} 笔 · 刹车降至 1/4 仓 (25%)"
        brake_reason = f"近期连续平仓亏损 {consec_losses} 笔，自动触发 SM_BRAKE 2 档（单笔预算缩至正常 1/4）；下笔平仓盈利后立刻恢复 100% 真复利滚仓。"
    elif consec_losses == 1:
        brake_scale = 0.50
        brake_level = 1
        brake_tone = "warning"
        brake_label = "🟡 刚亏 1 笔 · 刹车减半仓 (50%)"
        brake_reason = "上一笔平仓亏损，自动触发 SM_BRAKE 1 档（下笔预算减半，防止连亏放大回撤）；盈利 1 笔立刻恢复 100% 真复利滚仓。"
    else:
        brake_scale = 1.0
        brake_level = 0
        brake_tone = "safe"
        brake_label = "🟢 正常真复利滚仓 (100%)"
        brake_reason = f"按当前净值 ¥{current_equity:,.0f} 动态真复利算仓（赚了自动加码、亏 1 笔减半、连亏 2 笔降 1/4）。"

    s_budget = round(current_equity * 0.60 * brake_scale, 2)
    follow_budget = round(current_equity * 0.50 * brake_scale, 2)
    a_budget = round(current_equity * 0.20 * brake_scale, 2)

    return {
        "initial_capital": round(init_cap, 2),
        "epoch_since": epoch_since,
        "updated_at": cfg.get("updated_at", ""),
        "current_equity": current_equity,
        "available_cash": available_cash,
        "open_market_value": round(open_mv, 2),
        "open_cost_basis": round(open_cost, 2),
        "realized_pnl_yuan": realized_pnl,
        "floating_pnl_yuan": floating_pnl,
        "total_return_pct": total_return_pct,
        "peak_equity": peak_eq,
        "drawdown_pct": drawdown_pct,
        "settled_count": len(settled_trades),
        "consec_losses": consec_losses,
        "brake_scale": brake_scale,
        "brake_level": brake_level,
        "brake_tone": brake_tone,
        "brake_label": brake_label,
        "brake_reason": brake_reason,
        "s_weight_pct": round(60.0 * brake_scale, 1),
        "follow_weight_pct": round(50.0 * brake_scale, 1),
        "a_weight_pct": round(20.0 * brake_scale, 1),
        "s_budget_yuan": s_budget,
        "follow_budget_yuan": follow_budget,
        "a_budget_yuan": a_budget,
        "recent_settled": settled_trades[-5:][::-1],
    }

# Honest 2025 IS / 2026 OOS empirical evidence from local sm_stock_kline (4,069 buyable stocks, T+1 next-open, 0.15% cost)
BACKTEST_EVIDENCE: dict[str, Any] = {
    "sample": "2025-02~2025-12 样本内 vs 2026-01~2026-12 样本外（4,069只可买非688/非ST股，次日开盘T+1买，双边0.15%摩擦）",
    "verified_findings": [
        "退出规则对比（同买点）：「+7.5%浮盈垫回落4%卖一半 + 余仓保本/5日线 + 无垫-5%止损」在 2025(-23.7% vs -37.8%) 与 2026(-65.0% vs -69.1%) 均优于固定+10%/-5%，且 ≥10% 大肉笔数提升约 3 倍（11 笔 vs 3 笔）。",
        "防洗盘教训：板块仅 1 天回调就强行砍仓在 2025 会多亏 30%（-53.5% vs -23.7%），因此系统只在「连续≥2天弱势 + 破5日线」时给撤退指令，1 天洗盘不瞎砍。",
        "板块 5 阶段分化：全板块强一致爆发(≥+4%且红盘≥88%)次日/3日惯性最强（2026 样本外次日 +0.86%、胜率 63.9%）；缩量一日游(成交占比<2.2%)最差（次日 -0.15%、胜率 45.0%），直接拦截。",
        "大盘 20 日线总开关：加上全 A 等权站上 20 日线过滤后，2025/2026 回撤分别收窄 11.7% 与 25.4%。",
    ],
    "honest_risk_warning": "重要诚实披露：仅靠纯日K形态次日开盘机械无脑买入，在 2026 样本外仍为负收益（-39%~-68%）。本四环台是「盘中纪律与排雷驾驶舱」，必须结合 09:26-09:45 盘中承接、主力资金流与低吸不追高纪律使用，不构成机械自动盈利承诺。",
}


def _sf(v: Any, default: float | None = None) -> float | None:
    if v is None or v == "":
        return default
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def _parse_json(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", errors="ignore")
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def classify_sector_five_stages(
    conn,
    target_date: str,
    latest_sector_json: Mapping[str, Any],
    holdings_by_ind: Mapping[str, list[str]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Classify all 31 SW1 industries into 5 actionable stages using 3-5 day history + turnover share + breadth%.

    Returns (active_mainlines_top4, ebb_and_traps_top3, by_industry_name).
    """
    raw_items = [x for x in (latest_sector_json.get("items") or []) if isinstance(x, dict)]
    if not raw_items:
        return [], [], {}

    # Load previous 4 trading days' close sector snapshots (~5ms)
    prev_snapshots: list[tuple[str, dict[str, dict[str, Any]]]] = []
    try:
        prev_days = conn.execute(
            text(
                "SELECT trade_date, MAX(session_minute) AS max_m "
                "FROM sm_intraday_alert_observation WHERE trade_date < :d "
                "GROUP BY trade_date ORDER BY trade_date DESC LIMIT 4"
            ),
            {"d": target_date},
        ).fetchall()
        for pd_raw, pm in prev_days:
            pd_s = str(pd_raw)[:10]
            s_raw = conn.execute(
                text(
                    "SELECT sector_json FROM sm_intraday_alert_observation "
                    "WHERE trade_date = :d AND session_minute = :m ORDER BY observed_at DESC LIMIT 1"
                ),
                {"d": pd_s, "m": pm},
            ).scalar()
            s_doc = _parse_json(s_raw)
            s_its = [x for x in (s_doc.get("items") or []) if isinstance(x, dict)]
            s_its.sort(key=lambda x: -(_sf(x.get("equal_weight_return_pct"), -99.0) or -99.0))
            tot_a = sum(max(0.0, _sf(x.get("amount"), 0.0) or 0.0) for x in s_its) or 1.0
            day_map: dict[str, dict[str, Any]] = {}
            for r_i, it in enumerate(s_its):
                nm = str(it.get("industry_name") or it.get("name") or "").strip()
                if not nm:
                    continue
                amt = max(0.0, _sf(it.get("amount"), 0.0) or 0.0)
                day_map[nm] = {
                    "rank": r_i + 1,
                    "pct": round(_sf(it.get("equal_weight_return_pct"), 0.0) or 0.0, 2),
                    "breadth_pct": round(_sf(it.get("positive_breadth_pct"), 0.0) or 0.0, 1),
                    "amount_yi": round(amt / 1e8, 1),
                    "amount_share_pct": round(amt / tot_a * 100.0, 2),
                }
            prev_snapshots.append((pd_s, day_map))
    except Exception as exc:
        _LOG.debug("sector history read skipped: %s", exc)

    # Normalize today's items
    total_amt_today = sum(max(0.0, _sf(x.get("amount"), 0.0) or 0.0) for x in raw_items) or 1.0
    normalized: list[dict[str, Any]] = []
    for x in raw_items:
        nm = str(x.get("industry_name") or x.get("name") or "").strip()
        if not nm:
            continue
        code = str(x.get("industry_code") or x.get("code") or f"SW1{nm}").strip()
        pct = round(_sf(x.get("equal_weight_return_pct"), 0.0) or 0.0, 2)
        br = round(_sf(x.get("positive_breadth_pct"), 0.0) or 0.0, 1)
        amt = max(0.0, _sf(x.get("amount"), 0.0) or 0.0)
        amt_yi = round(amt / 1e8, 1)
        share_pct = round(amt / total_amt_today * 100.0, 2)
        delta_yi = round((_sf(x.get("amount_delta"), 0.0) or 0.0) / 1e8, 1)
        normalized.append({
            "kind": "industry",
            "code": code,
            "name": nm,
            "pct": pct,
            "breadth_pct": br,
            "amount_yi": amt_yi,
            "amount_share_pct": share_pct,
            "amount_delta_yi": delta_yi,
            "member_count": int(x.get("member_count") or 0),
            "holding_hits": list(holdings_by_ind.get(nm) or []),
            "leaders_preview": [
                {
                    "stock_code": str(ld.get("stock_code") or "").zfill(6),
                    "stock_name": str(ld.get("short_name") or ""),
                    "change_pct": round(_sf(ld.get("change_pct"), 0.0) or 0.0, 2),
                }
                for ld in (x.get("leaders") or [])[:3]
                if isinstance(ld, dict)
            ],
        })

    normalized.sort(key=lambda s: (-s["pct"], -s["amount_yi"]))
    sec_map: dict[str, dict[str, Any]] = {}
    short_td = target_date[5:].replace("-", "/") if len(target_date) >= 10 else target_date

    for idx_r, s in enumerate(normalized):
        rank = idx_r + 1
        nm = s["name"]
        pct = s["pct"]
        br = s["breadth_pct"]
        share = s["amount_share_pct"]
        amt_yi = s["amount_yi"]

        prev1 = prev_snapshots[0][1].get(nm) if len(prev_snapshots) >= 1 else None
        prev2 = prev_snapshots[1][1].get(nm) if len(prev_snapshots) >= 2 else None

        # Consecutive strong streak & weak streak (for 2-day ebb confirmation)
        streak_days = 0
        if rank <= 6 and br >= 65.0:
            streak_days = 1
            for _, pmap in prev_snapshots:
                pv = pmap.get(nm)
                if pv and pv["rank"] <= 6:
                    streak_days += 1
                else:
                    break

        weak_days = 0
        if rank > 15 or br < 35.0 or pct < -0.5:
            weak_days = 1
            for _, pmap in prev_snapshots:
                pv = pmap.get(nm)
                if pv and (pv["rank"] > 15 or pv["breadth_pct"] < 35.0 or pv["pct"] < -0.5):
                    weak_days += 1
                else:
                    break

        # Build concise 3-day rank trajectory (oldest -> today)
        traj_parts: list[str] = []
        for pd_s, pmap in reversed(prev_snapshots[:2]):
            pv = pmap.get(nm)
            if pv:
                traj_parts.append(f"{pd_s[5:].replace('-', '/')} #{pv['rank']}")
        traj_parts.append(f"{short_td} #{rank}")
        trajectory = " → ".join(traj_parts)

        # Check recent strong offensive anchor (was Top 5 with real volume & >=+1.8% gain, not defensive safe-haven)
        was_p1_hot = bool(prev1 and prev1["rank"] <= 5 and prev1["pct"] >= 1.8 and prev1["breadth_pct"] >= 70.0 and prev1["amount_share_pct"] >= 1.8)
        was_p2_hot = bool(prev2 and prev2["rank"] <= 5 and prev2["pct"] >= 1.8 and prev2["breadth_pct"] >= 70.0 and prev2["amount_share_pct"] >= 1.8)
        had_washout_rebound = bool(was_p2_hot and prev1 and prev1["rank"] > 10 and rank <= 5)
        is_thin_trap = bool(rank <= 5 and (share < 1.5 or (share < 2.0 and amt_yi < 180.0 and not had_washout_rebound and streak_days < 2)))

        # Calibrated 5-Stage Classification (backed by 2025 IS / 2026 OOS backtest + real 12/29-12/31 calibration)
        if pct >= 3.5 and br >= 85.0 and not is_thin_trap:
            stage_code = "CONSENSUS_BURST"
            stage_label = "⚠️ 强一致高潮（惯性强·禁追高开）"
            stage_tone = "warn"
            advice = "全板块强一致爆发，次日惯性最强但易先分歧：有持仓锁仓看承接，空仓等低开/回踩抗跌核心再上，禁追 >+3% 高开。"
            actionable = True
        elif rank <= 5 and pct >= 1.5 and br >= 70.0 and not is_thin_trap:
            if streak_days >= 2 or had_washout_rebound:
                stage_code = "STRENGTHEN"
                stage_label = f"🔥 持续加强（{'洗盘反包' if had_washout_rebound else f'连续第{streak_days}天'}）"
                stage_tone = "bull"
                advice = "资金连续聚焦主线，优先跟板块内主动领涨或刚放量未加速中军。"
            else:
                stage_code = "START"
                stage_label = "🌱 放量刚启动"
                stage_tone = "bull"
                advice = "首日放量突围，放入重点主线池，观察次日早盘 09:26-09:45 承接确认后切入。"
            actionable = True
        elif is_thin_trap:
            stage_code = "LOW_VOL_TRAP"
            stage_label = "⚠️ 缩量一日游（拦截）"
            stage_tone = "danger"
            advice = f"虽排第 #{rank} 但成交仅占全市场 {share:.1f}%，历史回测次日易回落，防电风扇一日游。"
            actionable = False
        elif was_p1_hot and br >= 12.0 and rank <= 26 and amt_yi >= (prev1["amount_yi"] * 0.72) and pct > -3.5:
            stage_code = "DIVERGE_HOLD"
            stage_label = "🔄 分歧抗跌（紫光买点窗）"
            stage_tone = "bull"
            advice = "昨日进攻主线今日洗盘但成交未死！重点筛里面逆势翻红、站稳5日线的抗跌核心（真·紫光基因）。"
            actionable = True
        elif rank > 15 or br < 35.0 or pct < -0.5:
            stage_code = "EBB"
            stage_label = f"❄️ 退潮/抽血（连弱{weak_days}日）" if weak_days >= 2 else "❄️ 偏弱抽血"
            stage_tone = "danger"
            advice = "资金持续流出方向，坚决远离、不在这里抄底熬时间。"
            actionable = False
        else:
            stage_code = "NEUTRAL"
            stage_label = "〰️ 震荡跟随"
            stage_tone = "neutral"
            advice = "非主线核心方向，暂不消耗 5 万珍贵槽位。"
            actionable = False

        s.update({
            "rank": rank,
            "streak_days": streak_days,
            "weak_days": weak_days,
            "streak_label": stage_label,
            "stage_code": stage_code,
            "stage_label": stage_label,
            "stage_tone": stage_tone,
            "trajectory": trajectory,
            "advice": advice,
            "actionable": actionable,
        })
        sec_map[nm] = s

    # Active mainlines: prioritize today's leading offensive mainlines first (by rank), then DIVERGE_HOLD washout windows
    stage_order = {"CONSENSUS_BURST": 0, "STRENGTHEN": 0, "START": 1, "DIVERGE_HOLD": 2, "NEUTRAL": 4, "LOW_VOL_TRAP": 5, "EBB": 6}
    active_cands = [s for s in normalized if s["actionable"]]
    active_cands.sort(key=lambda s: (stage_order.get(s["stage_code"], 9), s["rank"], -s["amount_yi"]))
    if not active_cands:
        active_cands = [s for s in normalized if s["stage_code"] != "LOW_VOL_TRAP"][:2]
    active_mainlines = active_cands[:4]

    # Ebb & traps: show LOW_VOL_TRAP first (so user explicitly sees blocked one-day traps!) + weakest lagging sectors
    traps = [s for s in normalized if s["stage_code"] == "LOW_VOL_TRAP"]
    weakest = sorted([s for s in normalized if s["stage_code"] == "EBB"], key=lambda s: (s["pct"], s["breadth_pct"]))
    ebb_and_traps = (traps[:2] + weakest)[:4]
    return active_mainlines, ebb_and_traps, sec_map


def build_mainline_three_buckets(
    engine: Engine,
    *,
    sector_name: str,
    sector_code: str = "",
    sector_stage: str = "",
    trade_date: str | None = None,
    limit: int = 24,
) -> dict[str, Any]:
    """Scan an active mainline sector into 3 actionable buckets:
      - core_anti: Diverge Anti-Drop Core ('Ziguang gene')
      - breakout : Fresh Breakout Medium-Core (volume expansion, >=10B, not yet limit-up)
      - pioneer  : Early Lead / Limit-Up Pioneer
    Always filters/flags 688, ST, announcement landmines, and >=4% intraday pullback.
    """
    from server.engine.market_panorama import _is_intraday_now, _load_real_holdings_map, _now_cn, _resolve_target_date
    from server.api.routers.market_home import _lookup_sector_members
    from server.engine.market_truth import attach_capital_flow_breakdown
    from server.engine.solo_risk_guard import screen_landmines

    now_cn = _now_cn()
    is_live = _is_intraday_now(now_cn)
    ck = (str(sector_name or ""), str(sector_stage or ""), str(trade_date or "")[:10], int(limit))
    now_m = time.monotonic()
    with _CACHE_LOCK:
        hit = _BUCKET_CACHE.get(ck)
        if hit and (now_m - hit[0]) < (15.0 if is_live else 60.0):
            return dict(hit[1])

    with engine.connect() as conn:
        td = _resolve_target_date(conn, trade_date)

    raw_members, source = _lookup_sector_members("industry", sector_code, sector_name, td, now=now_cn, limit=400)
    member_map: dict[str, str] = {}
    for r in raw_members:
        sc = str(r.get("stock_code") or "").strip().zfill(6)
        sn = str(r.get("short_name") or sc).strip()
        if len(sc) == 6 and sc.isdigit() and "退" not in sn:
            member_map[sc] = sn

    if not member_map:
        return {
            "status": "ok",
            "sector_name": sector_name,
            "sector_code": sector_code,
            "sector_stage": sector_stage,
            "trade_date": td,
            "total": 0,
            "bucket_counts": {"all": 0, "core_anti": 0, "breakout": 0, "pioneer": 0},
            "stocks": [],
        }

    codes = sorted(member_map.keys())[:600]
    ph = ",".join(f":sc{i}" for i in range(len(codes)))
    binds = {f"sc{i}": c for i, c in enumerate(codes)}

    # Fetch last 20 trading dates from sm_index_kline (~1ms) to bound sm_stock_kline cleanly
    quotes_today: dict[str, dict[str, Any]] = {}
    hist_by_code: dict[str, list[tuple[str, float, float, float]]] = {}  # code -> [(td, close, amount, change_pct)]
    with engine.connect() as conn:
        d_rows = conn.execute(
            text(
                "SELECT DISTINCT trade_date FROM sm_index_kline "
                "WHERE k_type = 1 AND index_code = '000001' AND trade_date <= :d "
                "ORDER BY trade_date DESC LIMIT 22"
            ),
            {"d": td},
        ).fetchall()
        start_d = str(d_rows[-1][0])[:10] if d_rows else td
        krows = conn.execute(
            text(
                f"SELECT stock_code, trade_date, open, high, close, pre_close, amount, change_pct "
                f"FROM sm_stock_kline "
                f"WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s AND :e AND close > 0 AND stock_code IN ({ph}) "
                f"ORDER BY trade_date ASC"
            ),
            {"s": start_d, "e": td, **binds},
        ).fetchall()
        for sc_r, dt_r, o_r, h_r, c_r, pre_r, amt_r, chg_r in krows:
            sc = str(sc_r).strip().zfill(6)
            dt_s = str(dt_r)[:10]
            cl = _sf(c_r, 0.0) or 0.0
            hi = _sf(h_r, cl) or cl
            pre = _sf(pre_r, cl) or cl
            amt = _sf(amt_r, 0.0) or 0.0
            chg = _sf(chg_r)
            if chg is None and pre > 0:
                chg = round((cl / pre - 1.0) * 100.0, 2)
            hist_by_code.setdefault(sc, []).append((dt_s, cl, amt, chg if chg is not None else 0.0))
            if dt_s == td:
                quotes_today[sc] = {
                    "price": round(cl, 2),
                    "high": round(hi, 2),
                    "change_pct": round(chg, 2) if chg is not None else 0.0,
                    "amount_yi": round(amt / 1e8, 2),
                    "is_live": False,
                }

        # Overlay live intraday quotes on live trading day
        if td == now_cn.strftime("%Y-%m-%d") and is_live:
            try:
                crows = conn.execute(
                    text(
                        f"SELECT stock_code, price, high, change_pct, amount, snapshot_at "
                        f"FROM sm_stock_current WHERE stock_code IN ({ph}) AND price > 0"
                    ),
                    binds,
                ).mappings().all()
                for r in crows:
                    if str(r.get("snapshot_at") or "")[:10] != td:
                        continue
                    sc = str(r["stock_code"]).strip().zfill(6)
                    quotes_today[sc] = {
                        "price": round(_sf(r.get("price"), 0.0) or 0.0, 2),
                        "high": round(_sf(r.get("high"), 0.0) or 0.0, 2),
                        "change_pct": round(_sf(r.get("change_pct"), 0.0) or 0.0, 2),
                        "amount_yi": round((_sf(r.get("amount"), 0.0) or 0.0) / 1e8, 2),
                        "is_live": True,
                    }
            except Exception:
                pass

    # Compute sector previous-day average change to spot Ziguang-style anti-drop outperformers!
    prev_day_str = str(d_rows[1][0])[:10] if len(d_rows) >= 2 else ""
    prev_sec_changes = [
        row[3] for rows in hist_by_code.values() for row in rows if prev_day_str and row[0] == prev_day_str
    ]
    prev_sec_avg = (sum(prev_sec_changes) / len(prev_sec_changes)) if prev_sec_changes else 0.0

    holdings_by_code, _ = _load_real_holdings_map(engine)
    scored: list[dict[str, Any]] = []
    for sc, sn in member_map.items():
        q = quotes_today.get(sc)
        if not q or not q.get("price"):
            continue
        px = q["price"]
        hi = q["high"]
        chg = q["change_pct"]
        amt_yi = q["amount_yi"]
        pb_pct = round((hi - px) / hi * 100.0, 2) if (hi and hi > px > 0) else 0.0

        h_rows = hist_by_code.get(sc) or []
        closes = [r[1] for r in h_rows]
        amts = [r[2] for r in h_rows]
        ma5 = round(sum(closes[-5:]) / len(closes[-5:]), 2) if len(closes) >= 3 else None
        ma20 = round(sum(closes[-20:]) / len(closes[-20:]), 2) if len(closes) >= 10 else None
        prev5_amts = amts[-6:-1] if len(amts) >= 4 else amts[:-1]
        avg_amt5 = (sum(prev5_amts) / len(prev5_amts)) if prev5_amts else 0.0
        vol_ratio = round((amt_yi * 1e8) / avg_amt5, 2) if avg_amt5 > 0 else 1.0
        ret10 = round((px / closes[-11] - 1.0) * 100.0, 1) if len(closes) >= 11 and closes[-11] > 0 else 0.0
        prev_chg = next((r[3] for r in h_rows if prev_day_str and r[0] == prev_day_str), None)
        anti_drop_prev = bool(prev_sec_avg <= -0.5 and prev_chg is not None and prev_chg >= 0.5)

        is_688 = sc.startswith("688")
        is_st = "ST" in sn.upper()
        is_held = sc in holdings_by_code
        above_ma = bool(ma5 and px >= ma5 and (ma20 is None or px >= ma20 * 0.995))

        # Assign to 1 of 3 crisp buckets
        if chg >= 9.5:
            if anti_drop_prev and not is_688:
                bucket, bucket_lbl = "core_anti", "🛡️ 分歧抗跌核心（紫光基因）"
                reason = f"上日板块回调({prev_sec_avg:+.1f}%)时它逆势 {prev_chg:+.1f}%，今日直接封板领涨、额 {amt_yi:.1f}亿。"
            else:
                bucket, bucket_lbl = "pioneer", "⚡ 早盘领涨先锋"
                reason = f"涨停先锋（{chg:+.2f}%、额 {amt_yi:.1f}亿、量比 {vol_ratio:.1f}x），用来判断板块强弱标杆。"
        elif anti_drop_prev and above_ma and amt_yi >= 5.0:
            bucket, bucket_lbl = "core_anti", "🛡️ 分歧抗跌核心（紫光基因）"
            reason = f"上日板块跌 {prev_sec_avg:+.1f}% 它逆势 {prev_chg:+.1f}%，今日续强 {chg:+.2f}%、站稳5/20日线。"
        elif amt_yi >= 10.0 and 2.0 <= chg <= 8.5 and above_ma and ret10 <= 22.0:
            bucket, bucket_lbl = "breakout", "🚀 刚放量未加速中军"
            reason = f"成交 {amt_yi:.1f}亿（量比 {vol_ratio:.1f}x）放量站稳 5/20 日线，尚未连板加速（近10日 {ret10:+.1f}%）。"
        elif amt_yi >= 8.0 and chg >= 4.0:
            bucket, bucket_lbl = "pioneer", "⚡ 板块强势先锋"
            reason = f"板块放量走强前排（{chg:+.2f}%、额 {amt_yi:.1f}亿、量比 {vol_ratio:.1f}x）。"
        else:
            bucket, bucket_lbl = "breakout", "🔎 板块活跃观察"
            reason = f"成交 {amt_yi:.1f}亿，涨幅 {chg:+.2f}%，观察量价承接。"

        # Honest confirmation gate (reflecting our 2025/2026 OOS backtest: no blind chasing >+3% high-open!)
        if is_688:
            gate = "🚫 688科创板不可买（仅作板块风向标）"
            gate_tone = "neutral"
        elif is_st:
            gate = "💣 ST风险股自动过滤"
            gate_tone = "danger"
        elif pb_pct >= 4.0:
            gate = f"❌ 高点回落 -{pb_pct:.1f}% 拦截（防套人）"
            gate_tone = "danger"
        elif is_held:
            gate = "💼 你已持有 · 看下方持仓指挥棒"
            gate_tone = "info"
        elif chg >= 9.5:
            gate = "🟡 已涨停 · 仅作板块强弱锚（不追一字/高开>+3%）"
            gate_tone = "warning"
        elif sector_stage == "CONSENSUS_BURST":
            gate = "🟡 板块高潮 · 次日09:26-09:45低吸(-3.5%~+1.5%)不追高"
            gate_tone = "warning"
        elif above_ma and chg >= 0.5 and amt_yi >= 8.0 and vol_ratio >= 1.1 and pb_pct < 3.0:
            gate = "✅ 形态达标 · 待次日09:26红开≥50%且开盘不追高>+2%"
            gate_tone = "safe"
        else:
            gate = "⏳ 观察承接 · 站稳5日线且放量再考虑"
            gate_tone = "neutral"

        # Composite sort score inside buyable pool
        rank_score = (
            (40.0 if bucket == "core_anti" else (28.0 if bucket == "breakout" and amt_yi >= 10.0 and 2.0 <= chg <= 8.5 else 20.0))
            + min(amt_yi, 60.0) * 0.45
            + min(max(chg, -5.0), 12.0) * 1.4
            + (8.0 if above_ma else -6.0)
            - (18.0 if pb_pct >= 4.0 else 0.0)
        )

        scored.append({
            "stock_code": sc,
            "stock_name": sn,
            "price": px,
            "change_pct": chg,
            "amount_yi": amt_yi,
            "vol_ratio_5d": vol_ratio,
            "pullback_pct": pb_pct,
            "ma5": ma5,
            "ma20": ma20,
            "ret10_pct": ret10,
            "is_688": is_688,
            "is_st": is_st,
            "is_held": is_held,
            "bucket": bucket,
            "bucket_label": bucket_lbl,
            "gate_label": gate,
            "gate_tone": gate_tone,
            "reason": reason,
            "_score": rank_score,
        })

    # Balanced selection across the 3 buckets (guarantee buyable non-688 cores NEVER get crowded out!)
    selected: dict[str, dict[str, Any]] = {}
    for s in scored:
        if s["is_held"]:
            selected[s["stock_code"]] = s

    buyable = [s for s in scored if not s["is_688"] and not s["is_st"]]
    for bk, quota in (("core_anti", 8), ("breakout", 8), ("pioneer", 5)):
        pool = sorted([s for s in buyable if s["bucket"] == bk], key=lambda x: -x["_score"])
        added = 0
        for s in pool:
            if len(selected) >= limit or added >= quota:
                break
            if s["stock_code"] not in selected:
                selected[s["stock_code"]] = s
                added += 1

    # Add up to 3 688 pioneers purely as sentiment barometers
    star_pool = sorted([s for s in scored if s["is_688"]], key=lambda x: -x["change_pct"])
    for s in star_pool[:3]:
        if len(selected) >= limit:
            break
        selected.setdefault(s["stock_code"], s)

    top_stocks = sorted(
        selected.values(),
        key=lambda x: (0 if x["is_held"] else 1, 1 if x["is_688"] else 0, -x["_score"]),
    )
    top_codes = [s["stock_code"] for s in top_stocks]
    if top_codes:
        try:
            from server.engine.verified_strategy import classify_drive_nature

            dn_map = classify_drive_nature(engine, td, top_codes)
        except Exception:
            dn_map = {}
        try:
            from server.engine.market_behavior_engine import batch_regulatory_anomaly_map

            with engine.connect() as conn:
                lm_map = screen_landmines(conn, top_codes, td)
                anom_map = batch_regulatory_anomaly_map(conn, top_codes, td)
        except Exception:
            lm_map = {}
            anom_map = {}
        try:
            attach_capital_flow_breakdown(engine, top_stocks, trade_date=td)
        except Exception:
            pass
        for s in top_stocks:
            sc = s["stock_code"]
            s["drive_nature"] = dn_map.get(sc)
            s["landmines"] = list(lm_map.get(sc) or [])
            anom = anom_map.get(sc)
            s["regulatory_anomaly"] = anom
            if s["landmines"]:
                s["gate_label"] = "💣 公告排雷警示：" + "；".join(s["landmines"][:2])
                s["gate_tone"] = "danger"
            elif anom and anom.get("level") == "TRIGGERED" and not s["is_688"] and not s["is_st"] and not s["is_held"]:
                s["gate_label"] = "🚨 " + str(anom.get("label") or "触发严重异动红线") + " · 严禁盲目追高"
                s["gate_tone"] = "danger"
            s.pop("_score", None)

    counts = {
        "all": len(top_stocks),
        "core_anti": sum(1 for s in top_stocks if s["bucket"] == "core_anti"),
        "breakout": sum(1 for s in top_stocks if s["bucket"] == "breakout"),
        "pioneer": sum(1 for s in top_stocks if s["bucket"] == "pioneer"),
    }
    out = {
        "status": "ok",
        "sector_name": sector_name,
        "sector_code": sector_code,
        "sector_stage": sector_stage,
        "trade_date": td,
        "total": len(member_map),
        "bucket_counts": counts,
        "stocks": top_stocks,
    }
    with _CACHE_LOCK:
        _BUCKET_CACHE[ck] = (now_m, out)
        if len(_BUCKET_CACHE) > 48:
            _BUCKET_CACHE.pop(next(iter(_BUCKET_CACHE)))
    return out


def evaluate_holding_command(
    holding: Mapping[str, Any],
    *,
    sector_info: Mapping[str, Any] | None = None,
    weather_light: str = "YELLOW",
    cushion_pct: float = 7.5,
    half_pb_pct: float = 4.0,
    hard_sl_pct: float = -5.0,
) -> dict[str, Any]:
    """Empirically-calibrated Rule 3 Hold-vs-Exit command for a real holding.

    - Cushion >= +7.5%: Lock & run profits on limit-up/healthy MA5; on first >=4% pullback/blown board
      recommend selling half and moving remainder stop to breakeven + MA5.
    - No Cushion (< +7.5%): Hard stop at -5%, 2-day sector ebb + broken MA5 -> unconditional exit,
      sector strong (+1.5%) while stock lags by >= -1.2% -> lagging swap alert.
    - Never panic-sell on a 1-day sector washout alone (proven -30% churn penalty in 2025 IS).
    """
    px = _sf(holding.get("live_price"))
    if px is None:
        px = _sf(holding.get("close"), 0.0) or 0.0
    cost = _sf(holding.get("cost_price"), 0.0) or 0.0
    ma5 = _sf(holding.get("ma5"))
    chg = _sf(holding.get("live_change_pct"))
    if chg is None:
        chg = _sf(holding.get("change_pct"), 0.0) or 0.0
    hi = _sf(holding.get("live_high")) or _sf(holding.get("high"))
    pb_pct = round((hi - px) / hi * 100.0, 2) if (hi and px > 0 and hi > px) else abs(_sf(holding.get("intraday_pullback_pct"), 0.0) or 0.0)

    pnl_pct = _sf(holding.get("pnl_pct"))
    if pnl_pct is None and cost > 0 and px > 0:
        pnl_pct = round((px / cost - 1.0) * 100.0, 2)
    has_cushion = bool(pnl_pct is not None and pnl_pct >= cushion_pct)
    hard_stop_px = round(cost * (1.0 + hard_sl_pct / 100.0), 2) if cost > 0 else (round(px * (1.0 + hard_sl_pct / 100.0), 2) if px > 0 else None)

    sec_pct = _sf((sector_info or {}).get("pct"))
    sec_stage_code = str((sector_info or {}).get("stage_code") or "NEUTRAL")
    sec_stage_label = str((sector_info or {}).get("stage_label") or "震荡跟随")
    sec_weak_days = int((sector_info or {}).get("weak_days") or 0)
    rel_sector = round(chg - sec_pct, 2) if sec_pct is not None else None

    is_limit_up = chg >= 9.5
    broke_ma5 = bool(ma5 is not None and px > 0 and px < ma5)
    hit_hard_stop = bool(pnl_pct is not None and pnl_pct <= hard_sl_pct)
    confirmed_ebb = bool(sec_stage_code == "EBB" and sec_weak_days >= 2)
    lagging_sector = bool(sec_pct is not None and sec_pct >= 1.5 and rel_sector is not None and rel_sector <= -1.2)

    if hit_hard_stop:
        code, badge, tone = "HARD_STOP", "🚨 触发硬止损 · 无条件走", "danger"
        rule = f"浮亏 {pnl_pct:+.1f}% 触及 {hard_sl_pct:.0f}% 硬止损线（{hard_stop_px}）"
        action = "严禁幻想补仓摊平！果断执行止损保住本金，腾出槽位等下一波主线。"
    elif confirmed_ebb and broke_ma5:
        code, badge, tone = "EBB_EXIT", "🚨 主线连弱退潮+破5日线 · 撤退", "danger"
        rule = f"所属板块连续弱势 {sec_weak_days} 日且个股跌破 5 日线（{ma5:.2f}）"
        action = "主线逻辑已彻底退潮，不再恋战，果断清仓保利润/本金。"
    elif has_cushion and is_limit_up:
        code, badge, tone = "LOCK_RUN", "🔒 涨停锁仓 · 让利润奔跑", "safe"
        rule = f"浮盈 {pnl_pct:+.1f}%（安全垫充足）+ 封死涨停"
        action = "忍住手痒绝不卖飞！仅在炸板破分时均价或次日从高点回落 ≥4% 时先卖一半装兜里，余仓守 5 日线。"
    elif has_cushion and pb_pct >= half_pb_pct and not is_limit_up:
        code, badge, tone = "SELL_HALF", "⚡ 先卖一半装兜里 · 余仓提保本", "warning"
        rule = f"浮盈 {pnl_pct:+.1f}%（有安全垫）但日内从高点回落 -{pb_pct:.1f}%（≥{half_pb_pct:.0f}%）"
        action = f"立刻先卖一半把确定利润落袋；剩下一半把止损提到成本保本位并沿 5 日线（{ma5 or '—'}）移动追踪。"
    elif has_cushion and broke_ma5:
        code, badge, tone = "TRAIL_MA5_EXIT", "💰 破5日线兑现利润", "warning"
        rule = f"浮盈 {pnl_pct:+.1f}% 但收盘/现价跌破 5 日线（{ma5:.2f}）"
        action = "已有浮盈且短线趋势跌破 5 日线，果断兑现落袋，绝不让利润坐过山车变倒亏。"
    elif has_cushion:
        code, badge, tone = "LOCK_RUN", "🔒 锁仓拿主升 · 5日线移动防守", "safe"
        rule = f"浮盈 {pnl_pct:+.1f}%（≥+{cushion_pct:.1f}% 安全垫）+ 站稳 5 日线（{ma5 or '—'}）"
        action = f"趋势健康继续拿住博大肉；若盘中冲高回落 ≥{half_pb_pct:.0f}% 先卖一半装兜里，余仓守 5 日线。"
    elif lagging_sector:
        code, badge, tone = "LAGGING_SWAP", "⚠️ 掉队预警（跑输板块）· 考虑换强", "warning"
        rule = f"无安全垫且板块大涨 {sec_pct:+.1f}% 时它仅 {chg:+.1f}%（跑输 {rel_sector:+.1f}%）"
        action = f"资金没选它当核心！若冲高仍弱于板块果断兑现腾槽位去跟真主线；破 5 日线（{ma5 or '—'}）无条件走。"
    elif broke_ma5:
        code, badge, tone = "WEAK_CUT", "⚠️ 破5日线警戒 · 反抽无力先减/走", "danger"
        rule = f"无安全垫且跌破 5 日线（{ma5:.2f}）"
        action = f"反抽站不回 5 日线果断小亏离场，严禁补仓；硬止损线 {hard_stop_px or '—'}。"
    elif weather_light == "RED":
        code, badge, tone = "RED_DEFENSE", "🛡️ 大盘红灯 · 逢反抽收缩防线", "warning"
        rule = "大盘进入红灯退潮防守期"
        action = f"绝不加仓；盯紧 5 日线（{ma5 or '—'}）与硬止损（{hard_stop_px or '—'}），冲高不及预期趁早落袋。"
    else:
        code, badge, tone = "HOLD_WATCH", "👀 盯紧5日线与-5%硬止损", "safe"
        rule = f"未破 5 日线（{ma5 or '—'}），等待浮盈突破 +{cushion_pct:.1f}% 形成安全垫"
        action = f"正常持有观察，一旦跌破 {hard_stop_px or '—'}（-5%）无条件止损，赚超 +{cushion_pct:.1f}% 转入锁仓模式。"

    return {
        "command_code": code,
        "command_badge": badge,
        "command_tone": tone,
        "rule": rule,
        "action": action,
        "pnl_pct": pnl_pct,
        "has_cushion": has_cushion,
        "hard_stop_px": hard_stop_px,
        "intraday_pullback_pct": pb_pct,
        "sector_stage_code": sec_stage_code,
        "sector_stage_label": sec_stage_label,
        "sector_pct": sec_pct,
        "relative_to_sector_pct": rel_sector,
    }


def build_follow_market_desk(
    engine: Engine,
    *,
    requested_date: str | None = None,
    sector_name: str | None = None,
    _force: bool = False,
) -> dict[str, Any]:
    """Build complete unified V3 'Follow the Market' 4-Gear payload."""
    from server.engine.market_panorama import _is_intraday_now, _now_cn, build_market_panorama

    now_cn = _now_cn()
    is_live = _is_intraday_now(now_cn)
    ck = (str(requested_date or "")[:10] or "__LATEST__", str(sector_name or "").strip())
    ttl = 15.0 if is_live else 90.0
    now_m = time.monotonic()

    if not _force:
        with _CACHE_LOCK:
            hit = _FOLLOW_CACHE.get(ck)
            if hit and (now_m - hit[0]) < ttl:
                return dict(hit[1], server_now=now_cn.strftime("%Y-%m-%d %H:%M:%S"))

    pano = build_market_panorama(engine, requested_date=requested_date, _force=_force)
    td = str(pano.get("trade_date") or "")
    intr = pano.get("intraday") or {}
    lm = intr.get("latest_metrics") or {}
    sb = pano.get("strategy_bridge") or {}
    heat = pano.get("short_term_heat") or {}
    verdict = pano.get("verdict") or {}

    # Gear 1: Unified Weather Light
    sb_light = str(sb.get("light") or "YELLOW").upper()
    br_now = _sf(lm.get("breadth_pct"))
    if sb_light == "RED" or (br_now is not None and br_now <= 28.0):
        w_light = "RED"
        w_tag = "🔴 市场退潮 · 锁死开仓（只卖不买）"
    elif sb_light == "GREEN" and (br_now is None or br_now >= 55.0):
        w_light = "GREEN"
        w_tag = "🟢 市场走强 · 积极跟随主线核心"
    else:
        w_light = "YELLOW"
        w_tag = "🟡 分化/高潮承接期 · 禁追高开，只做主线分歧低吸"

    top_news = (pano.get("news_catalysts") or [None])[0]
    news_alert = (
        f"📰 最新突发（{top_news['time']}）：{top_news['title']} · {top_news['continuity']}"
        if top_news
        else "📰 当前窗口暂无突发重磅扰动，专注盘面量价与主线承接。"
    )

    weather = {
        "light": w_light,
        "tag": w_tag,
        "headline": verdict.get("headline") or sb.get("text") or "盘面已同步",
        "cap_text": sb.get("text") or "",
        "stamp": sb.get("stamp") or td,
        "open_compare": (intr.get("open_compare") or {}).get("label") or "",
        "open_compare_tone": (intr.get("open_compare") or {}).get("tone") or "neutral",
        "news_alert": news_alert,
        "metrics": [
            {"k": "全市场红盘率", "v": f"{br_now:.1f}%" if br_now is not None else "—", "sub": "50%为强弱分界线", "tone": "up" if (br_now or 0) >= 50 else "down"},
            {"k": "全A涨幅中位数", "v": f"{lm['median_pct']:+.2f}%" if lm.get("median_pct") is not None else "—", "sub": "多数个股真实盈亏", "tone": "up" if (lm.get("median_pct") or 0) > 0 else "down"},
            {"k": "昨涨停今日均溢价", "v": f"{heat['prev_zt_avg_pct']:+.2f}%" if heat.get("prev_zt_avg_pct") is not None else "—", "sub": ">+1.5%接力才吃肉", "tone": "up" if (heat.get("prev_zt_avg_pct") or 0) > 0 else "down"},
            {"k": "日内大面(>7%回撤)", "v": f"{heat['drawdown_gt7']} 只" if heat.get("drawdown_gt7") is not None else "—", "sub": "越少越安全(>80高危)", "tone": "down" if (heat.get("drawdown_gt7") or 0) >= 80 else "flat"},
        ],
    }

    # Gear 2: 5-Stage Sector Radar (already enriched on panorama!)
    active_mainlines = list(pano.get("leading_sectors") or [])
    ebb_and_traps = list(pano.get("lagging_sectors") or [])
    sec_by_name = {s["name"]: s for s in (active_mainlines + ebb_and_traps) if s.get("name")}
    all_stages_map = dict(pano.get("sector_stages_map") or {})
    for nm, s in sec_by_name.items():
        all_stages_map.setdefault(nm, s)

    chosen_sec = None
    if sector_name and sector_name in sec_by_name:
        chosen_sec = sec_by_name[sector_name]
    elif active_mainlines:
        chosen_sec = active_mainlines[0]

    # Gear 3: 3-Bucket Stock Picker for chosen mainline sector
    if w_light == "RED" or not chosen_sec:
        three_buckets = {
            "status": "locked",
            "locked_by_red_weather": w_light == "RED",
            "sector_name": chosen_sec["name"] if chosen_sec else "",
            "sector_stage": chosen_sec.get("stage_label", "") if chosen_sec else "",
            "bucket_counts": {"all": 0, "core_anti": 0, "breakout": 0, "pioneer": 0},
            "stocks": [],
        }
    else:
        tb = build_mainline_three_buckets(
            engine,
            sector_name=chosen_sec["name"],
            sector_code=chosen_sec.get("code", ""),
            sector_stage=chosen_sec.get("stage_code", ""),
            trade_date=td,
            limit=24,
        )
        tb["locked_by_red_weather"] = False
        tb["sector_stage_label"] = chosen_sec.get("stage_label", "")
        three_buckets = tb

    # Gear 4: Real Holdings Command (attach sector stage + Rule 3 command)
    holdings_cmd_items: list[dict[str, Any]] = []
    try:
        from server.engine.solo_cockpit import build_solo_cockpit_fast

        sc_fast = build_solo_cockpit_fast(engine, requested_date=requested_date)
        raw_hg = ((sc_fast or {}).get("holdings_guard") or {}).get("items") or []
        for h in raw_hg:
            if not h or h.get("source") == "PAPER_V2":
                continue
            mv = _sf(h.get("market_value"), 0.0) or 0.0
            if h.get("source") == "GUOJIN_REAL" and 0 < mv < 2000:
                continue
            ind = str(h.get("industry") or "").strip()
            s_info = all_stages_map.get(ind) or sec_by_name.get(ind)
            cmd = evaluate_holding_command(h, sector_info=s_info, weather_light=w_light)
            holdings_cmd_items.append({
                "stock_code": str(h.get("stock_code") or "").zfill(6),
                "stock_name": str(h.get("stock_name") or ""),
                "industry": ind,
                "price": _sf(h.get("live_price")) or _sf(h.get("close")),
                "change_pct": _sf(h.get("live_change_pct")) if h.get("live_change_pct") is not None else _sf(h.get("change_pct")),
                "cost_price": _sf(h.get("cost_price")),
                "qty": int(h.get("qty") or 0),
                "ma5": _sf(h.get("ma5")),
                **cmd,
            })
    except Exception:
        pass

    # Gear 5: One-Screen 6-Line Action Brief
    top_pick_names = [
        f"{x['stock_name']}({x['stock_code']})"
        for x in (three_buckets.get("stocks") or [])
        if not x.get("is_688") and not x.get("is_st") and (x.get("pullback_pct") or 0) < 4.0 and not x.get("landmines")
    ][:3]
    hold_brief = (
        "；".join(f"{h['stock_name']}：{h['command_badge']}" for h in holdings_cmd_items)
        if holdings_cmd_items
        else "当前系统实盘 0/2 只（若东财已持仓，点「➕ 补录持仓」3秒接入实时拿/跑指挥棒）"
    )
    one_screen_brief = [
        {"k": "市场状态", "v": weather["tag"]},
        {"k": "当前主线与阶段", "v": f"{chosen_sec['name']}（{chosen_sec['stage_label']} · {chosen_sec['trajectory']}）" if chosen_sec else "无主线（全市场退潮防守）"},
        {"k": "重点观察核心", "v": "、".join(top_pick_names) if top_pick_names else "无（红灯锁仓或等待主线分歧买点）"},
        {"k": "持仓实时指令", "v": hold_brief},
        {"k": "放弃 / 离场条件", "v": "大盘红盘跌破 35%、所属主线连弱≥2日退潮且破 5 日线、无垫票跑输板块或触 -5% 硬止损"},
        {"k": "无好机会原则", "v": "坚决空仓等待，绝不在缩量一日游或退潮垃圾板块硬做"},
    ]

    compound_sizing = compute_compound_brake_state(engine)

    payload = {
        "status": "ok",
        "trade_date": td,
        "server_now": now_cn.strftime("%Y-%m-%d %H:%M:%S"),
        "phase_label": pano.get("phase_label") or "",
        "is_live": bool(pano.get("is_live")),
        "weather": weather,
        "sector_radar": {
            "active_mainlines": active_mainlines,
            "ebb_and_traps": ebb_and_traps,
            "selected_sector": chosen_sec["name"] if chosen_sec else "",
        },
        "three_buckets": three_buckets,
        "holdings_command": holdings_cmd_items,
        "compound_sizing": compound_sizing,
        "one_screen_brief": one_screen_brief,
        "backtest_evidence": BACKTEST_EVIDENCE,
    }

    with _CACHE_LOCK:
        _FOLLOW_CACHE[ck] = (now_m, payload)
        if len(_FOLLOW_CACHE) > 24:
            _FOLLOW_CACHE.pop(next(iter(_FOLLOW_CACHE)))
    return payload
