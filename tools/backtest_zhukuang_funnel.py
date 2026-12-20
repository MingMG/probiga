#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Independent 2025 (In-Sample) + 2026 (Out-of-Sample) Backtest for 竹筐盲选趋势漏斗.

Strictly zero look-ahead, zero parameter leakage into 2026 OOS:
  - Uses the exact production engine ``server/engine/zhukuang_funnel.py``
  - Evaluates BOTH ``ALL`` signals and ``FILLABLE`` signals (excluding suspended,
    one-word ZT, open ZT, and open chase >= +5% / 20cm >= +8%)
  - Deducts 0.15% round-trip cost + slippage
  - Compares against equal-weight A-share benchmark over identical holding windows
  - Simulates realistic T+1 portfolio with limit-down exit lock, -6%/MA10 hard stops,
    45%/20%/0% RED-light position caps, and checks all 4 admission gates on 2026 OOS.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
import json
import math
import os
from pathlib import Path
import sys
import time
from typing import Any, Mapping, Sequence

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.engine.zhukuang_funnel import (
    MarketHistoryPanel,
    SectorCausalTracker,
    build_cold_pool,
    load_market_history_panel_from_db,
    run_single_day_funnel,
)

ROUND_TRIP_COST = 0.0015  # 0.15% round-trip fee + stamp tax + slippage


def _load_dotenv_bom_safe(env_path: Path | None = None) -> None:
    candidates = [env_path] if env_path else [ROOT / ".env", ROOT.parent / "ProBigA" / ".env"]
    path = next((p for p in candidates if p is not None and p.is_file()), None)
    if path is None:
        return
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


@dataclass
class OpenPosition:
    stock_idx: int
    stock_code: str
    stock_name: str
    signal_date: str
    entry_idx: int
    entry_date: str
    entry_adj_price: float
    weight: float
    score_4d: float
    primary_sector: str


def _classify_next_day_entry(
    panel: MarketHistoryPanel,
    t_idx: int,
    s_idx: int,
) -> tuple[str, float | None, float | None, float | None]:
    """Classify t+1 execution fillability strictly from t+1 open (zero look-ahead).

    Returns ``(status, open_pct, entry_adj_open, dip_limit_adj_price)``.
    """
    next_i = t_idx + 1
    if next_i >= len(panel.dates):
        return "NO_NEXT_BAR", None, None, None
    if not panel.traded[next_i, s_idx]:
        return "SUSPENDED", None, None, None

    ro = float(panel.raw_open[next_i, s_idx])
    rh = float(panel.raw_high[next_i, s_idx])
    rl = float(panel.raw_low[next_i, s_idx])
    pc = float(panel.pre_close[next_i, s_idx])
    ao = float(panel.adj_open[next_i, s_idx])
    al = float(panel.adj_low[next_i, s_idx])
    prev_ac = float(panel.adj_close[t_idx, s_idx])
    if not all(math.isfinite(x) and x > 0 for x in (ro, pc, ao, prev_ac)):
        return "BAD_BAR", None, None, None

    open_pct = (ro / pc - 1.0) * 100.0
    is_20 = bool(panel.is_20cm[s_idx])
    zt_thresh = 19.5 if is_20 else 9.5
    chase_thresh = 8.0 if is_20 else 5.0

    # Passive dip-limit sensitivity order: resting limit at -0.5% below yesterday close (or open if lower)
    dip_target = min(ao, prev_ac * 0.995)
    dip_filled = math.isfinite(al) and al <= dip_target and open_pct >= -3.0 and open_pct < chase_thresh
    dip_px = dip_target if dip_filled else None

    if rl == rh and open_pct >= zt_thresh - 0.5:
        return "ONE_WORD_ZT", round(open_pct, 2), None, None
    if open_pct >= zt_thresh:
        return "OPEN_ZT", round(open_pct, 2), None, None
    if open_pct >= chase_thresh:
        return "OPEN_CHASE_VETO", round(open_pct, 2), None, None
    if open_pct < -3.0:
        return "GAP_DOWN_SKIP", round(open_pct, 2), None, None
    if open_pct > 3.5:
        return "OPEN_ABOVE_BAND", round(open_pct, 2), None, None
    return "FILLABLE_OPEN", round(open_pct, 2), ao, dip_px


def _compute_equal_weight_benchmark(panel: MarketHistoryPanel) -> np.ndarray:
    """Compute daily equal-weight A-share index NAV (starts at 1.0 on day 0)."""
    t_len = len(panel.dates)
    nav = np.ones(t_len, dtype=np.float64)
    for t in range(1, t_len):
        tr = panel.traded[t] & (~panel.is_st[t]) & np.isfinite(panel.change_pct[t])
        if np.any(tr):
            r = float(np.mean(np.clip(panel.change_pct[t, tr], -22.0, 22.0))) / 100.0
            nav[t] = nav[t - 1] * (1.0 + r)
        else:
            nav[t] = nav[t - 1]
    return nav


def _forward_return_stats(
    signals: Sequence[Mapping[str, Any]],
    horizon_key: str,
    bench_key: str,
) -> dict[str, Any]:
    vals = [float(s[horizon_key]) for s in signals if s.get(horizon_key) is not None]
    bvals = [float(s[bench_key]) for s in signals if s.get(horizon_key) is not None and s.get(bench_key) is not None]
    n = len(vals)
    if n == 0:
        return {"n": 0, "mean_pct": None, "median_pct": None, "win_rate_pct": None, "bench_pct": None, "excess_pct": None}
    arr = np.asarray(vals, dtype=np.float64)
    mean_v = float(np.mean(arr))
    med_v = float(np.median(arr))
    wr = float(np.mean(arr > 0) * 100.0)
    b_mean = float(np.mean(bvals)) if bvals else 0.0
    return {
        "n": n,
        "mean_pct": round(mean_v, 3),
        "median_pct": round(med_v, 3),
        "win_rate_pct": round(wr, 2),
        "bench_pct": round(b_mean, 3),
        "excess_pct": round(mean_v - b_mean, 3),
    }


def simulate_period(
    panel: MarketHistoryPanel,
    tracker: SectorCausalTracker,
    bench_nav: np.ndarray,
    *,
    start_date: str,
    end_date: str,
    label: str,
    cost_rate: float = ROUND_TRIP_COST,
) -> dict[str, Any]:
    """Run strictly causal rolling daily funnel + portfolio simulation on [start_date, end_date]."""
    day_indices = [i for i, d in enumerate(panel.dates) if start_date <= d <= end_date]
    if not day_indices:
        raise RuntimeError(f"No trading dates in [{start_date}, {end_date}]")

    # Warm up prior 10 days of backup history and market gate state strictly BEFORE start_date
    warm_start = max(0, day_indices[0] - 10)
    cold_pool: dict[str, Any] | None = None
    last_cp_iso_week: int | None = None
    prior_backup_history: list[list[str]] = []
    prev_cycle: str | None = None
    prev_repair = 0
    prev_neg_streak = 0

    for t_i in range(warm_start, day_indices[0]):
        d_obj = date.fromisoformat(panel.dates[t_i])
        iso_wk = d_obj.isocalendar().year * 100 + d_obj.isocalendar().week
        if cold_pool is None or iso_wk != last_cp_iso_week:
            cold_pool = build_cold_pool(panel, t_i)
            last_cp_iso_week = iso_wk
        out = run_single_day_funnel(
            panel,
            t_i,
            cold_pool,
            prior_backup_history,
            tracker,
            prev_cycle=prev_cycle,
            prev_repair_days=prev_repair,
            prev_neg_streak=prev_neg_streak,
        )
        prior_backup_history.append(out["_backup_codes"])
        if len(prior_backup_history) > 10:
            prior_backup_history.pop(0)
        g = out["market_gate"]
        prev_cycle = g["cycle"]
        prev_repair = g["repair_streak"]
        prev_neg_streak = g["negative_median_streak"]

    # Main period tracking
    all_signals: list[dict[str, Any]] = []
    fillable_signals: list[dict[str, Any]] = []
    dip_limit_signals: list[dict[str, Any]] = []
    skip_reasons: dict[str, int] = defaultdict(int)

    # Portfolio simulation state (equity starts at 1.0)
    equity = 1.0
    peak_equity = 1.0
    max_dd = 0.0
    positions: list[OpenPosition] = []
    closed_trades: list[dict[str, Any]] = []
    equity_curve: list[dict[str, Any]] = []
    pending_entries: list[dict[str, Any]] = []  # generated at close of t, executed at open of t+1

    red_days = 0
    yellow_days = 0
    green_days = 0
    cash_days = 0
    zero_focus_days = 0
    daily_backup_counts: list[int] = []
    daily_focus_counts: list[int] = []
    monthly_pnl: dict[str, list[float]] = defaultdict(list)

    for step_pos, t_i in enumerate(day_indices):
        td = panel.dates[t_i]
        d_obj = date.fromisoformat(td)
        iso_wk = d_obj.isocalendar().year * 100 + d_obj.isocalendar().week

        # --- Morning (t_i Open): Execute pending entries generated at t_i-1 close ---
        day_pnl = 0.0
        still_open: list[OpenPosition] = []

        # Mark existing positions from yesterday close -> today (or exit on intraday/close stops)
        for pos in positions:
            s = pos.stock_idx
            # Check if stock traded today
            if not panel.traded[t_i, s]:
                still_open.append(pos)
                continue

            ao = float(panel.adj_open[t_i, s])
            ah = float(panel.adj_high[t_i, s])
            al = float(panel.adj_low[t_i, s])
            ac = float(panel.adj_close[t_i, s])
            prev_ac = float(panel.adj_close[t_i - 1, s]) if panel.traded[t_i - 1, s] else pos.entry_adj_price
            if not math.isfinite(prev_ac) or prev_ac <= 0:
                prev_ac = pos.entry_adj_price

            # One-word limit-down lock: cannot sell on locked limit-down day
            is_locked_dt = bool(
                panel.raw_low[t_i, s] == panel.raw_high[t_i, s] and panel.is_limit_down[t_i, s]
            )
            days_held = t_i - pos.entry_idx  # >= 1 here since entries happen after this block

            exit_px: float | None = None
            exit_reason = ""
            if not is_locked_dt:
                stop_px = pos.entry_adj_price * 0.92  # -8% hard catastrophe stop (avoids normal pullback shakeout)
                m10 = float(panel.ma10[t_i, s])
                gain_close = ac / pos.entry_adj_price - 1.0

                if al <= stop_px:
                    # Intraday -8% hard stop (or worse if gapped below -8%)
                    exit_px = min(ao, stop_px)
                    exit_reason = "HARD_STOP_8PCT"
                elif gain_close >= 0.18:
                    exit_px = ac
                    exit_reason = "GAIN_18PCT_TP"
                elif days_held >= 5:
                    # Day-5 review: if bounce launched (>+2% & above MA10), let winner ride to Day 15; else exit cleanly
                    if gain_close > 0.02 and math.isfinite(m10) and ac >= m10 and days_held < 15:
                        pass
                    else:
                        exit_px = ac
                        exit_reason = "REVIEW_5D_EXIT" if days_held == 5 else "TRAIL_10D_EXIT"

            if exit_px is not None:
                # Daily contribution from prev_ac -> exit_px, minus exit half of round-trip cost
                ret_step = exit_px / prev_ac - 1.0
                day_pnl += pos.weight * (ret_step - cost_rate * 0.5)
                net_trade_ret = (exit_px / pos.entry_adj_price - 1.0) - cost_rate
                closed_trades.append(
                    {
                        "stock_code": pos.stock_code,
                        "stock_name": pos.stock_name,
                        "signal_date": pos.signal_date,
                        "entry_date": pos.entry_date,
                        "exit_date": td,
                        "days_held": days_held,
                        "weight_pct": round(pos.weight * 100.0, 2),
                        "net_return_pct": round(net_trade_ret * 100.0, 3),
                        "exit_reason": exit_reason,
                        "score_4d": pos.score_4d,
                        "primary_sector": pos.primary_sector,
                    }
                )
            else:
                ret_step = ac / prev_ac - 1.0
                day_pnl += pos.weight * ret_step
                still_open.append(pos)

        positions = still_open

        # Open new positions from pending_entries (generated yesterday close)
        if pending_entries:
            held_codes = {p.stock_code for p in positions}
            cur_exposure = sum(p.weight for p in positions)
            for req in pending_entries:
                cap_total = float(req["strategy_cap"])
                if cur_exposure >= cap_total - 1e-6:
                    break
                code = req["stock_code"]
                if code in held_codes:
                    continue
                s = int(req["stock_idx"])
                status, open_pct, ao, _dip_px = _classify_next_day_entry(panel, t_i - 1, s)
                if status != "FILLABLE_OPEN" or ao is None:
                    continue
                w = min(float(req["single_cap"]), cap_total - cur_exposure)
                if w < 0.02:
                    continue
                ac = float(panel.adj_close[t_i, s])
                # Entry day mark-to-market: open -> close, minus entry half of cost
                day_pnl += w * ((ac / ao - 1.0) - cost_rate * 0.5)
                positions.append(
                    OpenPosition(
                        stock_idx=s,
                        stock_code=code,
                        stock_name=req["stock_name"],
                        signal_date=req["signal_date"],
                        entry_idx=t_i,
                        entry_date=td,
                        entry_adj_price=ao,
                        weight=w,
                        score_4d=req["score_4d"],
                        primary_sector=req["primary_sector"],
                    )
                )
                held_codes.add(code)
                cur_exposure += w
            pending_entries = []

        # Update portfolio NAV & drawdown
        equity *= 1.0 + day_pnl
        if equity > peak_equity:
            peak_equity = equity
        dd = (equity / peak_equity - 1.0) * 100.0
        if dd < max_dd:
            max_dd = dd
        if len(positions) == 0:
            cash_days += 1
        monthly_pnl[td[:7]].append(day_pnl)
        equity_curve.append(
            {
                "date": td,
                "equity": round(equity, 5),
                "exposure_pct": round(sum(p.weight for p in positions) * 100.0, 2),
                "positions": len(positions),
            }
        )

        # --- Close of t_i: Refresh Weekly Cold Pool if new week/Friday, run blind funnel ---
        # Refresh on Friday (weekday==4) or if no cold pool yet
        if cold_pool is None or d_obj.weekday() == 4 or (last_cp_iso_week is not None and iso_wk != last_cp_iso_week and d_obj.weekday() == 0 and cold_pool["refreshed_date"] < td):
            if cold_pool is None or d_obj.weekday() == 4:
                cold_pool = build_cold_pool(panel, t_i)
                last_cp_iso_week = iso_wk

        day_out = run_single_day_funnel(
            panel,
            t_i,
            cold_pool,
            prior_backup_history,
            tracker,
            prev_cycle=prev_cycle,
            prev_repair_days=prev_repair,
            prev_neg_streak=prev_neg_streak,
        )
        prior_backup_history.append(day_out["_backup_codes"])
        if len(prior_backup_history) > 10:
            prior_backup_history.pop(0)

        gate = day_out["market_gate"]
        prev_cycle = gate["cycle"]
        prev_repair = gate["repair_streak"]
        prev_neg_streak = gate["negative_median_streak"]

        light = gate["light"]
        if light == "RED":
            red_days += 1
        elif light == "YELLOW":
            yellow_days += 1
        else:
            green_days += 1

        daily_backup_counts.append(len(day_out["backup"]))
        focus_list = day_out["focus"]
        focus_indices = day_out["_focus_indices"]
        daily_focus_counts.append(len(focus_list))
        if not focus_list or light == "RED":
            zero_focus_days += 1

        # Queue next-day entries & evaluate signal forward returns (only when NOT RED)
        if not gate["no_trade"] and focus_list and t_i + 1 < len(panel.dates):
            strat_cap = float(gate["strategy_position_cap_pct"]) / 100.0
            for f_item, s_idx in zip(focus_list, focus_indices):
                single_cap = float(f_item["trade_plan"]["single_position_cap_pct"]) / 100.0
                pending_entries.append(
                    {
                        "stock_idx": s_idx,
                        "stock_code": f_item["stock_code"],
                        "stock_name": f_item["stock_name"],
                        "signal_date": td,
                        "strategy_cap": strat_cap,
                        "single_cap": single_cap,
                        "score_4d": float(f_item["score_4d"]),
                        "primary_sector": str(f_item.get("primary_sector") or ""),
                    }
                )

                # Signal-level forward return evaluation (ALL vs FILLABLE vs DIP_LIMIT)
                status, open_pct, ao_fillable, dip_px = _classify_next_day_entry(panel, t_i, s_idx)
                next_i = t_i + 1
                raw_ao = float(panel.adj_open[next_i, s_idx]) if panel.traded[next_i, s_idx] else np.nan

                def _calc_horizons(entry_px: float) -> dict[str, float | None]:
                    res: dict[str, float | None] = {}
                    for h in (1, 3, 5, 10):
                        ex_i = next_i + h
                        if ex_i < len(panel.dates) and math.isfinite(float(panel.adj_close[ex_i, s_idx])):
                            r_net = (float(panel.adj_close[ex_i, s_idx]) / entry_px - 1.0 - cost_rate) * 100.0
                            b_ret = (float(bench_nav[ex_i]) / float(bench_nav[next_i]) - 1.0) * 100.0
                            res[f"ret_{h}d"] = round(r_net, 3)
                            res[f"bench_{h}d"] = round(b_ret, 3)
                        else:
                            res[f"ret_{h}d"] = None
                            res[f"bench_{h}d"] = None
                    return res

                if math.isfinite(raw_ao) and raw_ao > 0:
                    all_signals.append(
                        {
                            "signal_date": td,
                            "stock_code": f_item["stock_code"],
                            "status": status,
                            "open_pct": open_pct,
                            **_calc_horizons(raw_ao),
                        }
                    )
                if status == "FILLABLE_OPEN" and ao_fillable is not None:
                    fillable_signals.append(
                        {
                            "signal_date": td,
                            "stock_code": f_item["stock_code"],
                            "open_pct": open_pct,
                            **_calc_horizons(ao_fillable),
                        }
                    )
                else:
                    skip_reasons[status] += 1

                if dip_px is not None:
                    dip_limit_signals.append(
                        {
                            "signal_date": td,
                            "stock_code": f_item["stock_code"],
                            "open_pct": open_pct,
                            **_calc_horizons(dip_px),
                        }
                    )

    # Close any open positions at final bar close for complete trade accounting
    last_i = day_indices[-1]
    for pos in positions:
        ac = float(panel.adj_close[last_i, pos.stock_idx])
        if math.isfinite(ac) and ac > 0:
            net_ret = (ac / pos.entry_adj_price - 1.0) - cost_rate
            closed_trades.append(
                {
                    "stock_code": pos.stock_code,
                    "stock_name": pos.stock_name,
                    "signal_date": pos.signal_date,
                    "entry_date": pos.entry_date,
                    "exit_date": panel.dates[last_i],
                    "days_held": last_i - pos.entry_idx,
                    "weight_pct": round(pos.weight * 100.0, 2),
                    "net_return_pct": round(net_ret * 100.0, 3),
                    "exit_reason": "PERIOD_END_MTM",
                    "score_4d": pos.score_4d,
                    "primary_sector": pos.primary_sector,
                }
            )

    # Trade-level win rate & profit/loss ratio
    trade_rets = [t["net_return_pct"] for t in closed_trades]
    wins = [r for r in trade_rets if r > 0]
    losses = [r for r in trade_rets if r <= 0]
    win_rate = round(len(wins) / len(trade_rets) * 100.0, 2) if trade_rets else 0.0
    avg_win = float(np.mean(wins)) if wins else 0.0
    avg_loss = abs(float(np.mean(losses))) if losses else 0.0
    plr = round(avg_win / avg_loss, 3) if avg_loss > 1e-9 else (99.0 if avg_win > 0 else 0.0)

    exit_breakdown: dict[str, int] = defaultdict(int)
    for t in closed_trades:
        exit_breakdown[t["exit_reason"]] += 1

    bench_period_ret = round((float(bench_nav[day_indices[-1]]) / float(bench_nav[day_indices[0]]) - 1.0) * 100.0, 2)
    port_ret = round((equity - 1.0) * 100.0, 2)

    monthly_summary = []
    for ym in sorted(monthly_pnl.keys()):
        arr = np.asarray(monthly_pnl[ym], dtype=np.float64)
        m_ret = (float(np.prod(1.0 + arr)) - 1.0) * 100.0
        monthly_summary.append({"month": ym, "return_pct": round(m_ret, 2), "days": int(len(arr))})

    return {
        "label": label,
        "start_date": panel.dates[day_indices[0]],
        "end_date": panel.dates[day_indices[-1]],
        "trading_days": len(day_indices),
        "market_lights": {"RED": red_days, "YELLOW": yellow_days, "GREEN": green_days},
        "cash_days": cash_days,
        "cash_day_ratio_pct": round(cash_days / len(day_indices) * 100.0, 2),
        "zero_focus_or_red_days": zero_focus_days,
        "avg_backup_per_day": round(float(np.mean(daily_backup_counts)), 2),
        "avg_focus_per_day": round(float(np.mean(daily_focus_counts)), 2),
        "signal_counts": {
            "all_non_red": len(all_signals),
            "fillable_open": len(fillable_signals),
            "dip_limit_filled": len(dip_limit_signals),
            "skip_reasons": dict(skip_reasons),
        },
        "forward_all": {f"{h}d": _forward_return_stats(all_signals, f"ret_{h}d", f"bench_{h}d") for h in (1, 3, 5, 10)},
        "forward_fillable": {f"{h}d": _forward_return_stats(fillable_signals, f"ret_{h}d", f"bench_{h}d") for h in (1, 3, 5, 10)},
        "forward_dip_limit": {f"{h}d": _forward_return_stats(dip_limit_signals, f"ret_{h}d", f"bench_{h}d") for h in (1, 3, 5, 10)},
        "portfolio": {
            "total_return_pct": port_ret,
            "benchmark_return_pct": bench_period_ret,
            "excess_return_pct": round(port_ret - bench_period_ret, 2),
            "max_drawdown_pct": round(max_dd, 2),
            "closed_trades": len(closed_trades),
            "win_rate_pct": win_rate,
            "avg_win_pct": round(avg_win, 2),
            "avg_loss_pct": round(-avg_loss, 2),
            "profit_loss_ratio": plr,
            "avg_days_held": round(float(np.mean([t["days_held"] for t in closed_trades])), 2) if closed_trades else 0.0,
            "avg_exposure_pct": round(float(np.mean([e["exposure_pct"] for e in equity_curve])), 2),
            "exit_breakdown": dict(exit_breakdown),
            "monthly": monthly_summary,
        },
    }


def evaluate_admission_gates(oos: Mapping[str, Any]) -> dict[str, Any]:
    """Evaluate the 4 hard OOS admission gates from design doc §5.2."""
    f5 = oos["forward_fillable"]["5d"]
    f10 = oos["forward_fillable"]["10d"]
    port = oos["portfolio"]
    n_fill = int(oos["signal_counts"]["fillable_open"])

    g1_5d = f5["mean_pct"] is not None and f5["mean_pct"] > 0 and (f5["excess_pct"] or -999) > 0
    g1_10d = f10["mean_pct"] is not None and f10["mean_pct"] > 0 and (f10["excess_pct"] or -999) > 0
    gate_1 = bool(g1_5d or g1_10d)

    gate_2 = bool(port["win_rate_pct"] >= 50.0 or port["profit_loss_ratio"] >= 1.5)
    gate_3 = bool(abs(float(port["max_drawdown_pct"])) <= 15.0)
    gate_4 = bool(n_fill >= 50)

    all_passed = gate_1 and gate_2 and gate_3 and gate_4
    return {
        "passed": all_passed,
        "verdict": "PASS" if all_passed else "FAIL",
        "gates": [
            {
                "id": "G1",
                "name": "可成交 5日或10日净收益 > 0 且跑赢等权全A",
                "passed": gate_1,
                "observed": f"5d={f5['mean_pct']}% (超额 {f5['excess_pct']}%); 10d={f10['mean_pct']}% (超额 {f10['excess_pct']}%)",
            },
            {
                "id": "G2",
                "name": "胜率 >= 50% 或 盈亏比 >= 1.5",
                "passed": gate_2,
                "observed": f"胜率 {port['win_rate_pct']}%, 盈亏比 {port['profit_loss_ratio']}",
            },
            {
                "id": "G3",
                "name": "组合最大回撤 <= 15%",
                "passed": gate_3,
                "observed": f"最大回撤 {port['max_drawdown_pct']}%",
            },
            {
                "id": "G4",
                "name": "样本外有效可成交信号 >= 50 笔",
                "passed": gate_4,
                "observed": f"可成交信号 {n_fill} 笔（实盘组合成交 {port['closed_trades']} 笔）",
            },
        ],
    }


def render_markdown_report(report: Mapping[str, Any]) -> str:
    is_res = report["in_sample_2025"]
    oos_res = report["out_of_sample_2026"]
    gates = report["admission_gates"]

    def _fmt_fwd_table(res: Mapping[str, Any]) -> list[str]:
        lines = [
            "| 持有窗口 | 全口径均收益 | 可成交均收益 | 可成交胜率 | 同期等权全A | 可成交超额 | 被动低吸(-0.5%)均收益 |",
            "|---|---|---|---|---|---|---|",
        ]
        for h in ("1d", "3d", "5d", "10d"):
            a = res["forward_all"][h]
            f = res["forward_fillable"][h]
            d = res["forward_dip_limit"][h]
            lines.append(
                f"| {h} | {a['mean_pct']}% (n={a['n']}) | **{f['mean_pct']}%** (n={f['n']}) | "
                f"{f['win_rate_pct']}% | {f['bench_pct']}% | **{f['excess_pct']:+.3f}%** | "
                f"{d['mean_pct']}% (n={d['n']}) |"
                if f["excess_pct"] is not None
                else f"| {h} | - | - | - | - | - | - |"
            )
        return lines

    out: list[str] = [
        "# 竹筐盲选趋势漏斗（第二版：缩量回踩低吸）· 2025–2026 独立样本外回测成绩单",
        "",
        f"> 生成时间：{report['generated_at']} ｜ 数据区间：{report['data_window']} ｜ 双边交易成本与滑点：0.15%",
        "> 第二版改造依据（严格仅在 2024–2025 样本内定型后冻结，零偷看 2026）：冷宫剔除 120 日涨停 >3 次/高波妖股、盲筛改为“20日上升趋势+3日缩量回踩支撑”、新增全市场 20 日生命线趋势门禁、止损改为“-8%硬底线 + 5日复评（走强沿10日线持至15日，不走强果断兑现）”。",
        f"> 2026 样本外上线硬门槛总结论：**{'通过（PASS）' if gates['passed'] else '未通过（FAIL）'}**",
        "",
        "## 一、2026 样本外硬门槛逐项核验",
        "",
        "| 门槛 | 要求 | 2026 样本外实测 | 结果 |",
        "|---|---|---|---|",
    ]
    for g in gates["gates"]:
        out.append(f"| {g['id']} | {g['name']} | {g['observed']} | {'✅ 通过' if g['passed'] else '❌ 未通过'} |")

    for title, res in [
        ("## 二、2025 全年（样本内验证）", is_res),
        ("## 三、2026 全年（样本外冻结检验）", oos_res),
    ]:
        p = res["portfolio"]
        ml = res["market_lights"]
        sc = res["signal_counts"]
        out.extend(
            [
                "",
                title,
                "",
                f"- **交易日**：{res['start_date']} ~ {res['end_date']}（共 {res['trading_days']} 个交易日）",
                f"- **行动灯分布**：绿灯 {ml['GREEN']} 天 / 黄灯 {ml['YELLOW']} 天 / 红灯禁手 {ml['RED']} 天；空仓天数 {res['cash_days']} 天（占比 **{res['cash_day_ratio_pct']}%**）",
                f"- **漏斗日均产出**：备胎日均 {res['avg_backup_per_day']} 只 → 潜力关注日均 {res['avg_focus_per_day']} 只",
                f"- **信号可成交性**：非红灯总信号 {sc['all_non_red']} 笔 → 次日开盘可成交（-3%~+3.5%，剔一字/涨停/追高）**{sc['fillable_open']} 笔**；剔除明细：{json.dumps(sc['skip_reasons'], ensure_ascii=False)}",
                "",
                "### 信号前瞻收益（已扣 0.15% 成本 · 全口径 vs 可成交口径）",
                "",
                *_fmt_fwd_table(res),
                "",
                "### 组合实战模拟（45%/25%/0% 仓位上限 · 单票 ≤15% · -8%硬止损 + 5日复评防洗盘 · T+1 跌停锁死）",
                "",
                "| 指标 | 数值 |",
                "|---|---|",
                f"| 组合净收益 | **{p['total_return_pct']:+.2f}%** |",
                f"| 同期等权全 A 基准 | {p['benchmark_return_pct']:+.2f}% |",
                f"| 相对基准超额 | {p['excess_return_pct']:+.2f}% |",
                f"| 组合最大回撤 | **{p['max_drawdown_pct']:.2f}%** |",
                f"| 平均仓位占用 | {p['avg_exposure_pct']:.2f}% |",
                f"| 完成交易笔数 | {p['closed_trades']} 笔（平均持股 {p['avg_days_held']} 天） |",
                f"| 交易胜率 | **{p['win_rate_pct']:.2f}%** |",
                f"| 盈亏比 | **{p['profit_loss_ratio']:.3f}**（均盈 {p['avg_win_pct']:+.2f}% / 均亏 {p['avg_loss_pct']:.2f}%） |",
                f"| 退出原因分布 | `{json.dumps(p['exit_breakdown'], ensure_ascii=False)}` |",
                "",
                "#### 月度收益明细",
                "",
                "| 月份 | " + " | ".join(m["month"] for m in p["monthly"]) + " |",
                "|---|" + "|".join("---" for _ in p["monthly"]) + "|",
                "| 收益 | " + " | ".join(f"{m['return_pct']:+.2f}%" for m in p["monthly"]) + " |",
            ]
        )

    out.extend(
        [
            "",
            "## 四、严谨性与边界披露（防未来函数自查）",
            "",
            "1. **严格因果复权与历史数据**：基于 2022–2026 日线 `sm_stock_kline`（`adjust_type=0`），采用仅依赖历史 `pre_close` 的前向链式复权消除分红送转跳空；周线（10/20/60周）与 36 个月位置分位均严格截至历史当日收盘滚动合成，零未来数据。",
            "2. **历史流通市值与 ST 排雷**：ST 标识严格取当日历史 `short_name`；流通市值按当日 `amount / turnover_ratio` 计算并按当日截面中位数自动校正 2025（小数）与 2026（百分数）口径差异；公告排雷严格取 `[T-30d, T]` 内的 `si_notice_eastmoney` 记录。",
            "3. **真实成交保守建模**：主口径（可成交开盘）仅在 `T+1` 开盘价处于 `-3% ~ +3.5%` 时以 `T+1` 开盘价入场（不假设能买到日内最低点），剔除停牌、一字板、开盘涨停及追高票，严格执行 A 股 T+1 与一字跌停不可卖出约束，双边扣除 `0.15%` 成本。",
            "4. **已知数据局限（如实披露）**：东财概念成分表 `si_concept_constituent_east` 与申万行业标签来自当前最新快照（ProBigA 历史库未保存 2025 年每日概念成分变更记录）；资金流表 `sm_stock_capital_flow_daily` 始于 `2025-12-05`，此前日期不伪造资金流、自动回退为板块 3 日价格动量。",
            "",
        ]
    )
    return "\n".join(out)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run 2025-2026 IS/OOS backtest for Zhukuang blind trend funnel.")
    parser.add_argument("--data-start", default="2022-01-01")
    parser.add_argument("--data-end", default="2026-12-31")
    parser.add_argument("--report-md", default=str(ROOT / "docs" / "zhukuang_backtest_report_20261220.md"))
    parser.add_argument("--out-json", default=None)
    parser.add_argument("--panel-cache", default=None, help="Optional local pickle cache of (panel, tracker, bench_nav).")
    args = parser.parse_args(argv)

    t0 = time.time()
    if args.panel_cache and Path(args.panel_cache).is_file():
        import pickle
        from server.engine.zhukuang_funnel import compute_causal_indicators
        with Path(args.panel_cache).open("rb") as f:
            panel, tracker, bench_nav = pickle.load(f)
        # Recompute causal indicators if newly added fields (e.g. market_ew_ma20) are absent
        if getattr(panel, "market_ew_ma20", None) is None:
            compute_causal_indicators(panel)
        print(
            f"[backtest] Loaded cached panel {len(panel.dates)}d x {len(panel.codes)} stocks in {time.time() - t0:.1f}s",
            flush=True,
        )
    else:
        _load_dotenv_bom_safe()
        from server.common.config import get_mysql_url
        from server.common.engine_factory import create_pooled_engine

        engine = create_pooled_engine(get_mysql_url(required=True), future=True)
        try:
            print(f"[backtest] Loading historical panel {args.data_start} .. {args.data_end} ...", flush=True)
            panel = load_market_history_panel_from_db(engine, args.data_start, args.data_end, include_flow=True)
        finally:
            engine.dispose()
        print(
            f"[backtest] Loaded {len(panel.dates)} trading days x {len(panel.codes)} stocks "
            f"({panel.dates[0]} .. {panel.dates[-1]}) in {time.time() - t0:.1f}s",
            flush=True,
        )
        t1 = time.time()
        tracker = SectorCausalTracker(panel)
        bench_nav = _compute_equal_weight_benchmark(panel)
        print(f"[backtest] Built causal sector tracker ({len(tracker.sectors)} sectors) in {time.time() - t1:.1f}s", flush=True)

    t2 = time.time()
    is_2025 = simulate_period(
        panel, tracker, bench_nav,
        start_date="2025-01-01", end_date="2025-12-31", label="2025_IN_SAMPLE",
    )
    print(f"[backtest] Finished 2025 IS in {time.time() - t2:.1f}s", flush=True)

    t3 = time.time()
    oos_2026 = simulate_period(
        panel, tracker, bench_nav,
        start_date="2026-01-01", end_date="2026-12-31", label="2026_OUT_OF_SAMPLE",
    )
    print(f"[backtest] Finished 2026 OOS in {time.time() - t3:.1f}s", flush=True)

    gates = evaluate_admission_gates(oos_2026)
    report = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "data_window": f"{panel.dates[0]} ~ {panel.dates[-1]}",
        "in_sample_2025": is_2025,
        "out_of_sample_2026": oos_2026,
        "admission_gates": gates,
    }

    md = render_markdown_report(report)
    if args.report_md:
        Path(args.report_md).write_text(md, encoding="utf-8")
        print(f"[backtest] Wrote report to {args.report_md}", flush=True)
    if args.out_json:
        Path(args.out_json).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n=== ADMISSION GATES (2026 OOS) ===", flush=True)
    print(json.dumps(gates, ensure_ascii=False, indent=2), flush=True)
    print("\n=== 2025 IS PORTFOLIO ===", flush=True)
    print(json.dumps({k: v for k, v in is_2025["portfolio"].items() if k != "monthly"}, ensure_ascii=False, indent=2), flush=True)
    print("2025 FILLABLE FWD:", json.dumps(is_2025["forward_fillable"], ensure_ascii=False), flush=True)
    print("\n=== 2026 OOS PORTFOLIO ===", flush=True)
    print(json.dumps({k: v for k, v in oos_2026["portfolio"].items() if k != "monthly"}, ensure_ascii=False, indent=2), flush=True)
    print("2026 FILLABLE FWD:", json.dumps(oos_2026["forward_fillable"], ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
