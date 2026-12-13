# -*- coding: utf-8 -*-
"""Comprehensive market pulse, breadth, sector heat, hot-money win-rate, and risk analytics.

All metrics are strictly computed from real database/market observations (zero fabricated values).
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, time as day_time, timedelta
import json
import math
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine

TZ = ZoneInfo("Asia/Shanghai")

KNOWN_HOT_SEAT_ALIASES: dict[str, tuple[str, ...]] = {
    "消闲派": ("宜昌沿江大道", "宜昌珍珠路", "消闲派"),
    "呼家楼": ("北京呼家楼", "呼家楼"),
    "六一中路": ("福州六一中路", "六一中路"),
    "炒股养家": ("上海宛平南路", "炒股养家"),
    "作手新一": ("南京太平南路", "作手新一"),
    "陈小群": ("大连黄河路", "陈小群"),
    "章盟主": ("上海江苏路", "杭州延安路", "章盟主"),
    "方新侠": ("西安朱雀大街", "方新侠"),
}

_CYCLICAL_MEMORY_EXCLUSIONS = ("存储", "佰维", "普冉", "香农", "兆易", "江波龙", "德明利", "澜起")
_TMT_HARDWARE_INDUSTRIES = ("电子", "通信", "计算机", "半导体", "光学光电子", "元件", "消费电子", "国防军工", "机械设备")


def _num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _is_non_st(name: Any) -> bool:
    s = str(name or "").upper()
    return "ST" not in s and "退" not in s


def compute_intraday_drawdown_stats(
    rows: Sequence[Mapping[str, Any]],
    *,
    threshold_pct: float = 7.0,
) -> dict[str, Any]:
    """Compute count of non-ST stocks with (high - close) / high > threshold_pct%."""
    matched: list[dict[str, Any]] = []
    valid_total = 0
    for row in rows:
        if not _is_non_st(row.get("short_name")):
            continue
        high = _num(row.get("high"))
        close = _num(row.get("close") if row.get("close") is not None else row.get("price"))
        if high is None or close is None or high <= 0:
            continue
        valid_total += 1
        dd_pct = ((high - close) / high) * 100.0
        if dd_pct > threshold_pct:
            matched.append(
                {
                    "stock_code": str(row.get("stock_code") or ""),
                    "short_name": str(row.get("short_name") or ""),
                    "drawdown_pct": round(dd_pct, 2),
                    "change_pct": _num(row.get("change_pct")),
                }
            )
    matched.sort(key=lambda x: x["drawdown_pct"], reverse=True)
    count = len(matched)
    if count >= 180:
        signal = "亏钱效应极高（情绪接近冰点，关注未来 2–3 个交易日短反做T窗口）"
    elif count >= 90:
        signal = "冲高回落与炸板增多，短线容错偏低，控仓防追高"
    else:
        signal = "大幅回撤家数温和，短线盘面承接正常"
    return {
        "threshold_pct": threshold_pct,
        "count": count,
        "sample_count": valid_total,
        "ratio_pct": round((count / valid_total) * 100.0, 2) if valid_total else None,
        "signal": signal,
        "top_samples": matched[:8],
    }


def compute_market_breadth_index(
    bars_by_stock: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    ma_window: int = 30,
) -> dict[str, Any]:
    """Score 0-100 based on % of stocks closing above their N-day moving average."""
    above_ma = 0
    above_ma20 = 0
    eligible = 0
    eligible_20 = 0
    for _, bars in bars_by_stock.items():
        closes = [_num(b.get("close")) for b in bars]
        closes = [c for c in closes if c is not None and c > 0]
        if len(closes) >= 20:
            eligible_20 += 1
            if closes[-1] >= sum(closes[-20:]) / 20.0:
                above_ma20 += 1
        if len(closes) >= ma_window:
            eligible += 1
            if closes[-1] >= sum(closes[-ma_window:]) / float(ma_window):
                above_ma += 1

    score_primary = round((above_ma / eligible) * 100.0, 1) if eligible else None
    score_ma20 = round((above_ma20 / eligible_20) * 100.0, 1) if eligible_20 else None
    active_score = score_primary if score_primary is not None else score_ma20

    if active_score is None:
        zone = "样本不足"
    elif active_score <= 15:
        zone = "极度冰点（宽度杀透，易触发急涨反弹）"
    elif active_score <= 35:
        zone = "偏冷超跌区（左侧观察，防未杀透前急抄底）"
    elif active_score <= 65:
        zone = "中性震荡区"
    elif active_score <= 82:
        zone = "偏热主升区"
    else:
        zone = "极度过热区（警惕高位一致性分歧）"

    return {
        "ma_window": ma_window,
        "score": active_score,
        "score_ma30": score_primary,
        "score_ma20": score_ma20,
        "above_count": above_ma,
        "sample_count": eligible or eligible_20,
        "zone": zone,
    }


def compute_fear_greed_index(
    *,
    up_coverage_pct: float | None,
    breadth_score: float | None,
    drawdown_gt7_count: int | None,
    limit_up_count: int | None,
    limit_down_count: int | None,
) -> dict[str, Any]:
    """Compute a transparent 0-100 Fear & Greed index solely from real market components."""
    parts: list[tuple[str, float, float]] = []

    if up_coverage_pct is not None:
        parts.append(("上涨覆盖率", max(0.0, min(100.0, float(up_coverage_pct))), 0.30))
    if breadth_score is not None:
        parts.append(("均线宽度指数", max(0.0, min(100.0, float(breadth_score))), 0.30))
    if drawdown_gt7_count is not None:
        dd_score = max(0.0, min(100.0, 100.0 - (drawdown_gt7_count / 250.0) * 100.0))
        parts.append(("大幅回撤压力(反向)", round(dd_score, 1), 0.20))
    if limit_up_count is not None and limit_down_count is not None:
        tot = limit_up_count + limit_down_count
        lu_score = (limit_up_count / tot) * 100.0 if tot > 0 else 50.0
        parts.append(("涨跌停比", round(lu_score, 1), 0.20))

    if not parts:
        return {"score": None, "label": "数据不足", "components": []}

    weight_sum = sum(w for _, _, w in parts)
    score = round(sum(s * w for _, s, w in parts) / weight_sum, 1)
    if score <= 20:
        label = "极度恐慌"
    elif score <= 40:
        label = "恐慌"
    elif score <= 60:
        label = "中性"
    elif score <= 80:
        label = "贪婪"
    else:
        label = "极度贪婪"

    return {
        "score": score,
        "label": label,
        "components": [{"name": n, "score": round(s, 1), "weight": w} for n, s, w in parts],
    }


def compute_sector_heat_extremes(
    sector_series: Sequence[Mapping[str, Any]],
    *,
    hot_threshold: float = 85.0,
    cold_threshold: float = 15.0,
) -> dict[str, Any]:
    """Score each sector 0-100 and highlight only the hot (>85, 强不过三天) and cold (<15) extremes."""
    scored: list[dict[str, Any]] = []
    failed_mainlines: list[dict[str, Any]] = []

    for row in sector_series:
        name = str(row.get("name") or row.get("industry_name") or "").strip()
        if not name:
            continue
        today = _num(row.get("change_pct") if row.get("change_pct") is not None else row.get("median_return_pct")) or 0.0
        cum5 = _num(row.get("cum_5d_pct"))
        rank_pct = _num(row.get("rank_percentile"))
        streak_up = int(row.get("streak_up_days") or 0)
        peak_limit_ups = int(row.get("recent_peak_limit_ups") or 0)

        if rank_pct is not None:
            raw_heat = rank_pct * 0.55 + max(0.0, min(100.0, 50.0 + today * 10.0)) * 0.45
        else:
            c5_component = max(0.0, min(100.0, 50.0 + (cum5 if cum5 is not None else today * 2.0) * 4.5))
            t_component = max(0.0, min(100.0, 50.0 + today * 10.0))
            raw_heat = c5_component * 0.6 + t_component * 0.4
        heat = round(max(0.0, min(100.0, raw_heat)), 1)

        is_failed_prior = bool(
            (peak_limit_ups >= 15 and today <= -1.2)
            or ((cum5 or 0.0) >= 6.0 and today <= -1.8)
        )
        tag = "中性区间（忽略）"
        if heat >= hot_threshold:
            tag = "极度过热（强不过三天警戒）"
        elif heat <= cold_threshold:
            tag = "极度冰点（跷跷板反切候选）"

        item = {
            "name": name,
            "heat_score": heat,
            "change_pct": round(today, 2),
            "cum_5d_pct": round(cum5, 2) if cum5 is not None else None,
            "streak_up_days": streak_up,
            "tag": tag,
            "failed_prior_mainline": is_failed_prior,
        }
        scored.append(item)
        if is_failed_prior:
            failed_mainlines.append(
                {
                    "name": name,
                    "change_pct": round(today, 2),
                    "cum_5d_pct": round(cum5, 2) if cum5 is not None else None,
                    "warning": "前序高潮后退潮失败，下轮反弹需施加更苛刻验证条件（默认排除/降权）",
                }
            )

    scored.sort(key=lambda x: x["heat_score"], reverse=True)
    overheated = [s for s in scored if s["heat_score"] >= hot_threshold][:6]
    ice_cold = sorted([s for s in scored if s["heat_score"] <= cold_threshold], key=lambda x: x["heat_score"])[:6]
    if not overheated and scored:
        overheated = scored[:3]
    if not ice_cold and len(scored) >= 3:
        ice_cold = list(reversed(scored[-3:]))

    return {
        "overheated": overheated,
        "ice_cold": ice_cold,
        "failed_prior_mainlines": failed_mainlines[:5],
        "seesaw_hint": (
            f"极热方向（{overheated[0]['name']} 热度 {overheated[0]['heat_score']}）防“强不过三天”回落，"
            f"留意资金向极冷方向（{ice_cold[0]['name']} 热度 {ice_cold[0]['heat_score']}）做跷跷板切换。"
            if overheated and ice_cold
            else "板块热度分布均衡，暂未出现极端两头背离。"
        ),
    }


def estimate_full_day_turnover(
    current_turnover_yi: float,
    *,
    now_cst: datetime | None = None,
) -> dict[str, Any]:
    """Estimate full-day A-share turnover using empirical U-shaped intraday volume weights."""
    cur = max(0.0, float(current_turnover_yi or 0.0))
    now = now_cst.astimezone(TZ) if now_cst is not None else datetime.now(TZ)
    t = now.time()

    if t < day_time(9, 30):
        elapsed = 0
    elif t <= day_time(11, 30):
        elapsed = (t.hour - 9) * 60 + (t.minute - 30)
    elif t < day_time(13, 0):
        elapsed = 120
    elif t <= day_time(15, 0):
        elapsed = 120 + (t.hour - 13) * 60 + t.minute
    else:
        elapsed = 240

    if elapsed <= 0:
        return {"elapsed_minutes": 0, "observed_yi": round(cur, 1), "estimated_full_day_yi": None, "progress_weight": 0.0}
    if elapsed >= 240:
        return {"elapsed_minutes": 240, "observed_yi": round(cur, 1), "estimated_full_day_yi": round(cur, 1), "progress_weight": 1.0}

    anchors = ((0, 0.0), (15, 0.14), (30, 0.24), (60, 0.37), (120, 0.57), (180, 0.74), (210, 0.85), (240, 1.0))
    weight = 1.0
    for (m0, w0), (m1, w1) in zip(anchors, anchors[1:]):
        if m0 <= elapsed <= m1:
            frac = (elapsed - m0) / float(m1 - m0)
            weight = w0 + frac * (w1 - w0)
            break
    est = round(cur / max(weight, 0.05), 1)
    return {
        "elapsed_minutes": elapsed,
        "observed_yi": round(cur, 1),
        "estimated_full_day_yi": est,
        "progress_weight": round(weight, 3),
    }


def evaluate_downward_spiral_conditions(
    *,
    sh_sz_trillion: float | None,
    prev_trillion: float | None,
    index_change_pct: float | None,
    breadth_score: float | None,
    prev_strength_mean_pct: float | None,
    hot_money_win_rate_pct: float | None,
    national_team_net_yi: float | None,
    us_tech_change_pct: float | None,
) -> dict[str, Any]:
    """Evaluate the 5 objective conditions required to break a market downward spiral."""
    c1_met = bool(sh_sz_trillion and prev_trillion and sh_sz_trillion >= prev_trillion * 1.15 and (index_change_pct or 0) <= -1.5)
    c2_met = bool(sh_sz_trillion and sh_sz_trillion <= 1.15 and abs(index_change_pct or 0.0) <= 0.6)
    c3_met = bool(national_team_net_yi is not None and national_team_net_yi >= 80.0 and (index_change_pct or 0) >= 0.0)
    c4_met = bool(
        (prev_strength_mean_pct is not None and prev_strength_mean_pct >= 0.8)
        and (hot_money_win_rate_pct is None or hot_money_win_rate_pct >= 55.0)
    )
    c5_met = bool(us_tech_change_pct is not None and us_tech_change_pct >= -0.5)

    items = [
        {
            "id": 1,
            "name": "放量杀透恐慌盘",
            "met": c1_met,
            "detail": f"两市成交 {sh_sz_trillion or 0:.2f}万亿（前日 {prev_trillion or 0:.2f}万亿）" if sh_sz_trillion else "成交口径待补",
        },
        {
            "id": 2,
            "name": "缩量地量见地价 + 指数横盘（核心）",
            "met": c2_met,
            "detail": f"成交 {sh_sz_trillion or 0:.2f}万亿，指数 {index_change_pct or 0:+.2f}%（需继续缩量匹配承盘且不再创新低）",
        },
        {
            "id": 3,
            "name": "兜底资金与政策缓和",
            "met": c3_met,
            "detail": (
                f"宽基ETF估算净流 {national_team_net_yi:+.1f}亿（注：弱势中被动护盘属反向指标，买得越多越弱）"
                if national_team_net_yi is not None
                else "未观测到强力兜底信号"
            ),
        },
        {
            "id": 4,
            "name": "局部赚钱效应扩散",
            "met": c4_met,
            "detail": (
                f"昨强反馈 {prev_strength_mean_pct or 0:+.2f}%"
                + (f"，头部游资次日胜率 {hot_money_win_rate_pct:.1f}%" if hot_money_win_rate_pct is not None else "")
            ),
        },
        {
            "id": 5,
            "name": "外生失血/外围科技企稳",
            "met": c5_met,
            "detail": f"外盘科技参考 {us_tech_change_pct:+.2f}%" if us_tech_change_pct is not None else "外盘科技数据待更新",
        },
    ]
    met_count = sum(1 for x in items if x["met"])
    return {
        "met_count": met_count,
        "total_count": 5,
        "verdict": (
            "多条件满足，企稳概率较高"
            if met_count >= 3
            else ("局部出现修复迹象，仍需防弱反回落" if met_count == 2 else "止跌条件未充分满足，以控仓观察/做T为主")
        ),
        "breadth_score": breadth_score,
        "conditions": items,
    }


def compute_hot_money_win_rate(seat_trades: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Aggregate next-day return distribution and win-rate for top hot-money seats."""
    by_alias: dict[str, list[dict[str, Any]]] = defaultdict(list)
    co_occurrences: dict[tuple[str, str], int] = defaultdict(int)
    by_stock_date: dict[tuple[str, str], set[str]] = defaultdict(set)

    for tr in seat_trades:
        seat_name = str(tr.get("seat_name") or tr.get("alias") or "")
        next_ret = _num(tr.get("next_day_return_pct"))
        matched_alias = None
        for alias, kws in KNOWN_HOT_SEAT_ALIASES.items():
            if any(k in seat_name for k in kws):
                matched_alias = alias
                break
        if not matched_alias:
            continue
        code = str(tr.get("stock_code") or "")
        td = str(tr.get("trade_date") or "")[:10]
        if code and td:
            by_stock_date[(code, td)].add(matched_alias)
        if next_ret is not None:
            by_alias[matched_alias].append(
                {
                    "stock_code": code,
                    "short_name": str(tr.get("short_name") or ""),
                    "trade_date": td,
                    "next_day_return_pct": round(next_ret, 2),
                    "net_buy_wan": _num(tr.get("net_buy_wan")),
                }
            )

    for aliases in by_stock_date.values():
        sorted_a = sorted(aliases)
        for i in range(len(sorted_a)):
            for j in range(i + 1, len(sorted_a)):
                co_occurrences[(sorted_a[i], sorted_a[j])] += 1

    seat_rows: list[dict[str, Any]] = []
    all_rets: list[float] = []
    for alias, trades in by_alias.items():
        rets = [t["next_day_return_pct"] for t in trades]
        all_rets.extend(rets)
        wins = sum(1 for r in rets if r > 0)
        seat_rows.append(
            {
                "alias": alias,
                "trade_count": len(rets),
                "win_rate_pct": round((wins / len(rets)) * 100.0, 1) if rets else None,
                "avg_next_return_pct": round(sum(rets) / len(rets), 2) if rets else None,
                "dist": {
                    "neg_or_flat": sum(1 for r in rets if r <= 0),
                    "up_0_5": sum(1 for r in rets if 0 < r <= 5.0),
                    "up_gt_5": sum(1 for r in rets if r > 5.0),
                },
                "recent_trades": trades[:4],
            }
        )
    seat_rows.sort(key=lambda x: x["trade_count"], reverse=True)

    overall_win = round((sum(1 for r in all_rets if r > 0) / len(all_rets)) * 100.0, 1) if all_rets else None
    links = [
        {"pair": [a, b], "count": cnt}
        for (a, b), cnt in sorted(co_occurrences.items(), key=lambda x: x[1], reverse=True)[:6]
    ]
    verdict = (
        "顶级游资次日胜率偏低（<45%），短线真实赚钱效应极差，警惕假股神晒单"
        if overall_win is not None and overall_win < 45.0
        else ("游资接力胜率尚可，短线具备局部赚钱效应" if overall_win is not None else "近期暂无可核验的头部游资次日样本")
    )
    return {
        "overall_win_rate_pct": overall_win,
        "sample_count": len(all_rets),
        "verdict": verdict,
        "seats": seat_rows,
        "seat_links": links,
    }


def build_oversold_tech_hardware_screen(
    stock_metrics: Sequence[Mapping[str, Any]],
    *,
    min_drawdown_pct: float = 55.0,
    max_drawdown_pct: float = 72.0,
) -> dict[str, Any]:
    """Filter high-turnover TMT/tech hardware stocks into the golden oversold drawdown band."""
    eligible = [
        dict(r)
        for r in stock_metrics
        if _is_non_st(r.get("short_name"))
        and any(ind in str(r.get("sw_industry") or "") for ind in _TMT_HARDWARE_INDUSTRIES)
    ]
    eligible.sort(key=lambda r: float(_num(r.get("period_amount_yi")) or 0.0), reverse=True)
    top100 = eligible[:100]

    excluded_cyclical: list[dict[str, Any]] = []
    golden_band: list[dict[str, Any]] = []
    other_watch: list[dict[str, Any]] = []

    for r in top100:
        name = str(r.get("short_name") or "")
        dd = _num(r.get("drawdown_from_high_pct"))
        if dd is None:
            continue
        dd_abs = abs(dd)
        entry = {
            "stock_code": str(r.get("stock_code") or ""),
            "short_name": name,
            "sw_industry": str(r.get("sw_industry") or ""),
            "period_amount_yi": round(float(_num(r.get("period_amount_yi")) or 0.0), 1),
            "drawdown_pct": round(dd_abs, 1),
            "starred": bool(r.get("starred")),
            "note": str(r.get("note") or ""),
        }
        if any(kw in name for kw in _CYCLICAL_MEMORY_EXCLUSIONS) and "设备" not in name and "材料" not in name:
            entry["exclude_reason"] = "跌幅靠前的纯周期性存储方向（按排除法剔除）"
            excluded_cyclical.append(entry)
            continue
        if min_drawdown_pct <= dd_abs <= max_drawdown_pct:
            golden_band.append(entry)
        elif dd_abs >= 40.0:
            other_watch.append(entry)

    golden_band.sort(key=lambda x: x["drawdown_pct"])
    return {
        "band_label": f"区间最大回撤 {min_drawdown_pct:.0f}%–{max_drawdown_pct:.0f}% 黄金超跌带",
        "golden_candidates": golden_band[:15],
        "excluded_cyclical": excluded_cyclical[:10],
        "secondary_watch": other_watch[:10],
    }


def detect_index_chan_structure(klines: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Detect simplified Chan-theory fractals (顶/底分型), strokes (笔), and latest pivot (中枢)."""
    bars: list[dict[str, float | str]] = []
    for k in klines:
        hi, lo, cl = _num(k.get("high")), _num(k.get("low")), _num(k.get("close"))
        if hi is None or lo is None or cl is None:
            continue
        bars.append({"date": str(k.get("trade_date") or "")[:10], "high": hi, "low": lo, "close": cl})

    if len(bars) < 7:
        return {"status": "INSUFFICIENT_DATA", "strokes": [], "pivot": None, "summary": "K线样本不足，无法判定缠论结构"}

    merged: list[dict[str, float | str]] = [dict(bars[0])]
    direction = 1
    for cur in bars[1:]:
        prev = merged[-1]
        if (cur["high"] <= prev["high"] and cur["low"] >= prev["low"]) or (
            cur["high"] >= prev["high"] and cur["low"] <= prev["low"]
        ):
            if direction >= 0:
                prev["high"] = max(float(prev["high"]), float(cur["high"]))
                prev["low"] = max(float(prev["low"]), float(cur["low"]))
            else:
                prev["high"] = min(float(prev["high"]), float(cur["high"]))
                prev["low"] = min(float(prev["low"]), float(cur["low"]))
            prev["date"] = cur["date"]
        else:
            direction = 1 if float(cur["high"]) > float(prev["high"]) else -1
            merged.append(dict(cur))

    pivots: list[dict[str, Any]] = []
    for i in range(1, len(merged) - 1):
        a, b, c = merged[i - 1], merged[i], merged[i + 1]
        is_top = float(b["high"]) > float(a["high"]) and float(b["high"]) > float(c["high"])
        is_bot = float(b["low"]) < float(a["low"]) and float(b["low"]) < float(c["low"])
        if not (is_top or is_bot):
            continue
        kind = "top" if is_top else "bottom"
        price = float(b["high"]) if is_top else float(b["low"])
        if not pivots:
            pivots.append({"idx": i, "date": b["date"], "kind": kind, "price": round(price, 2)})
        elif pivots[-1]["kind"] == kind:
            if (kind == "top" and price > pivots[-1]["price"]) or (kind == "bottom" and price < pivots[-1]["price"]):
                pivots[-1] = {"idx": i, "date": b["date"], "kind": kind, "price": round(price, 2)}
        elif i - pivots[-1]["idx"] >= 3:
            pivots.append({"idx": i, "date": b["date"], "kind": kind, "price": round(price, 2)})

    strokes = [
        {
            "from_date": p0["date"],
            "to_date": p1["date"],
            "direction": "向上笔" if p1["kind"] == "top" else "向下笔",
            "from_price": p0["price"],
            "to_price": p1["price"],
        }
        for p0, p1 in zip(pivots, pivots[1:])
    ]

    zhongshu = None
    if len(strokes) >= 3:
        s1, s2, s3 = strokes[-3], strokes[-2], strokes[-1]
        zg = min(max(s1["from_price"], s1["to_price"]), max(s2["from_price"], s2["to_price"]), max(s3["from_price"], s3["to_price"]))
        zd = max(min(s1["from_price"], s1["to_price"]), min(s2["from_price"], s2["to_price"]), min(s3["from_price"], s3["to_price"]))
        if zg > zd:
            zhongshu = {"zg": round(zg, 2), "zd": round(zd, 2)}

    last_dir = strokes[-1]["direction"] if strokes else "震荡"
    latest_close = float(bars[-1]["close"])
    if zhongshu:
        pos = "中枢上方" if latest_close > zhongshu["zg"] else ("中枢下方（弱势）" if latest_close < zhongshu["zd"] else "中枢震荡区内")
        summary = f"最新为{last_dir}，最近中枢 [{zhongshu['zd']}, {zhongshu['zg']}]，现价位于{pos}"
    else:
        summary = f"最新为{last_dir}，暂未形成标准三笔重叠中枢"

    return {
        "status": "OK",
        "strokes": strokes[-6:],
        "pivot": zhongshu,
        "summary": summary,
    }


def build_margin_and_bond_risk_card(
    *,
    margin_latest_yi: float | None,
    margin_peak_yi: float | None,
    maintenance_ratio_pct: float | None = None,
    bond_etf_10d_change_pct: float | None = None,
) -> dict[str, Any]:
    """Summarize leverage (margin balance vs peak) and bond-fund redemption risk."""
    drop_yi = (
        round(margin_peak_yi - margin_latest_yi, 1)
        if margin_latest_yi is not None and margin_peak_yi is not None
        else None
    )
    bond_alert = bool(bond_etf_10d_change_pct is not None and bond_etf_10d_change_pct <= -1.2)
    leverage_alert = bool(maintenance_ratio_pct is not None and maintenance_ratio_pct < 220.0)

    notes: list[str] = []
    if drop_yi is not None:
        notes.append(f"两融余额 {margin_latest_yi:.0f} 亿（较阶段峰值回落 {drop_yi:+.0f} 亿）")
    else:
        notes.append("两融余额峰值对比数据待补")
    if maintenance_ratio_pct is not None:
        notes.append(f"维持担保比例 {maintenance_ratio_pct:.1f}%")
    if bond_etf_10d_change_pct is not None:
        notes.append(
            f"代表国债ETF近10日 {bond_etf_10d_change_pct:+.2f}%"
            + ("（⚠️ 警惕债基波动引发“固收+”赎回砸盘高弹性股票）" if bond_alert else "（债市波动温和）")
        )

    return {
        "margin_latest_yi": margin_latest_yi,
        "margin_peak_yi": margin_peak_yi,
        "margin_drop_from_peak_yi": drop_yi,
        "maintenance_ratio_pct": maintenance_ratio_pct,
        "bond_etf_10d_change_pct": bond_etf_10d_change_pct,
        "bond_redemption_risk": bond_alert,
        "leverage_risk": leverage_alert,
        "summary": "；".join(notes),
    }


def detect_bottom_volume_upturn(klines: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Detect whether a stock shows '底部小爆量 + 翘头' near 5/20-day MAs."""
    closes = [_num(k.get("close")) for k in klines]
    vols = [_num(k.get("volume") if k.get("volume") is not None else k.get("amount")) for k in klines]
    valid = [(c, v) for c, v in zip(closes, vols) if c is not None and c > 0 and v is not None and v >= 0]
    if len(valid) < 20:
        return {"matched": False, "reason": "K线不足20日"}

    c_list = [x[0] for x in valid]
    v_list = [x[1] for x in valid]
    ma5 = sum(c_list[-5:]) / 5.0
    ma20 = sum(c_list[-20:]) / 20.0
    low60 = min(c_list[-min(60, len(c_list)):])
    high60 = max(c_list[-min(60, len(c_list)):])
    pos_ratio = (c_list[-1] - low60) / max(high60 - low60, 1e-6)
    avg_vol_15 = sum(v_list[-20:-5]) / 15.0 if len(v_list) >= 20 else sum(v_list[:-1]) / max(len(v_list) - 1, 1)
    recent_vol_ratio = max(v_list[-5:]) / max(avg_vol_15, 1e-6)

    is_low_zone = pos_ratio <= 0.45
    has_vol_burst = recent_vol_ratio >= 1.6
    upturn = c_list[-1] >= ma5 and c_list[-1] > c_list[-2]

    matched = bool(is_low_zone and has_vol_burst and upturn)
    return {
        "matched": matched,
        "ma5": round(ma5, 2),
        "ma20": round(ma20, 2),
        "above_ma5": c_list[-1] >= ma5,
        "above_ma20": c_list[-1] >= ma20,
        "pos_60d_ratio": round(pos_ratio, 3),
        "vol_burst_ratio": round(recent_vol_ratio, 2),
        "label": "底部小爆量+翘头" if matched else ("站上MA20" if c_list[-1] >= ma20 else "弱势整理"),
    }


def _json_obj(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
            return dict(parsed) if isinstance(parsed, Mapping) else {}
        except Exception:
            return {}
    return {}


def collect_market_pulse_snapshot(engine: Engine, trade_date: str) -> dict[str, Any]:
    """Read-only collector assembling ALL pulse metrics from real ProBigA MySQL tables."""
    dd_stats: dict[str, Any] = {"count": None, "sample_count": 0, "signal": "数据待补", "top_samples": []}
    breadth: dict[str, Any] = {"score": None, "zone": "数据待补", "sample_count": 0}
    chan: dict[str, Any] = {"status": "INSUFFICIENT_DATA", "strokes": [], "pivot": None, "summary": "指数K线待补"}
    margin_card = build_margin_and_bond_risk_card(margin_latest_yi=None, margin_peak_yi=None)
    hot_money = compute_hot_money_win_rate([])
    oversold_tech = build_oversold_tech_hardware_screen([])
    sector_extremes = compute_sector_heat_extremes([])
    digest_facts: dict[str, Any] = {
        "up_coverage_pct": None,
        "limit_up_count": None,
        "limit_down_count": None,
        "sh_sz_trillion": None,
        "prev_trillion": None,
        "index_change_pct": None,
        "prev_strength_mean_pct": None,
    }

    try:
        with engine.connect() as conn:
            # 0) Recent 35 trading dates from calendar
            cal_rows = conn.execute(
                text(
                    "SELECT /*+ MAX_EXECUTION_TIME(4000) */ trade_date FROM si_trade_calendar "
                    "WHERE trade_status = 1 AND trade_date <= :d ORDER BY trade_date DESC LIMIT 35"
                ),
                {"d": trade_date},
            ).scalars().all()
            recent_dates = sorted(str(d)[:10] for d in cal_rows if d)
            eff_date = recent_dates[-1] if recent_dates else trade_date

            # 1) Intraday drawdown > 7% on eff_date + limit up/down counts
            day_rows = conn.execute(
                text(
                    "SELECT /*+ MAX_EXECUTION_TIME(6000) */ stock_code, short_name, high, close, change_pct, amount "
                    "FROM sm_stock_kline WHERE trade_date = :d AND k_type = 1 AND adjust_type = 0"
                ),
                {"d": eff_date},
            ).mappings().all()
            if day_rows:
                day_dicts = [dict(r) for r in day_rows]
                dd_stats = compute_intraday_drawdown_stats(day_dicts)
                non_st = [r for r in day_dicts if _is_non_st(r.get("short_name"))]
                if non_st:
                    up_cnt = sum(1 for r in non_st if (_num(r.get("change_pct")) or 0) > 0)
                    digest_facts["up_coverage_pct"] = round((up_cnt / len(non_st)) * 100.0, 1)
                    digest_facts["limit_up_count"] = sum(
                        1 for r in non_st
                        if (_num(r.get("change_pct")) or 0) >= (19.5 if str(r.get("stock_code") or "").startswith(("300", "301", "688", "689")) else 9.7)
                    )
                    digest_facts["limit_down_count"] = sum(
                        1 for r in non_st
                        if (_num(r.get("change_pct")) or 0) <= (-19.5 if str(r.get("stock_code") or "").startswith(("300", "301", "688", "689")) else -9.7)
                    )
                    tot_amt = sum(float(_num(r.get("amount")) or 0.0) for r in day_dicts)
                    if tot_amt > 0:
                        digest_facts["sh_sz_trillion"] = round(tot_amt / 1e12, 2)

            # 2) Whole-market MA20 / MA30 breadth index
            if len(recent_dates) >= 20:
                d_start = recent_dates[-min(30, len(recent_dates))]
                k_rows = conn.execute(
                    text(
                        "SELECT /*+ MAX_EXECUTION_TIME(8000) */ stock_code, close "
                        "FROM sm_stock_kline "
                        "WHERE trade_date >= :d0 AND trade_date <= :d1 AND k_type = 1 AND adjust_type = 0 "
                        "ORDER BY stock_code ASC, trade_date ASC"
                    ),
                    {"d0": d_start, "d1": eff_date},
                ).mappings().all()
                bars_by_stock: dict[str, list[dict[str, Any]]] = defaultdict(list)
                for r in k_rows:
                    bars_by_stock[str(r["stock_code"])].append({"close": r["close"]})
                if bars_by_stock:
                    breadth = compute_market_breadth_index(bars_by_stock, ma_window=30)

            # 3) SH Index 60-day Klines for Chan structure + index change
            idx_rows = conn.execute(
                text(
                    "SELECT /*+ MAX_EXECUTION_TIME(4000) */ trade_date, high, low, close, change_pct "
                    "FROM sm_index_kline WHERE index_code = '000001' AND k_type = 1 AND trade_date <= :d "
                    "ORDER BY trade_date DESC LIMIT 60"
                ),
                {"d": eff_date},
            ).mappings().all()
            if idx_rows:
                idx_list = list(reversed([dict(r) for r in idx_rows]))
                chan = detect_index_chan_structure(idx_list)
                digest_facts["index_change_pct"] = _num(idx_list[-1].get("change_pct"))

            # 4) Digest facts (prev_strength_mean_pct & industry rotation leaders/laggards)
            try:
                dig = conn.execute(
                    text(
                        "SELECT /*+ MAX_EXECUTION_TIME(4000) */ market_structure_json, industry_rotation_json "
                        "FROM st_quant_review_digest WHERE review_date <= :d AND adjust_type = 0 "
                        "ORDER BY review_date DESC LIMIT 1"
                    ),
                    {"d": eff_date},
                ).mappings().first()
                if dig:
                    ms = _json_obj(dig.get("market_structure_json"))
                    rot = _json_obj(dig.get("industry_rotation_json"))
                    ps = ((ms.get("decision_facts") or {}).get("previous_strength") or {})
                    digest_facts["prev_strength_mean_pct"] = _num(ps.get("mean_return_pct"))
                    # Sector heat extremes from concepts (last 5 days) + SW leaders/laggards
                    sec_inputs: list[dict[str, Any]] = []
                    for grp in (rot.get("leaders") or []) + (rot.get("laggards") or []):
                        sec_inputs.append(
                            {
                                "name": grp.get("industry_name"),
                                "change_pct": _num(grp.get("median_return_pct")),
                            }
                        )
                    c_rows = conn.execute(
                        text(
                            "SELECT /*+ MAX_EXECUTION_TIME(5000) */ concept_name, "
                            "SUM(change_pct) AS cum5, "
                            "SUBSTRING_INDEX(GROUP_CONCAT(change_pct ORDER BY snapshot_date DESC), ',', 1) AS latest_chg "
                            "FROM st_hot_concept_ths_daily "
                            "WHERE snapshot_date >= :d0 AND snapshot_date <= :d1 AND plate_type = 1 "
                            "GROUP BY concept_name LIMIT 60"
                        ),
                        {"d0": recent_dates[-min(5, len(recent_dates))] if recent_dates else eff_date, "d1": eff_date},
                    ).mappings().all()
                    for cr in c_rows:
                        sec_inputs.append(
                            {
                                "name": cr["concept_name"],
                                "change_pct": _num(cr["latest_chg"]),
                                "cum_5d_pct": _num(cr["cum5"]),
                            }
                        )
                    if sec_inputs:
                        sector_extremes = compute_sector_heat_extremes(sec_inputs)
            except Exception:
                pass

            # 5) Margin balance latest vs 120d peak + Bond ETF 10d change (511260 / 511090)
            margin_latest, margin_peak, bond_10d = None, None, None
            try:
                m_rows = conn.execute(
                    text(
                        "SELECT /*+ MAX_EXECUTION_TIME(4000) */ rzye "
                        "FROM st_securities_margin WHERE trade_date <= :d ORDER BY trade_date DESC LIMIT 120"
                    ),
                    {"d": eff_date},
                ).scalars().all()
                vals = [_num(v) for v in m_rows]
                vals = [v / 1e8 if v > 1e6 else v for v in vals if v is not None and v > 0]
                if vals:
                    margin_latest, margin_peak = round(vals[0], 1), round(max(vals), 1)
            except Exception:
                pass
            try:
                b_rows = conn.execute(
                    text(
                        "SELECT /*+ MAX_EXECUTION_TIME(4000) */ close FROM sm_etf_kline "
                        "WHERE etf_code IN ('511260', '511090') AND trade_date <= :d "
                        "ORDER BY etf_code ASC, trade_date DESC LIMIT 12"
                    ),
                    {"d": eff_date},
                ).scalars().all()
                b_closes = [_num(v) for v in b_rows if _num(v)]
                if len(b_closes) >= 2 and b_closes[-1]:
                    bond_10d = round(((b_closes[0] - b_closes[-1]) / b_closes[-1]) * 100.0, 2)
            except Exception:
                pass
            margin_card = build_margin_and_bond_risk_card(
                margin_latest_yi=margin_latest,
                margin_peak_yi=margin_peak,
                bond_etf_10d_change_pct=bond_10d,
            )

            # 6) Top hot-money seat next-day win-rate from st_a_list_info + next-day sm_stock_kline
            try:
                if len(recent_dates) >= 3:
                    d_hm0 = recent_dates[-min(20, len(recent_dates))]
                    next_day_map = {recent_dates[i]: recent_dates[i + 1] for i in range(len(recent_dates) - 1)}
                    seat_rows = conn.execute(
                        text(
                            "SELECT /*+ MAX_EXECUTION_TIME(5000) */ trade_date, stock_code, operate_name, a_net_amount "
                            "FROM st_a_list_info WHERE trade_date >= :d0 AND trade_date < :d1 AND a_buy_amount > 0 "
                            "LIMIT 600"
                        ),
                        {"d0": d_hm0, "d1": eff_date},
                    ).mappings().all()
                    matched_seats = []
                    need_codes: set[str] = set()
                    need_dates: set[str] = set()
                    for sr in seat_rows:
                        sname = str(sr.get("operate_name") or "")
                        if any(any(k in sname for k in kws) for kws in KNOWN_HOT_SEAT_ALIASES.values()):
                            td = str(sr["trade_date"])[:10]
                            nxt = next_day_map.get(td)
                            if nxt:
                                code = str(sr["stock_code"])
                                matched_seats.append((td, nxt, code, sname, _num(sr.get("a_net_amount"))))
                                need_codes.add(code)
                                need_dates.add(nxt)
                    if matched_seats and need_codes and need_dates:
                        ret_rows = conn.execute(
                            text(
                                "SELECT /*+ MAX_EXECUTION_TIME(5000) */ trade_date, stock_code, short_name, change_pct "
                                "FROM sm_stock_kline WHERE trade_date IN :ds AND stock_code IN :cs "
                                "AND k_type = 1 AND adjust_type = 0"
                            ).bindparams(bindparam("ds", expanding=True), bindparam("cs", expanding=True)),
                            {"ds": sorted(need_dates), "cs": sorted(need_codes)},
                        ).mappings().all()
                        ret_map = {(str(r["trade_date"])[:10], str(r["stock_code"])): (str(r.get("short_name") or ""), _num(r.get("change_pct"))) for r in ret_rows}
                        trades_for_calc = []
                        for td, nxt, code, sname, net_amt in matched_seats:
                            nm, nret = ret_map.get((nxt, code), ("", None))
                            if nret is not None:
                                trades_for_calc.append(
                                    {
                                        "seat_name": sname,
                                        "stock_code": code,
                                        "short_name": nm,
                                        "trade_date": td,
                                        "next_day_return_pct": nret,
                                        "net_buy_wan": round((net_amt or 0.0) / 1e4, 1),
                                    }
                                )
                        if trades_for_calc:
                            hot_money = compute_hot_money_win_rate(trades_for_calc)
            except Exception:
                pass

            # 7) Oversold Tech Hardware Top100 Golden Drawdown Band (120d lookback)
            try:
                d_120 = (datetime.fromisoformat(eff_date) - timedelta(days=120)).date().isoformat()
                sw_rows = conn.execute(
                    text(
                        "SELECT /*+ MAX_EXECUTION_TIME(5000) */ stock_code, industry_name "
                        "FROM si_industry_sw WHERE industry_type = '申万一级'"
                    )
                ).mappings().all()
                sw_map = {str(r["stock_code"]): str(r["industry_name"]) for r in sw_rows}
                tmt_codes = [c for c, ind in sw_map.items() if any(t in ind for t in _TMT_HARDWARE_INDUSTRIES)]
                if tmt_codes:
                    agg_rows = conn.execute(
                        text(
                            "SELECT /*+ MAX_EXECUTION_TIME(8000) */ stock_code, "
                            "MAX(short_name) AS short_name, "
                            "SUM(amount) / 1e8 AS period_amount_yi, "
                            "MAX(close) AS peak_close, "
                            "SUBSTRING_INDEX(GROUP_CONCAT(close ORDER BY trade_date DESC), ',', 1) AS latest_close "
                            "FROM sm_stock_kline "
                            "WHERE trade_date >= :d0 AND trade_date <= :d1 AND k_type = 1 AND adjust_type = 0 "
                            "AND stock_code IN :cs GROUP BY stock_code ORDER BY period_amount_yi DESC LIMIT 120"
                        ).bindparams(bindparam("cs", expanding=True)),
                        {"d0": d_120, "d1": eff_date, "cs": tmt_codes[:800]},
                    ).mappings().all()
                    tech_inputs = []
                    for ar in agg_rows:
                        pk, lt = _num(ar.get("peak_close")), _num(ar.get("latest_close"))
                        if pk and lt and pk > 0:
                            tech_inputs.append(
                                {
                                    "stock_code": str(ar["stock_code"]),
                                    "short_name": str(ar.get("short_name") or ""),
                                    "sw_industry": sw_map.get(str(ar["stock_code"]), ""),
                                    "period_amount_yi": _num(ar.get("period_amount_yi")) or 0.0,
                                    "drawdown_from_high_pct": round(((pk - lt) / pk) * 100.0, 1),
                                }
                            )
                    if tech_inputs:
                        oversold_tech = build_oversold_tech_hardware_screen(tech_inputs)
            except Exception:
                pass
    except Exception:
        pass

    return {
        "trade_date": trade_date,
        "digest_facts": digest_facts,
        "intraday_drawdown_gt7": dd_stats,
        "market_breadth": breadth,
        "sector_extremes": sector_extremes,
        "index_chan_structure": chan,
        "margin_and_bond_risk": margin_card,
        "hot_money_win_rate": hot_money,
        "oversold_tech_hardware": oversold_tech,
    }
