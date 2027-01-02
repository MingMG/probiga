# -*- coding: utf-8 -*-
"""Unified 'See the Market Clearly' Panorama Engine (Gemini + GPT-6.3 converged V2).

Single source of truth for the '🌊 大盘全景' view:
  - Synchronized intraday minute pulse (HS300 / ZZ1000 / Equal-Weight All-A + Breadth curve)
    strictly from ``sm_intraday_alert_observation`` (never interpolates missing minutes).
  - 10-day market thermometer (turnover bars + breadth + equal-weight MA20).
  - 09:26 open vs current breadth comparison (high-open fade vs low-open repair).
  - Top 3 leading mainline sectors (+ consecutive strong days + user holding badges)
    vs 2 lagging/draining sectors.
  - Real-time news catalysts with 15-min continuity check & clickable sector links.
  - Sector -> constituent stock drill-down with Active/Follower drive nature, 688 guard,
    announcement landmine screening, and intraday pullback-from-high warning.
"""
from __future__ import annotations

from datetime import date, datetime, time as dt_time, timedelta, timezone
import json
import logging
import math
import threading
import time
from typing import Any, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine

_LOG = logging.getLogger(__name__)
_CN_TZ = timezone(timedelta(hours=8))

_PANORAMA_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_SECTOR_CACHE: dict[tuple[str, str, str, str, int], tuple[float, dict[str, Any]]] = {}
_AI_ATTR_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_CACHE_LOCK = threading.Lock()

SEVEN_INDICES: tuple[tuple[str, str], ...] = (
    ("000001", "上证指数"),
    ("399001", "深证成指"),
    ("399006", "创业板指"),
    ("000688", "科创50"),
    ("000680", "科创综指"),
    ("000852", "中证1000"),
    ("000300", "沪深300"),
)

# Concise industry keywords for linking real-time news headlines to SW1 industries when concept tags omit them.
_INDUSTRY_KEYWORDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("计算机", ("计算机", "算力", "软件", "信创", "大模型", "人工智能", "AI", "云计算", "鸿蒙", "政务云", "智算")),
    ("通信", ("通信", "光模块", "CPO", "5G", "6G", "算力互联", "数据中心", "服务器", "卫星通信")),
    ("电子", ("电子", "芯片", "半导体", "光刻机", "消费电子", "PCB", "果链", "存储")),
    ("国防军工", ("军工", "商业航天", "卫星", "火箭", "低空", "无人机", "船舶", "航母", "导弹", "军事", "战争", "伊朗", "中东", "防务", "军费", "袭击", "打击")),
    ("电力设备", ("光伏", "锂电", "固态电池", "储能", "风电", "电网", "特高压", "核电", "新能源")),
    ("机械设备", ("机器人", "人形机器人", "具身智能", "工业母机", "工程机械", "魔法原子", "宇树")),
    ("医药生物", ("医药", "创新药", "CXO", "医疗", "生物")),
    ("汽车", ("汽车", "智驾", "自动驾驶", "无人驾驶", "新能源车", "整车")),
    ("银行", ("银行", "降准", "降息", "LPR", "高股息", "红利")),
    ("非银金融", ("券商", "证券", "保险", "并购重组", "IPO", "证监会", "先行赔付", "股市")),
    ("有色金属", ("黄金", "金价", "稀土", "铜", "铝", "有色", "锂矿", "贵金属", "白银", "避险")),
    ("食品饮料", ("白酒", "消费", "促消费", "食品", "饮料")),
    ("煤炭", ("煤炭", "煤价")),
    ("石油石化", ("石油", "原油", "油价", "油运", "天然气", "化工", "中东", "伊朗", "霍尔木兹", "OPEC")),
    ("交通运输", ("航运", "油运", "海峡", "港口", "物流", "航空", "高铁")),
    ("房地产", ("地产", "房地产", "楼市", "住房", "城中村")),
    ("传媒", ("传媒", "游戏", "影视", "短剧", "AI应用")),
)

_BEAR_NEWS_KWS: tuple[str, ...] = (
    "承压", "下跌", "袭击", "战争", "打击", "报复", "尚未投产", "搬空",
    "罚没", "问询函", "风险警示", "跌停", "下调", "制裁", "立案",
)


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


def _now_cn() -> datetime:
    return datetime.now(_CN_TZ).replace(tzinfo=None)


def _is_intraday_now(now_cn: datetime) -> bool:
    if now_cn.weekday() >= 5:
        return False
    t = now_cn.time()
    return (dt_time(9, 15) <= t <= dt_time(11, 35)) or (dt_time(12, 55) <= t <= dt_time(15, 5))


def _resolve_phase(now_cn: datetime, target_date: str) -> tuple[str, str, str]:
    """Return (phase_code, phase_label, default_chart_view)."""
    today_s = now_cn.strftime("%Y-%m-%d")
    if target_date and target_date < today_s:
        if now_cn.weekday() >= 5:
            return "weekend", f"周末休市 · 截至 {target_date} 收盘", "tenDay"
        if now_cn.time() < dt_time(9, 15):
            return "premarket", f"盘前定调 · 上个交易日 {target_date}", "intraday"
        if dt_time(9, 15) <= now_cn.time() < dt_time(9, 30):
            return "auction", f"集合竞价中 · 上日基准 {target_date}", "intraday"
        return "historical", f"历史复盘 · {target_date} 收盘", "intraday"
    t = now_cn.time()
    if now_cn.weekday() >= 5:
        return "weekend", f"周末休市 · 截至 {target_date} 收盘", "tenDay"
    if t < dt_time(9, 15):
        return "premarket", f"盘前定调 · {target_date}", "intraday"
    if t < dt_time(9, 30):
        return "auction", f"集合竞价 · {target_date} {now_cn.strftime('%H:%M')}", "intraday"
    if t <= dt_time(11, 30):
        return "intraday", f"盘中实时 · {target_date} {now_cn.strftime('%H:%M')}", "intraday"
    if t < dt_time(13, 0):
        return "midday", f"午间休市 · {target_date} 11:30 快照", "intraday"
    if t <= dt_time(15, 2):
        return "intraday", f"盘中实时 · {target_date} {now_cn.strftime('%H:%M')}", "intraday"
    return "post_close", f"盘后复盘 · {target_date} 收盘", "intraday"


def _resolve_target_date(conn, requested_date: str | None) -> str:
    req = str(requested_date or "").strip()[:10]
    if req:
        return req
    obs_d = conn.execute(text("SELECT MAX(trade_date) FROM sm_intraday_alert_observation")).scalar()
    idx_d = conn.execute(
        text("SELECT MAX(trade_date) FROM sm_index_kline WHERE k_type = 1 AND index_code = '000001'")
    ).scalar()
    cands = [str(x)[:10] for x in (obs_d, idx_d) if x]
    if not cands:
        k_d = conn.execute(
            text("SELECT MAX(trade_date) FROM sm_stock_kline WHERE k_type = 1 AND adjust_type = 0")
        ).scalar()
        if k_d:
            cands.append(str(k_d)[:10])
    return max(cands) if cands else _now_cn().strftime("%Y-%m-%d")


def _load_real_holdings_map(engine: Engine) -> tuple[dict[str, dict[str, Any]], dict[str, list[str]]]:
    """Return (by_code, by_industry -> [stock_name, ...]) for real non-tiny holdings."""
    by_code: dict[str, dict[str, Any]] = {}
    by_ind: dict[str, list[str]] = {}
    try:
        from server.engine.solo_risk_guard import load_real_holdings

        raw = load_real_holdings(engine) or []
        for h in raw:
            src = str(h.get("source") or "")
            if src == "PAPER_V2":
                continue
            mv = _sf(h.get("market_value"), 0.0) or 0.0
            if src == "GUOJIN_REAL" and 0 < mv < 2000:
                continue
            sc = str(h.get("stock_code") or "").strip().zfill(6)
            if len(sc) != 6 or not sc.isdigit():
                continue
            name = str(h.get("short_name") or h.get("stock_name") or sc).strip()
            ind = str(h.get("industry") or "").strip()
            by_code[sc] = {"stock_code": sc, "stock_name": name, "industry": ind, "qty": int(h.get("qty") or 0)}
            if ind:
                by_ind.setdefault(ind, [])
                if name not in by_ind[ind]:
                    by_ind[ind].append(name)
        missing_ind = [c for c, v in by_code.items() if not v.get("industry")]
        if missing_ind:
            ph = ",".join(f":hc{i}" for i in range(len(missing_ind)))
            with engine.connect() as conn:
                rows = conn.execute(
                    text(f"SELECT stock_code, short_name, industry FROM sm_stock_snapshot WHERE stock_code IN ({ph})"),
                    {f"hc{i}": c for i, c in enumerate(missing_ind)},
                ).mappings().all()
            for r in rows:
                sc = str(r["stock_code"]).strip().zfill(6)
                ind = str(r.get("industry") or "").strip()
                if sc in by_code and ind:
                    by_code[sc]["industry"] = ind
                    nm = by_code[sc]["stock_name"] or str(r.get("short_name") or sc)
                    by_ind.setdefault(ind, [])
                    if nm not in by_ind[ind]:
                        by_ind[ind].append(nm)
    except Exception as exc:
        _LOG.debug("holdings map skipped: %s", exc)
    return by_code, by_ind


def _build_intraday_series(conn, engine: Engine, target_date: str) -> dict[str, Any]:
    """Read real minute observations for target_date (or latest available day), preserving real gaps."""
    obs_date = target_date
    rows = conn.execute(
        text(
            "SELECT observed_at, source_snapshot_at, session_minute, expected_count, observed_count, "
            "coverage, positive_breadth_pct, median_return_pct, equal_weight_return_pct, "
            "total_amount, amount_delta, style_json, benchmark_json, sector_json, quality_status "
            "FROM sm_intraday_alert_observation "
            "WHERE trade_date = :d ORDER BY session_minute ASC, observed_at ASC"
        ),
        {"d": obs_date},
    ).mappings().all()
    if not rows:
        fallback_d = conn.execute(
            text("SELECT MAX(trade_date) FROM sm_intraday_alert_observation WHERE trade_date <= :d"),
            {"d": target_date},
        ).scalar()
        if fallback_d:
            obs_date = str(fallback_d)[:10]
            rows = conn.execute(
                text(
                    "SELECT observed_at, source_snapshot_at, session_minute, expected_count, observed_count, "
                    "coverage, positive_breadth_pct, median_return_pct, equal_weight_return_pct, "
                    "total_amount, amount_delta, style_json, benchmark_json, sector_json, quality_status "
                    "FROM sm_intraday_alert_observation "
                    "WHERE trade_date = :d ORDER BY session_minute ASC, observed_at ASC"
                ),
                {"d": obs_date},
            ).mappings().all()

    if not rows:
        return {"available": False, "trade_date": obs_date, "point_count": 0}

    # Deduplicate by session_minute keeping latest observation per minute
    by_min: dict[int, dict[str, Any]] = {}
    for r in rows:
        sm = int(r["session_minute"] or 0)
        by_min[sm] = dict(r)
    ordered = [by_min[k] for k in sorted(by_min.keys())]

    # Downsample gracefully if > 96 points (keep first, last, intraday min breadth, and uniform stride) while preserving real gaps!
    times: list[str] = []
    minutes: list[int] = []
    hs300: list[float | None] = []
    zz1000: list[float | None] = []
    eq_all: list[float | None] = []
    breadth: list[float | None] = []
    median: list[float | None] = []
    amt_yi: list[float | None] = []
    gaps: list[dict[str, Any]] = []

    prev_min: int | None = None
    prev_time = ""
    for r in ordered:
        sm = int(r["session_minute"] or 0)
        t_str = str(r.get("source_snapshot_at") or r.get("observed_at") or "")[11:16] or f"{sm}m"
        # Detect genuine missing-data gap (> 6 trading minutes, excluding lunch transition around 120)
        if prev_min is not None and (sm - prev_min) > 6:
            gap_idx = len(times)
            times.append(f"{prev_time}~{t_str}")
            minutes.append(-1)
            hs300.append(None)
            zz1000.append(None)
            eq_all.append(None)
            breadth.append(None)
            median.append(None)
            amt_yi.append(None)
            gaps.append({"index": gap_idx, "start_time": prev_time, "end_time": t_str, "missing_minutes": sm - prev_min - 1})

        bench = _parse_json(r.get("benchmark_json")).get("by_code") or {}
        b300 = _sf((bench.get("000300") or {}).get("change_pct"))
        b1000 = _sf((bench.get("000852") or {}).get("change_pct"))
        times.append(t_str)
        minutes.append(sm)
        hs300.append(round(b300, 2) if b300 is not None else None)
        zz1000.append(round(b1000, 2) if b1000 is not None else None)
        eq_v = _sf(r.get("equal_weight_return_pct"))
        br_v = _sf(r.get("positive_breadth_pct"))
        md_v = _sf(r.get("median_return_pct"))
        am_v = _sf(r.get("total_amount"))
        eq_all.append(round(eq_v, 2) if eq_v is not None else None)
        breadth.append(round(br_v, 1) if br_v is not None else None)
        median.append(round(md_v, 2) if md_v is not None else None)
        amt_yi.append(round(am_v / 1e8, 0) if am_v is not None and am_v > 0 else None)
        prev_min = sm
        prev_time = t_str

    latest = ordered[-1]
    first = ordered[0]
    valid_br = [(i, v) for i, v in enumerate(breadth) if v is not None]
    low_idx, low_br = min(valid_br, key=lambda kv: kv[1]) if valid_br else (0, 0.0)
    high_idx, high_br = max(valid_br, key=lambda kv: kv[1]) if valid_br else (0, 0.0)

    open_br = round(_sf(first.get("positive_breadth_pct"), 0.0) or 0.0, 1)
    now_br = round(_sf(latest.get("positive_breadth_pct"), 0.0) or 0.0, 1)
    br_delta = round(now_br - open_br, 1)
    open_time = str(first.get("source_snapshot_at") or first.get("observed_at") or "")[11:16] or "09:30"
    latest_time = str(latest.get("source_snapshot_at") or latest.get("observed_at") or "")[11:16] or "15:00"

    # Estimate full-day turnover vs previous trading day
    live_amt_yi = round((_sf(latest.get("total_amount"), 0.0) or 0.0) / 1e8, 1)
    last_min = int(latest.get("session_minute") or 240)
    est_amt_yi = live_amt_yi
    vs_prev_pct = None
    try:
        from server.engine.intraday_pulse import estimate_full_day_amount_yi, _prev_day_total_amount_yi

        if last_min < 238:
            est = estimate_full_day_amount_yi(live_amt_yi, last_min)
            if est:
                est_amt_yi = est
        prev_td = conn.execute(
            text("SELECT MAX(trade_date) FROM sm_index_kline WHERE k_type = 1 AND index_code = '000001' AND trade_date < :d"),
            {"d": obs_date},
        ).scalar()
        if not prev_td:
            prev_td = conn.execute(
                text("SELECT MAX(trade_date) FROM sm_stock_kline WHERE k_type = 1 AND adjust_type = 0 AND trade_date < :d"),
                {"d": obs_date},
            ).scalar()
        if prev_td:
            prev_amt = _prev_day_total_amount_yi(engine, str(prev_td)[:10])
            if prev_amt and prev_amt > 0 and est_amt_yi > 0:
                vs_prev_pct = round((est_amt_yi / prev_amt - 1.0) * 100.0, 1)
    except Exception:
        pass

    # Style spreads (strictly factual percentage-point spreads)
    style_doc = _parse_json(latest.get("style_json"))
    style_items = {str(x.get("code") or ""): x for x in (style_doc.get("items") or []) if isinstance(x, dict)}
    lg_ret = _sf((style_items.get("large_cap") or {}).get("return_pct"))
    sm_ret = _sf((style_items.get("small_cap") or {}).get("return_pct"))
    tk_ret = _sf((style_items.get("technology") or {}).get("return_pct"))
    df_ret = _sf((style_items.get("defensive") or {}).get("return_pct")) or _sf(style_doc.get("defensive_return_pct"))

    size_spread_pct = round(sm_ret - lg_ret, 2) if (sm_ret is not None and lg_ret is not None) else None
    attack_spread_pct = round(tk_ret - df_ret, 2) if (tk_ret is not None and df_ret is not None) else None

    # Open vs now plain-Chinese comparison
    if open_br >= 55 and br_delta <= -15:
        oc_tone = "danger"
        oc_label = f"{open_time} 红开 {open_br:.1f}% → 当前 {now_br:.1f}%（高开回落 {br_delta:+.1f}%，慎防高开兑现诱多）"
    elif open_br < 45 and br_delta >= 12:
        oc_tone = "bull"
        oc_label = f"{open_time} 低开 {open_br:.1f}% → 当前 {now_br:.1f}%（低开转强 {br_delta:+.1f}%，盘面明显修复）"
    elif low_br < open_br - 8 and now_br >= low_br + 10:
        oc_tone = "warn"
        oc_label = f"{open_time} 红盘 {open_br:.1f}% → 盘中探底 {low_br:.1f}% → 当前 {now_br:.1f}%（先抑后扬修复中）"
    elif now_br >= 60 and br_delta >= 0:
        oc_tone = "bull"
        oc_label = f"{open_time} 红开 {open_br:.1f}% → 当前 {now_br:.1f}%（稳步走强 {br_delta:+.1f}%，赚钱效应良好）"
    elif now_br <= 30:
        oc_tone = "danger"
        oc_label = f"{open_time} 红盘 {open_br:.1f}% → 当前 {now_br:.1f}%（{br_delta:+.1f}%，弱势普跌格局）"
    else:
        oc_tone = "neutral"
        oc_label = f"{open_time} 红盘 {open_br:.1f}% → 当前 {now_br:.1f}%（{br_delta:+.1f}%，震荡分化）"

    return {
        "available": True,
        "trade_date": obs_date,
        "point_count": len(ordered),
        "observed_at": str(latest.get("observed_at") or "")[:19],
        "latest_time": latest_time,
        "session_minute": last_min,
        "coverage_pct": round((_sf(latest.get("coverage"), 0.0) or 0.0) * 100.0, 2),
        "observed_count": int(latest.get("observed_count") or 0),
        "expected_count": int(latest.get("expected_count") or 0),
        "quality_status": str(latest.get("quality_status") or "UNKNOWN"),
        "times": times,
        "hs300": hs300,
        "zz1000": zz1000,
        "eq_all": eq_all,
        "breadth": breadth,
        "median": median,
        "amount_yi": amt_yi,
        "low_idx": low_idx,
        "low_breadth": low_br,
        "high_idx": high_idx,
        "high_breadth": high_br,
        "gaps": gaps,
        "latest_metrics": {
            "breadth_pct": now_br,
            "open_breadth_pct": open_br,
            "breadth_delta_pct": br_delta,
            "median_pct": round(_sf(latest.get("median_return_pct"), 0.0) or 0.0, 2),
            "eq_all_pct": round(_sf(latest.get("equal_weight_return_pct"), 0.0) or 0.0, 2),
            "hs300_pct": hs300[-1],
            "zz1000_pct": zz1000[-1],
            "live_amount_yi": live_amt_yi,
            "est_amount_yi": est_amt_yi,
            "vs_prev_amount_pct": vs_prev_pct,
            "size_spread_pct": size_spread_pct,
            "attack_spread_pct": attack_spread_pct,
            "large_cap_pct": round(lg_ret, 2) if lg_ret is not None else None,
            "small_cap_pct": round(sm_ret, 2) if sm_ret is not None else None,
            "tech_pct": round(tk_ret, 2) if tk_ret is not None else None,
            "defensive_pct": round(df_ret, 2) if df_ret is not None else None,
        },
        "open_compare": {"tone": oc_tone, "label": oc_label},
        "_latest_sector_json": _parse_json(latest.get("sector_json")),
        "_latest_benchmark_json": _parse_json(latest.get("benchmark_json")),
    }


def _build_seven_indices(conn, target_date: str, is_live_today: bool, bench_by_code: Mapping[str, Any]) -> list[dict[str, Any]]:
    codes = [c for c, _ in SEVEN_INDICES]
    ph = ",".join(f":ic{i}" for i in range(len(codes)))
    params = {f"ic{i}": c for i, c in enumerate(codes)}
    k_map: dict[str, dict[str, Any]] = {}
    try:
        rows = conn.execute(
            text(
                f"SELECT index_code, trade_date, close, change_pct FROM sm_index_kline "
                f"WHERE k_type = 1 AND trade_date = :d AND index_code IN ({ph})"
            ),
            {"d": target_date, **params},
        ).mappings().all()
        for r in rows:
            k_map[str(r["index_code"]).strip().zfill(6)] = {
                "price": _sf(r.get("close")),
                "change_pct": _sf(r.get("change_pct")),
                "trade_date": str(r.get("trade_date") or "")[:10],
                "basis": "收盘",
            }
    except Exception:
        pass

    if is_live_today:
        try:
            crows = conn.execute(
                text(
                    f"SELECT index_code, trade_date, price, change_pct, snapshot_at FROM sm_index_current "
                    f"WHERE index_code IN ({ph}) AND price > 0"
                ),
                params,
            ).mappings().all()
            for r in crows:
                if str(r.get("trade_date") or "")[:10] == target_date:
                    k_map[str(r["index_code"]).strip().zfill(6)] = {
                        "price": _sf(r.get("price")),
                        "change_pct": _sf(r.get("change_pct")),
                        "trade_date": target_date,
                        "basis": "实时",
                    }
        except Exception:
            pass

    out: list[dict[str, Any]] = []
    for code, name in SEVEN_INDICES:
        item = k_map.get(code)
        if (not item or item.get("price") is None) and code in bench_by_code:
            b = bench_by_code[code] or {}
            item = {
                "price": _sf(b.get("price")),
                "change_pct": _sf(b.get("change_pct")),
                "trade_date": target_date,
                "basis": "观测",
            }
        out.append({
            "code": code,
            "name": name,
            "price": round(item["price"], 2) if (item and item.get("price") is not None) else None,
            "change_pct": round(item["change_pct"], 2) if (item and item.get("change_pct") is not None) else None,
            "trade_date": (item or {}).get("trade_date") or target_date,
            "basis": (item or {}).get("basis") or "待核",
        })
    return out


def _build_ten_day_thermometer(conn, target_date: str) -> list[dict[str, Any]]:
    """Aggregate real 22-day equal-weight trajectory & return the latest 10 trading days."""
    try:
        dates_rows = conn.execute(
            text(
                "SELECT DISTINCT trade_date FROM sm_index_kline "
                "WHERE k_type = 1 AND index_code = '000001' AND trade_date <= :d "
                "ORDER BY trade_date DESC LIMIT 25"
            ),
            {"d": target_date},
        ).fetchall()
        if not dates_rows:
            dates_rows = conn.execute(
                text(
                    "SELECT DISTINCT trade_date FROM sm_stock_kline "
                    "WHERE k_type = 1 AND adjust_type = 0 AND trade_date <= :d "
                    "ORDER BY trade_date DESC LIMIT 25"
                ),
                {"d": target_date},
            ).fetchall()
        dates = sorted(str(r[0])[:10] for r in dates_rows if r and r[0])
        if not dates:
            return []
        s_start, s_end = dates[0], dates[-1]
        agg = conn.execute(
            text(
                "SELECT trade_date, "
                "COUNT(*) AS cnt, "
                "SUM(CASE WHEN change_pct > 0 THEN 1 ELSE 0 END) AS up_cnt, "
                "AVG(CASE WHEN change_pct BETWEEN -22 AND 22 THEN change_pct END) AS eq_ret, "
                "SUM(amount) / 1e8 AS amt_yi "
                "FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s AND :e AND close > 0 "
                "AND (stock_code LIKE '00%' OR stock_code LIKE '30%' OR stock_code LIKE '60%' OR stock_code LIKE '68%') "
                "GROUP BY trade_date ORDER BY trade_date ASC"
            ),
            {"s": s_start, "e": s_end},
        ).mappings().all()
        if not agg:
            return []
        eq_idx = 100.0
        eq_series: list[float] = []
        enriched: list[dict[str, Any]] = []
        for r in agg:
            cnt = max(1, int(r["cnt"] or 1))
            eq_r = _sf(r.get("eq_ret"), 0.0) or 0.0
            eq_idx = eq_idx * (1.0 + eq_r / 100.0)
            eq_series.append(eq_idx)
            ma20 = (sum(eq_series[-20:]) / 20.0) if len(eq_series) >= 20 else None
            dt_s = str(r["trade_date"])[:10]
            enriched.append({
                "date": dt_s,
                "short_date": dt_s[5:].replace("-", "/"),
                "amount_yi": round(_sf(r.get("amt_yi"), 0.0) or 0.0, 0),
                "breadth_pct": round((int(r["up_cnt"] or 0) / cnt) * 100.0, 1),
                "eq_ret_pct": round(eq_r, 2),
                "above_ma20": (eq_idx >= ma20) if ma20 is not None else None,
            })
        tail = enriched[-10:]
        # Relative 10-day cumulative equal-weight gain for easy visual reading
        cum = 1.0
        for pt in tail:
            cum *= (1.0 + pt["eq_ret_pct"] / 100.0)
            pt["eq_cum_pct"] = round((cum - 1.0) * 100.0, 2)
        return tail
    except Exception as exc:
        _LOG.debug("10-day thermometer skipped: %s", exc)
        return []


def _build_sectors_and_streaks(
    conn,
    target_date: str,
    latest_sector_json: Mapping[str, Any],
    holdings_by_ind: Mapping[str, list[str]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Build Top 3 leading mainline industries (+ consecutive strong days) and Top 2 lagging."""
    raw_items = [x for x in (latest_sector_json.get("items") or []) if isinstance(x, dict)]
    if not raw_items:
        return [], [], {}

    # Compute consecutive strong days (ranked in Top 6 over previous trading days)
    prev_top_sets: list[set[str]] = []
    try:
        prev_days = conn.execute(
            text(
                "SELECT trade_date, MAX(session_minute) AS max_m "
                "FROM sm_intraday_alert_observation WHERE trade_date < :d "
                "GROUP BY trade_date ORDER BY trade_date DESC LIMIT 4"
            ),
            {"d": target_date},
        ).fetchall()
        for pd, pm in prev_days:
            s_raw = conn.execute(
                text(
                    "SELECT sector_json FROM sm_intraday_alert_observation "
                    "WHERE trade_date = :d AND session_minute = :m ORDER BY observed_at DESC LIMIT 1"
                ),
                {"d": pd, "m": pm},
            ).scalar()
            s_doc = _parse_json(s_raw)
            s_its = [x for x in (s_doc.get("items") or []) if isinstance(x, dict)]
            s_its.sort(key=lambda x: -(_sf(x.get("equal_weight_return_pct"), -99.0) or -99.0))
            prev_top_sets.append({str(x.get("industry_name") or x.get("name") or "") for x in s_its[:6]})
    except Exception:
        pass

    def _streak_days(ind_name: str, is_top_today: bool) -> int:
        if not is_top_today:
            return 0
        streak = 1
        for pset in prev_top_sets:
            if ind_name in pset:
                streak += 1
            else:
                break
        return streak

    normalized: list[dict[str, Any]] = []
    for x in raw_items:
        nm = str(x.get("industry_name") or x.get("name") or "").strip()
        if not nm:
            continue
        code = str(x.get("industry_code") or x.get("code") or f"SW1{nm}").strip()
        pct = round(_sf(x.get("equal_weight_return_pct"), 0.0) or 0.0, 2)
        br = round(_sf(x.get("positive_breadth_pct"), 0.0) or 0.0, 1)
        amt_yi = round((_sf(x.get("amount"), 0.0) or 0.0) / 1e8, 1)
        delta_yi = round((_sf(x.get("amount_delta"), 0.0) or 0.0) / 1e8, 1)
        hits = list(holdings_by_ind.get(nm) or [])
        normalized.append({
            "kind": "industry",
            "code": code,
            "name": nm,
            "pct": pct,
            "breadth_pct": br,
            "amount_yi": amt_yi,
            "amount_delta_yi": delta_yi,
            "member_count": int(x.get("member_count") or 0),
            "holding_hits": hits,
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

    by_ret = sorted(normalized, key=lambda s: (-s["pct"], -s["amount_yi"]))
    top6_names = {s["name"] for s in by_ret[:6]}
    sec_map: dict[str, dict[str, Any]] = {}
    for s in normalized:
        sd = _streak_days(s["name"], s["name"] in top6_names)
        s["streak_days"] = sd
        if sd >= 2:
            s["streak_label"] = f"🔥 连续第 {sd} 天领涨"
        elif s["name"] in top6_names:
            s["streak_label"] = "✨ 今日首日走强"
        elif s["pct"] < 0:
            s["streak_label"] = "❄️ 资金偏弱流出"
        else:
            s["streak_label"] = "震荡跟随"
        sec_map[s["name"]] = s

    leading = by_ret[:4]
    lagging = sorted(normalized, key=lambda s: (s["pct"], s["breadth_pct"]))[:3]
    return leading, lagging, sec_map


def _extract_flash_title(title: Any, content: Any) -> str:
    t = str(title or "").strip()
    c = str(content or "").strip()
    if t:
        return t
    if c.startswith("【") and "】" in c[1:64]:
        end = c.index("】", 1)
        cand = c[1:end].strip()
        if cand:
            return cand
    for sep in ("。", "；", "\n"):
        if sep in c[:60]:
            part = c.split(sep, 1)[0].strip()
            if len(part) >= 8:
                return part
    return c[:48].strip()


def _title_bigrams(text_s: str) -> set[str]:
    clean = "".join(ch for ch in str(text_s or "") if ch.isalnum() or "\u4e00" <= ch <= "\u9fff")
    if len(clean) < 2:
        return {clean} if clean else set()
    return {clean[i : i + 2] for i in range(len(clean) - 1)}


def _is_near_dup_title(title: str, seen_bigrams: list[set[str]]) -> bool:
    bg = _title_bigrams(title)
    if not bg:
        return True
    for prev in seen_bigrams:
        inter = len(bg & prev)
        union = len(bg | prev)
        if union > 0 and (inter / union) >= 0.40:
            return True
    return False


def _build_news_catalysts(
    engine: Engine,
    conn,
    target_date: str,
    sec_map: Mapping[str, dict[str, Any]],
    holdings_by_code: Mapping[str, dict[str, Any]],
    holdings_by_ind: Mapping[str, list[str]],
    mainlines: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Build live news catalysts with holding priority, 15-min continuity check, dedup, and clickable sectors."""
    raw_events: list[dict[str, Any]] = []
    # 1) Pull live breaking flashes from st_news_flash first so fresh intraday/weekend news surfaces immediately.
    try:
        td_dt = datetime.fromisoformat(target_date)
        since_dt = (min(td_dt, _now_cn()) - timedelta(days=2)).strftime("%Y-%m-%d 00:00:00")
        until_dt = (td_dt + timedelta(days=3)).strftime("%Y-%m-%d 23:59:59")
        nrows = conn.execute(
            text(
                "SELECT title, content, publish_time, source, level FROM st_news_flash "
                "WHERE publish_time >= :since AND publish_time <= :until ORDER BY publish_time DESC LIMIT 80"
            ),
            {"since": since_dt, "until": until_dt},
        ).mappings().all()
        for nr in nrows:
            ttl = _extract_flash_title(nr.get("title"), nr.get("content"))
            if not ttl or len(ttl) < 6:
                continue
            body = f"{ttl} {str(nr.get('content') or '')[:140]}"
            matched_inds = [ind for ind, kws in _INDUSTRY_KEYWORDS if any(kw in body for kw in kws)]
            if not matched_inds:
                continue
            is_bear = any(bk in body for bk in _BEAR_NEWS_KWS)
            raw_events.append({
                "title": ttl,
                "published_at": str(nr.get("publish_time") or "")[:19],
                "source": str(nr.get("source") or "财经快讯"),
                "direction": "BEARISH" if is_bear else "BULLISH",
                "matched_mainlines": matched_inds[:2],
                "priority": "P0_CRITICAL" if str(nr.get("level") or "") in {"A", "1", "red"} else "P1_HIGH",
            })
    except Exception:
        pass

    # 2) Merge structured market event stream (with intraday resonance window gains when available).
    try:
        from server.engine.market_events import apply_intraday_sector_resonance, load_event_stream

        es = load_event_stream(engine)
        evs = list((es or {}).get("events") or [])
        if evs:
            raw_events.extend(apply_intraday_sector_resonance(engine, evs[:20], mainlines=mainlines))
    except Exception:
        pass

    ml_code_map = {str(m.get("name") or ""): str(m.get("concept_code") or "") for m in mainlines if m.get("name")}
    catalysts: list[dict[str, Any]] = []
    seen_bigrams: list[set[str]] = []
    topic_counts: dict[str, int] = {}
    for ev in raw_events:
        title = str(ev.get("title") or "").strip()
        if not title or _is_near_dup_title(title, seen_bigrams):
            continue
        pub_at = str(ev.get("published_at") or ev.get("pub_time") or "")[:19]
        hhmm = pub_at[11:16] if len(pub_at) >= 16 else (pub_at[:10] or "近期")
        pub_day = pub_at[:10]
        is_post_close_breaking = bool(pub_day and target_date and pub_day > target_date)

        # Resolve clickable sectors (both matched concepts and matched SW1 industries)
        sectors: list[dict[str, Any]] = []
        seen_s: set[str] = set()
        for nm in (ev.get("matched_mainlines") or []):
            nm_s = str(nm or "").strip()
            if not nm_s or nm_s in seen_s:
                continue
            seen_s.add(nm_s)
            if nm_s in sec_map:
                sm = sec_map[nm_s]
                sectors.append({
                    "kind": "industry", "code": sm["code"], "name": nm_s,
                    "pct": sm["pct"], "breadth_pct": sm["breadth_pct"],
                })
            else:
                sectors.append({
                    "kind": "concept", "code": ml_code_map.get(nm_s, ""), "name": nm_s,
                    "pct": _sf(ev.get("resonance_change_pct")), "breadth_pct": None,
                })
        # Also match SW1 industry keywords from title
        for ind_nm, kws in _INDUSTRY_KEYWORDS:
            if ind_nm in seen_s or ind_nm not in sec_map:
                continue
            if any(kw in title for kw in kws):
                seen_s.add(ind_nm)
                sm = sec_map[ind_nm]
                sectors.append({
                    "kind": "industry", "code": sm["code"], "name": ind_nm,
                    "pct": sm["pct"], "breadth_pct": sm["breadth_pct"],
                })
                if len(sectors) >= 3:
                    break
        if not sectors:
            continue

        # Keep diversity across primary sectors (max 2 stories per identical primary sector)
        pri_sec = sectors[0]["name"]
        if topic_counts.get(pri_sec, 0) >= 2:
            continue

        # Detect holding overlap
        h_hits: list[str] = []
        for s in sectors:
            for hnm in holdings_by_ind.get(s["name"], []):
                if hnm not in h_hits:
                    h_hits.append(hnm)
        for hc, hv in holdings_by_code.items():
            if hv["stock_name"] in title or hc in title:
                if hv["stock_name"] not in h_hits:
                    h_hits.append(hv["stock_name"])

        # 15-min continuity check vs current sector move (never misattribute post-close breaking news to prior close!)
        top_s = sectors[0]
        cur_pct = _sf(top_s.get("pct"))
        win_gain = _sf(ev.get("resonance_window_gain_pct"))
        direction = str(ev.get("direction") or "").upper()
        if direction in {"BEARISH", "NEGATIVE", "RISK"} or any(bk in title for bk in _BEAR_NEWS_KWS):
            level = "bear"
            badge_lbl = "🟢 利空/风险"
        elif ev.get("priority") == "P0_CRITICAL":
            level = "bull"
            badge_lbl = "🔴 重磅催化"
        else:
            level = "watch"
            badge_lbl = "🟡 盘面催化"

        if is_post_close_breaking:
            cont_lbl = f"⏳ 休市突发（待下个交易日竞价验证 · {top_s['name']}上日 {cur_pct:+.1f}%）" if cur_pct is not None else "⏳ 休市突发（待下个交易日开盘验证）"
            cont_tone = "flat"
        elif cur_pct is not None and win_gain is not None:
            if win_gain >= 0.5 and cur_pct >= win_gain:
                cont_lbl = f"🔥 持续加强（短窗 {win_gain:+.1f}% → 当前 {cur_pct:+.1f}%）"
                cont_tone = "up"
            elif win_gain >= 0.8 and cur_pct < win_gain - 0.8:
                cont_lbl = f"⚠️ 冲高回落/一日游（短窗 {win_gain:+.1f}% → 当前 {cur_pct:+.1f}%）"
                cont_tone = "down"
            elif cur_pct <= -1.2:
                cont_lbl = f"🚨 放量走弱（板块 {cur_pct:+.1f}%）"
                cont_tone = "down"
            else:
                cont_lbl = f"板块当前 {cur_pct:+.1f}%"
                cont_tone = "up" if cur_pct > 0 else "flat"
        elif cur_pct is not None:
            if cur_pct >= 2.0:
                cont_lbl = f"🔥 资金共振走强（{top_s['name']} {cur_pct:+.1f}%）"
                cont_tone = "up"
            elif cur_pct <= -1.2:
                cont_lbl = f"⚠️ 板块转弱/未买账（{top_s['name']} {cur_pct:+.1f}%）"
                cont_tone = "down"
            else:
                cont_lbl = f"⚪ 板块温和变动（{top_s['name']} {cur_pct:+.1f}%）"
                cont_tone = "flat"
        else:
            cont_lbl = "⏳ 待开盘/竞价验证资金认不认"
            cont_tone = "flat"

        if is_post_close_breaking and level == "bear":
            impact = f"可能影响：休市期间突发风险，下个交易日早盘重点看 {'、'.join(s['name'] for s in sectors[:2])} 竞价承接，防高开低走或情绪扰动。"
        elif level == "bear":
            impact = f"可能影响：压制 {'、'.join(s['name'] for s in sectors[:2])} 短线承接，防获利盘兑现，不盲目抄底。"
        elif cont_tone == "up":
            impact = f"可能影响：资金正在向 {'、'.join(s['name'] for s in sectors[:2])} 聚焦，点击下方板块看主动领涨核心股（避开跟风杂毛）。"
        elif cont_tone == "down":
            impact = f"可能影响：资金暂未买账或已冲高回落，警惕“看利好标题追高吃面”。"
        else:
            impact = f"可能影响：涉及 {'、'.join(s['name'] for s in sectors[:2])}，观察放量承接后再判断是否切入主线。"

        seen_bigrams.append(_title_bigrams(title))
        topic_counts[pri_sec] = topic_counts.get(pri_sec, 0) + 1
        catalysts.append({
            "time": hhmm if pub_day == target_date else (pub_at[5:16] or hhmm),
            "published_at": pub_at,
            "is_same_day": pub_day == target_date,
            "source": str(ev.get("source") or "快讯"),
            "level": level,
            "badge": badge_lbl,
            "title": title,
            "holding_hits": h_hits,
            "continuity": cont_lbl,
            "continuity_tone": cont_tone,
            "impact": impact,
            "sectors": sectors[:3],
        })
        if len(catalysts) >= 12:
            break

    # Pin holding-related catalysts first, then newest breaking news first
    catalysts.sort(key=lambda c: c["published_at"] or "", reverse=True)
    catalysts.sort(key=lambda c: 0 if c["holding_hits"] else 1)
    return catalysts[:6]


def _compose_verdict(intraday: Mapping[str, Any], mt: Mapping[str, Any], leading: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    lm = intraday.get("latest_metrics") or {}
    br = _sf(lm.get("breadth_pct"))
    med = _sf(lm.get("median_pct"))
    hs300 = _sf(lm.get("hs300_pct"))
    zz1000 = _sf(lm.get("zz1000_pct"))
    low_br = _sf(intraday.get("low_breadth"))
    top_sec = leading[0]["name"] if leading else ""

    if br is None:
        m_met = (mt.get("metrics") or {})
        br = _sf(m_met.get("up_coverage_pct"), 50.0) or 50.0
        med = _sf(m_met.get("return_median_pct"), 0.0) or 0.0

    # Classify true strong / fake index / repairing / diving
    if hs300 is not None and hs300 > 0.3 and (med or 0.0) < -0.2 and br < 45:
        tone = "warn"
        direction = f"⚖️ 权重护盘·个股偏弱（红盘 {br:.1f}%）"
        headline = f"指数红但多数个股在跌（中位数 {med:+.2f}%），属于权重护指数结构，防追高踩坑。"
    elif br >= 65 and (med or 0.0) >= 0.6:
        tone = "bull"
        direction = f"🔥 放量普涨（红盘 {br:.1f}%）"
        headline = f"真强普涨！{br:.1f}% 个股翻红、全A中位数 {med:+.2f}%" + (f"，{top_sec} 等主线领涨。" if top_sec else "。")
    elif low_br is not None and low_br < 35 and br >= low_br + 12:
        tone = "warn" if br < 50 else "bull"
        direction = f"↗ 盘中修复（红盘 {low_br:.0f}% → {br:.1f}%）"
        headline = f"盘面从低点 {low_br:.0f}% 明显修复至 {br:.1f}%，抛压减轻" + (f"，资金回流 {top_sec}。" if top_sec else "。")
    elif br <= 30 and (med or 0.0) <= -0.8:
        tone = "danger"
        direction = f"↘ 普跌防守（红盘 {br:.1f}%）"
        headline = f"赚钱效应很差（仅 {br:.1f}% 红盘、中位数 {med:+.2f}%），严禁抄底接飞刀与浮亏补仓。"
    else:
        tone = "neutral"
        direction = f"〰️ 震荡分化（红盘 {br:.1f}%）"
        headline = f"大盘结构分化（红盘 {br:.1f}%、中位数 {med:+.2f}%）" + (f"，只盯 {top_sec} 等前排主线，远离退潮板块。" if top_sec else "。")

    evidence = (
        f"红盘率 {br:.1f}% · 全A中位数 {med:+.2f}%"
        + (f" · 沪深300 {hs300:+.2f}%" if hs300 is not None else "")
        + (f" · 中证1000 {zz1000:+.2f}%" if zz1000 is not None else "")
        + (f" · 成交额 {lm.get('live_amount_yi', '—')}亿" if lm.get("live_amount_yi") else "")
    )
    return {"tone": tone, "direction_tag": direction, "headline": headline, "evidence": evidence}


def build_market_panorama(engine: Engine, requested_date: str | None = None, *, _force: bool = False) -> dict[str, Any]:
    """Build complete fast 'See the Market Clearly' panorama payload (<300ms warm)."""
    now_cn = _now_cn()
    is_live = _is_intraday_now(now_cn)
    cache_key = str(requested_date or "").strip()[:10] or "__LATEST__"
    ttl = 15.0 if is_live else 120.0
    now_m = time.monotonic()

    if not _force:
        with _CACHE_LOCK:
            hit = _PANORAMA_CACHE.get(cache_key)
            if hit and (now_m - hit[0]) < ttl:
                return dict(hit[1], server_now=now_cn.strftime("%Y-%m-%d %H:%M:%S"))

    with engine.connect() as conn:
        td = _resolve_target_date(conn, requested_date)
        phase, phase_label, default_view = _resolve_phase(now_cn, td)
        intraday = _build_intraday_series(conn, engine, td)
        bench_by_code = (intraday.get("_latest_benchmark_json") or {}).get("by_code") or {}
        indices = _build_seven_indices(conn, td, is_live_today=(phase == "intraday" and td == now_cn.strftime("%Y-%m-%d")), bench_by_code=bench_by_code)
        ten_day = _build_ten_day_thermometer(conn, td)
        holdings_by_code, holdings_by_ind = _load_real_holdings_map(engine)
        leading_sectors, lagging_sectors, sec_map = _build_sectors_and_streaks(
            conn, td, intraday.get("_latest_sector_json") or {}, holdings_by_ind
        )

        # Load single-source-of-truth market_truth & strategy decision (never invents a 2nd score!)
        mt: dict[str, Any] = {}
        try:
            from server.engine.market_truth import load_market_truth

            mt = load_market_truth(engine, trade_date=td, auto_build=False) or load_market_truth(engine, auto_build=False) or {}
        except Exception:
            mt = {}

        catalysts = _build_news_catalysts(
            engine, conn, intraday.get("trade_date") or td, sec_map, holdings_by_code, holdings_by_ind, mt.get("mainlines") or []
        )

        # Real intraday drawdown >7% count (~7ms indexed query) when market_truth omits it
        dd7_count = None
        try:
            dd7_val = conn.execute(
                text(
                    "SELECT SUM(CASE WHEN high > 0 AND (high - close) / high >= 0.07 THEN 1 ELSE 0 END) "
                    "FROM sm_stock_kline WHERE k_type = 1 AND adjust_type = 0 AND trade_date = :d AND close > 0 "
                    "AND (stock_code LIKE '00%' OR stock_code LIKE '30%' OR stock_code LIKE '60%' OR stock_code LIKE '68%')"
                ),
                {"d": td},
            ).scalar()
            if dd7_val is not None:
                dd7_count = int(dd7_val)
        except Exception:
            dd7_count = None

        # External gate (overseas markets)
        ext_gate: dict[str, Any] = {}
        try:
            from server.engine.solo_risk_guard import evaluate_external_market_gate

            ext_gate = evaluate_external_market_gate(conn) or {}
        except Exception:
            ext_gate = {}

    # Strategy bridge (strictly read-only from solo_cockpit fast cache + timestamp isolation!)
    strategy_bridge: dict[str, Any] = {
        "tone": "neutral",
        "stamp": "待核对策略基准",
        "text": "请前往「今日交易」核对当前 5 万主仓状态与持仓止损位。",
        "cap_pct": None,
        "holdings_count": len(holdings_by_code),
    }
    try:
        from server.engine.solo_cockpit import build_solo_cockpit_fast

        sc_fast = build_solo_cockpit_fast(engine, requested_date=requested_date)
        if sc_fast and sc_fast.get("status") == "ok":
            dec = sc_fast.get("decision") or {}
            cap = sc_fast.get("effective_position_cap_pct")
            close_td = str(sc_fast.get("close_trade_date") or sc_fast.get("trade_date") or "")[:10]
            app_td = str(sc_fast.get("applicable_trade_date") or "")[:10]
            light = str(dec.get("light") or ((mt.get("no_trade_gate") or {}).get("light")) or "YELLOW")
            hl = str(dec.get("headline") or ((mt.get("no_trade_gate") or {}).get("headline")) or "策略基准已同步")
            obs_td = str(intraday.get("trade_date") or td)
            is_prev_close_basis = bool(close_td and obs_td > close_td)
            stamp = (
                f"上个交易日({close_td})收盘策略基准 · 今日盘中未覆盖"
                if is_prev_close_basis
                else f"收盘 {close_td}" + (f" → 适用 {app_td}" if app_td else "")
            )
            hold_names = "、".join(v["stock_name"] for v in holdings_by_code.values())
            h_note = f" · 当前实盘 {len(holdings_by_code)}/2 只（{hold_names}）" if holdings_by_code else " · 当前系统实盘 0/2 只"
            strategy_bridge = {
                "tone": "danger" if light == "RED" else ("bull" if light == "GREEN" else "warn"),
                "light": light,
                "cap_pct": cap,
                "stamp": stamp,
                "text": f"{hl}（开仓上限 ≤{cap if cap is not None else '—'}%{h_note}）",
                "holdings_count": len(holdings_by_code),
            }
    except Exception:
        pass

    # Short-term profit/loss effect (strictly honest basis, never fabricated!)
    mt_metrics = mt.get("metrics") or {}
    mt_td = str(mt.get("trade_date") or "")[:10]
    heat_basis = f"收盘核验 ({mt_td})" if mt_td else "待核验"
    lu = mt_metrics.get("non_st_limit_up_count")
    if lu is None:
        lu = mt_metrics.get("limit_up_count")
    ld = mt_metrics.get("non_st_limit_down_count")
    if ld is None:
        ld = mt_metrics.get("limit_down_count")
    broken = mt_metrics.get("broken_board_count")
    broken_rate = None
    if lu is not None and broken is not None and (int(lu) + int(broken)) > 0:
        broken_rate = round(int(broken) / (int(lu) + int(broken)) * 100.0, 1)
    short_term_heat = {
        "basis": heat_basis,
        "trade_date": mt_td,
        "limit_up": int(lu) if lu is not None else None,
        "limit_down": int(ld) if ld is not None else None,
        "broken_rate_pct": broken_rate,
        "prev_zt_avg_pct": _sf(mt_metrics.get("prev_zt_avg_chg_pct")),
        "max_boards": mt_metrics.get("max_boards"),
        "drawdown_gt7": mt_metrics.get("intraday_drawdown_gt7_count") if mt_metrics.get("intraday_drawdown_gt7_count") is not None else dd7_count,
    }

    # Attach clickable news pins onto intraday timeline for same-day catalysts
    news_pins: list[dict[str, Any]] = []
    times_arr = intraday.get("times") or []
    for c in catalysts:
        if not c.get("is_same_day") or not c.get("sectors") or not times_arr:
            continue
        t_hhmm = str(c.get("time") or "")
        if len(t_hhmm) == 5 and ":" in t_hhmm:
            best_i = None
            for i, tv in enumerate(times_arr):
                if len(tv) == 5 and tv >= t_hhmm:
                    best_i = i
                    break
            if best_i is not None:
                news_pins.append({
                    "index": best_i,
                    "time": t_hhmm,
                    "label": f"{t_hhmm} {c['sectors'][0]['name']}",
                    "sector": c["sectors"][0],
                    "catalyst_title": c["title"],
                })
                if len(news_pins) >= 2:
                    break
    intraday["news_pins"] = news_pins

    # Backdrop strip (20d trend + overseas + broad ETF factual turnover from benchmark_json)
    etf_parts: list[str] = []
    for ec, enm in (("510300", "沪深300ETF"), ("510500", "中证500ETF"), ("512100", "中证1000ETF"), ("159915", "创业板ETF")):
        eb = bench_by_code.get(ec)
        if isinstance(eb, dict) and _sf(eb.get("amount")) is not None:
            e_amt = round((_sf(eb.get("amount"), 0.0) or 0.0) / 1e8, 1)
            e_chg = _sf(eb.get("change_pct"))
            etf_parts.append(f"{enm} {e_chg:+.2f}%({e_amt:.0f}亿)" if e_chg is not None else f"{enm} {e_amt:.0f}亿")
    ext_items = (ext_gate.get("items") or [])[:4]
    overseas_txt = " · ".join(
        f"{str(x.get('name') or '').replace('美股', '').replace('富时中国', '').replace('港股', '')} {float(x.get('change_pct') or 0):+.2f}%"
        for x in ext_items
    ) or str(ext_gate.get("label") or "待同步")
    mt20 = mt.get("market_trend_20d") or {}
    trend_txt = str(mt20.get("label") or ("全A等权站上20日线" if mt20.get("above_ma20") else "观察20日均线位置"))

    verdict = _compose_verdict(intraday, mt, leading_sectors)

    # Strip private helper keys from intraday dict before returning
    intraday_clean = {k: v for k, v in intraday.items() if not k.startswith("_")}
    payload: dict[str, Any] = {
        "status": "ok",
        "trade_date": td,
        "server_now": now_cn.strftime("%Y-%m-%d %H:%M:%S"),
        "phase": phase,
        "phase_label": phase_label,
        "default_view": default_view,
        "is_live": phase == "intraday",
        "verdict": verdict,
        "indices": indices,
        "strategy_bridge": strategy_bridge,
        "intraday": intraday_clean,
        "ten_day": ten_day,
        "leading_sectors": leading_sectors,
        "lagging_sectors": lagging_sectors,
        "news_catalysts": catalysts,
        "short_term_heat": short_term_heat,
        "holdings": list(holdings_by_code.values()),
        "backdrop": {
            "trend": trend_txt,
            "overseas": overseas_txt,
            "etf": ("公开二级成交：" + " · ".join(etf_parts) + "（不猜测资金身份）") if etf_parts else "宽基 ETF 盘后更新（不猜测资金身份）",
        },
        "ai_attribution": (_AI_ATTR_CACHE.get(td) or (0, None))[1],
    }

    with _CACHE_LOCK:
        _PANORAMA_CACHE[cache_key] = (now_m, payload)
        if len(_PANORAMA_CACHE) > 16:
            _PANORAMA_CACHE.pop(next(iter(_PANORAMA_CACHE)))
    return payload


def build_sector_stocks_detail(
    engine: Engine,
    *,
    kind: str,
    name: str,
    code: str = "",
    trade_date: str | None = None,
    limit: int = 30,
) -> dict[str, Any]:
    """Resolve sector constituent stocks with Active/Follower tags, 688 guard, landmines, and pullback warning."""
    from server.api.routers.market_home import _lookup_sector_members
    from server.engine.market_truth import attach_capital_flow_breakdown
    from server.engine.solo_risk_guard import screen_landmines

    now_cn = _now_cn()
    is_live = _is_intraday_now(now_cn)
    k = "industry" if str(kind or "").lower() == "industry" else "concept"
    cache_key = (k, str(code or ""), str(name or ""), str(trade_date or "")[:10], int(limit))
    now_m = time.monotonic()
    with _CACHE_LOCK:
        hit = _SECTOR_CACHE.get(cache_key)
        if hit and (now_m - hit[0]) < (15.0 if is_live else 60.0):
            return dict(hit[1])

    with engine.connect() as conn:
        td = _resolve_target_date(conn, trade_date)

    raw_members, source = _lookup_sector_members(k, code, name, td, now=now_cn, limit=max(limit * 4, 80))
    if not raw_members and k == "concept":
        raw_members, source = _lookup_sector_members("industry", code, name, td, now=now_cn, limit=max(limit * 4, 80))
        if raw_members:
            k = "industry"

    source_labels = {
        "qmt_industry_member_snapshot": "🏛️ 官方申万行业成分",
        "si_stock_plate_east": "🏛️ 官方东财板块成分",
        "si_industry_sw": "🏛️ 官方申万行业成分",
        "si_concept_constituent_east": "🏛️ 官方东财概念成分",
        "qmt_concept_member_snapshot": "🏛️ 官方 QMT 概念成分",
        "si_stock_concept_east": "🏛️ 官方东财概念成分",
        "si_concept_constituent_ths": "🏛️ 官方同花顺概念成分",
        "eastmoney_board_directory": "🏛️ 官方东财成分目录",
    }
    source_label = source_labels.get(source, "🔎 板块关联（仅供参考）")

    member_map: dict[str, dict[str, Any]] = {}
    for r in raw_members:
        sc = str(r.get("stock_code") or "").strip().zfill(6)
        if len(sc) != 6 or not sc.isdigit():
            continue
        sn = str(r.get("short_name") or sc).strip()
        if "退" in sn:
            continue
        member_map[sc] = {"stock_code": sc, "stock_name": sn}

    if not member_map:
        return {
            "status": "ok",
            "kind": k,
            "code": code,
            "name": name,
            "trade_date": td,
            "membership_source": source,
            "membership_source_label": source_label,
            "total": 0,
            "stocks": [],
        }

    codes = sorted(member_map.keys())[:1200]
    ph = ",".join(f":sc{i}" for i in range(len(codes)))
    binds = {f"sc{i}": c for i, c in enumerate(codes)}
    quotes: dict[str, dict[str, Any]] = {}
    with engine.connect() as conn:
        krows = conn.execute(
            text(
                f"SELECT stock_code, open, high, low, close, pre_close, amount, change_pct "
                f"FROM sm_stock_kline WHERE k_type = 1 AND adjust_type = 0 AND trade_date = :d AND stock_code IN ({ph})"
            ),
            {"d": td, **binds},
        ).mappings().all()
        for r in krows:
            sc = str(r["stock_code"]).strip().zfill(6)
            cl = _sf(r.get("close"))
            hi = _sf(r.get("high"))
            pre = _sf(r.get("pre_close"))
            chg = _sf(r.get("change_pct"))
            if chg is None and cl and pre and pre > 0:
                chg = round((cl / pre - 1.0) * 100.0, 2)
            quotes[sc] = {
                "price": round(cl, 2) if cl is not None else None,
                "high": round(hi, 2) if hi is not None else None,
                "change_pct": round(chg, 2) if chg is not None else None,
                "amount_yi": round((_sf(r.get("amount"), 0.0) or 0.0) / 1e8, 2),
                "is_live": False,
            }
        # Overlay live intraday quotes when today is live trading day
        if td == now_cn.strftime("%Y-%m-%d") and _is_intraday_now(now_cn):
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
                    quotes[sc] = {
                        "price": round(_sf(r.get("price"), 0.0) or 0.0, 2),
                        "high": round(_sf(r.get("high"), 0.0) or 0.0, 2),
                        "change_pct": round(_sf(r.get("change_pct"), 0.0) or 0.0, 2),
                        "amount_yi": round((_sf(r.get("amount"), 0.0) or 0.0) / 1e8, 2),
                        "is_live": True,
                    }
            except Exception:
                pass

    holdings_by_code, _ = _load_real_holdings_map(engine)
    ranked: list[dict[str, Any]] = []
    for sc, meta in member_map.items():
        q = quotes.get(sc) or {}
        px = q.get("price")
        hi = q.get("high")
        chg = q.get("change_pct")
        amt = q.get("amount_yi") or 0.0
        pb_pct = round((hi - px) / hi * 100.0, 2) if (hi and px and hi > px > 0) else 0.0
        is_688 = sc.startswith("688")
        is_st = "ST" in meta["stock_name"].upper()
        is_held = sc in holdings_by_code
        # Classify intuitive role
        if chg is not None and chg >= 9.5:
            role_key, role_lbl = "leader", "板块先锋"
        elif amt >= 15.0:
            role_key, role_lbl = "core", "趋势中军"
        elif chg is not None and -3.5 <= chg <= 2.5 and amt >= 3.0:
            role_key, role_lbl = "dip", "低位/首阴观察"
        else:
            role_key, role_lbl = "active", "板块活跃"

        ranked.append({
            "stock_code": sc,
            "stock_name": meta["stock_name"],
            "price": px,
            "change_pct": chg,
            "amount_yi": amt,
            "pullback_pct": pb_pct,
            "is_688": is_688,
            "is_st": is_st,
            "is_held": is_held,
            "held_qty": holdings_by_code[sc]["qty"] if is_held else 0,
            "role_key": role_key,
            "role_label": role_lbl,
            "is_live": bool(q.get("is_live")),
        })

    # Blend held + buyable non-688 leaders + buyable large-turnover cores (so 688 20cm never crowds out 10cm mainboard dragons!)
    buyable = [x for x in ranked if not x["is_688"]]
    star688 = [x for x in ranked if x["is_688"]]

    def _by_pct(x: dict[str, Any]) -> tuple[Any, ...]:
        return (x["change_pct"] is None, -(x["change_pct"] if x["change_pct"] is not None else -99.0), -x["amount_yi"])

    selected_map: dict[str, dict[str, Any]] = {}
    for x in ranked:
        if x["is_held"]:
            selected_map[x["stock_code"]] = x
    buy_leaders = sorted(buyable, key=_by_pct)
    buy_cores = sorted(
        [x for x in buyable if (x["change_pct"] is None or x["change_pct"] >= -1.0)],
        key=lambda x: (-x["amount_yi"], -(x["change_pct"] if x["change_pct"] is not None else -99.0)),
    )
    star_leaders = sorted(star688, key=_by_pct)

    core_quota = min(10, max(4, limit // 3))
    star_quota = min(5, max(2, limit // 6))
    leader_quota = max(limit - core_quota - star_quota, 6)

    for bucket, quota in ((buy_leaders, leader_quota), (buy_cores, core_quota), (star_leaders, star_quota)):
        added = 0
        for x in bucket:
            if len(selected_map) >= limit or added >= quota:
                break
            if x["stock_code"] not in selected_map:
                selected_map[x["stock_code"]] = x
                added += 1
    for bucket in (buy_leaders, star_leaders):
        for x in bucket:
            if len(selected_map) >= limit:
                break
            selected_map.setdefault(x["stock_code"], x)

    # Display held first, then buyable non-688 leaders/cores, then 688 sentiment barometers at bottom
    top_stocks = sorted(
        selected_map.values(),
        key=lambda x: (
            0 if x["is_held"] else 1,
            1 if x["is_688"] else 0,
            x["change_pct"] is None,
            -(x["change_pct"] if x["change_pct"] is not None else -99.0),
            -x["amount_yi"],
        ),
    )
    top_codes = [s["stock_code"] for s in top_stocks]

    # Enrich top 25 with Active/Follower drive nature, 5-tier capital flow, and announcement landmines
    if top_codes:
        try:
            from server.engine.verified_strategy import classify_drive_nature

            dn_map = classify_drive_nature(engine, td, top_codes)
        except Exception:
            dn_map = {}
        try:
            with engine.connect() as conn:
                lm_map = screen_landmines(conn, top_codes, td)
        except Exception:
            lm_map = {}
        try:
            attach_capital_flow_breakdown(engine, top_stocks, trade_date=td)
        except Exception:
            pass
        for s in top_stocks:
            sc = s["stock_code"]
            s["drive_nature"] = dn_map.get(sc)
            s["landmines"] = list(lm_map.get(sc) or [])

    res_doc = {
        "status": "ok",
        "kind": k,
        "code": code,
        "name": name,
        "trade_date": td,
        "membership_source": source,
        "membership_source_label": source_label,
        "total": len(member_map),
        "stocks": top_stocks,
    }
    with _CACHE_LOCK:
        _SECTOR_CACHE[cache_key] = (now_m, res_doc)
        if len(_SECTOR_CACHE) > 48:
            _SECTOR_CACHE.pop(next(iter(_SECTOR_CACHE)))
    return res_doc


def generate_panorama_ai_attribution(engine: Engine, requested_date: str | None = None, *, force: bool = False) -> dict[str, Any]:
    """Generate concise 2-sentence plain-Chinese AI causal attribution for today's market inflection."""
    pano = build_market_panorama(engine, requested_date=requested_date)
    td = str(pano.get("trade_date") or "")
    now_m = time.monotonic()
    if not force:
        with _CACHE_LOCK:
            hit = _AI_ATTR_CACHE.get(td)
            if hit and (now_m - hit[0]) < 600.0:
                return dict(hit[1])

    brief = {
        "trade_date": td,
        "phase": pano.get("phase_label"),
        "verdict": (pano.get("verdict") or {}).get("headline"),
        "open_compare": ((pano.get("intraday") or {}).get("open_compare") or {}).get("label"),
        "metrics": (pano.get("intraday") or {}).get("latest_metrics"),
        "leading_sectors": [
            {"name": s["name"], "pct": s["pct"], "breadth": s["breadth_pct"], "streak": s.get("streak_label"), "holding_hits": s.get("holding_hits")}
            for s in (pano.get("leading_sectors") or [])[:3]
        ],
        "lagging_sectors": [{"name": s["name"], "pct": s["pct"]} for s in (pano.get("lagging_sectors") or [])[:2]],
        "top_news": [
            {"time": n["time"], "title": n["title"], "continuity": n["continuity"], "holding_hits": n.get("holding_hits")}
            for n in (pano.get("news_catalysts") or [])[:3]
        ],
        "holdings": [h.get("stock_name") for h in (pano.get("holdings") or [])],
    }
    try:
        from server.engine.ai_copilot import generate_local_llm_text

        txt, src, mdl = generate_local_llm_text(
            "以下是今天 A 股真实盘面、主线板块、快讯与用户持仓数据。请用 2 句大白话讲清：\n"
            "1）今天大盘走成这样的核心因果（谁带起来的/谁砸下去的，真主线还是权重骗炮）；\n"
            "2）对跟随市场（避开垃圾板块、有持仓先看承接）最实在的一句提醒。\n"
            "总字数 120 字以内，严禁编造任何未给出的数字或猜测“国家队”：\n"
            + json.dumps(brief, ensure_ascii=False),
            system_instruction="你是 A 股实战看盘参谋，只讲真话和大白话，不废话不煽动。",
            timeout_sec=25,
        )
        res = {
            "status": "ok",
            "text": str(txt or "").strip(),
            "source": src,
            "model": mdl,
            "generated_at": _now_cn().strftime("%H:%M:%S"),
        }
    except Exception as exc:
        top_n = (pano.get("leading_sectors") or [{}])[0].get("name", "主线板块")
        res = {
            "status": "fallback",
            "text": f"数据速判：{(pano.get('verdict') or {}).get('headline', '')} 资金当前集中在 {top_n}，优先跟随主线强承接、远离领跌板块。",
            "source": "rule",
            "model": "deterministic",
            "note": str(exc)[:60],
            "generated_at": _now_cn().strftime("%H:%M:%S"),
        }

    with _CACHE_LOCK:
        _AI_ATTR_CACHE[td] = (now_m, res)
    return res
