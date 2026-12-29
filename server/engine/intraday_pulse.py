# -*- coding: utf-8 -*-
"""Live intraday market-pulse & radar-ignition detector (shared by Web Cockpit, Living Pool, and task 140).

Reads the minute-by-minute ``sm_intraday_alert_observation`` snapshot (written by task 140)
plus indexed live quotes from ``sm_stock_current`` for yesterday's radar leaders (<20ms).
Never mutates frozen verified strategy rules or paper-ledger positions; strictly surfaces
live intraday regime divergence, radar sector ignition, and OOS-vetted mainboard watch names.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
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

# Empirical A-share intraday cumulative volume share calibrated on recent sm_intraday_alert_observation days.
_VOLUME_CURVE: tuple[tuple[int, float], ...] = (
    (0, 0.018),
    (5, 0.095),
    (15, 0.195),
    (30, 0.296),
    (60, 0.440),
    (90, 0.535),
    (120, 0.626),
    (150, 0.720),
    (180, 0.810),
    (210, 0.900),
    (240, 1.000),
)

_BENCH_ORDER: tuple[tuple[str, str], ...] = (
    ("000688", "科创50"),
    ("399006", "创业板指"),
    ("399303", "国证2000"),
    ("000852", "中证1000"),
    ("000300", "沪深300"),
    ("510880", "红利ETF"),
)

_PREV_AMT_CACHE: dict[str, float] = {}
_WATCH_BASE_CACHE: dict[tuple[str, tuple[str, ...]], tuple[float, list[dict[str, Any]]]] = {}
_CACHE_LOCK = threading.Lock()
_WATCH_BASE_TTL = 180.0


def _sf(v: Any, default: float = 0.0) -> float:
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
            v = json.loads(raw)
            return v if isinstance(v, dict) else {}
        except Exception:
            return {}
    return {}


def estimate_full_day_amount_yi(live_amt_yi: float, session_minute: int) -> float | None:
    """Estimate full-day A-share turnover (in 亿) from elapsed trading minutes (reliable once m >= 5)."""
    if live_amt_yi <= 0 or session_minute < 5:
        return None
    m = max(5, min(240, int(session_minute)))
    share = 1.0
    for idx in range(len(_VOLUME_CURVE) - 1):
        m0, s0 = _VOLUME_CURVE[idx]
        m1, s1 = _VOLUME_CURVE[idx + 1]
        if m0 <= m <= m1:
            frac = (m - m0) / float(m1 - m0) if m1 > m0 else 0.0
            share = s0 + frac * (s1 - s0)
            break
    if share <= 0:
        return None
    return round(live_amt_yi / share, 1)


def _prev_day_total_amount_yi(engine: Engine, close_trade_date: str) -> float | None:
    td = str(close_trade_date or "").strip()[:10]
    if not td:
        return None
    with _CACHE_LOCK:
        cached = _PREV_AMT_CACHE.get(td)
    if cached is not None:
        return cached
    try:
        with engine.connect() as conn:
            val = conn.execute(
                text(
                    "SELECT SUM(amount) / 1e8 FROM sm_stock_kline "
                    "WHERE k_type = 1 AND adjust_type = 0 AND trade_date = :d AND close > 0 "
                    "AND (stock_code LIKE '00%' OR stock_code LIKE '30%' "
                    "     OR stock_code LIKE '60%' OR stock_code LIKE '68%')"
                ),
                {"d": td},
            ).scalar()
        amt = round(_sf(val), 1)
        if amt > 0:
            with _CACHE_LOCK:
                if len(_PREV_AMT_CACHE) > 32:
                    _PREV_AMT_CACHE.clear()
                _PREV_AMT_CACHE[td] = amt
            return amt
    except Exception as exc:
        _LOG.debug("prev day amount lookup skipped: %s", type(exc).__name__)
    return None


def _load_live_quotes_map(
    engine: Engine,
    codes: Sequence[str],
    live_trade_date: str,
) -> dict[str, dict[str, Any]]:
    uniq = sorted({str(c).strip().zfill(6) for c in codes if str(c or "").strip()})
    if not uniq:
        return {}
    ph = ", ".join(f":c{i}" for i in range(len(uniq)))
    params = {f"c{i}": c for i, c in enumerate(uniq)}
    out: dict[str, dict[str, Any]] = {}
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT stock_code, short_name, price, change_pct, amount, snapshot_at "
                    f"FROM sm_stock_current WHERE stock_code IN ({ph})"
                ),
                params,
            ).mappings().all()
        for r in rows:
            px = _sf(r.get("price"))
            snap_dt = str(r.get("snapshot_at") or "")[:10]
            if px <= 0 or (live_trade_date and snap_dt and snap_dt != live_trade_date):
                continue
            sc = str(r["stock_code"]).strip().zfill(6)
            out[sc] = {
                "stock_code": sc,
                "stock_name": str(r.get("short_name") or sc),
                "live_price": round(px, 2),
                "live_change_pct": round(_sf(r.get("change_pct")), 2),
                "live_amount_yi": round(_sf(r.get("amount")) / 1e8, 2),
                "snapshot_at": str(r.get("snapshot_at") or "")[:19],
            }
    except Exception as exc:
        _LOG.debug("live radar quotes read skipped: %s", type(exc).__name__)
    return out


def _load_flow_backed_mainboard_candidates(
    engine: Engine,
    close_trade_date: str,
    industries: Sequence[str],
    *,
    limit: int = 5,
) -> list[dict[str, Any]]:
    """OOS split-half validated F3 stock filter inside ignited radar industries (strictly <= close_trade_date).

    Selects non-ST mainboard (00/60) stocks with close > MA5 & MA20, 2yi+ turnover,
    day change in [0, 6.5%], and positive today + 5-day main capital inflow.
    """
    td = str(close_trade_date or "").strip()[:10]
    inds = tuple(sorted({str(x).strip() for x in industries if str(x or "").strip()}))
    if not td or not inds:
        return []
    key = (td, inds)
    now_m = time.monotonic()
    with _CACHE_LOCK:
        hit = _WATCH_BASE_CACHE.get(key)
        if hit and (now_m - hit[0]) < _WATCH_BASE_TTL:
            return [dict(x) for x in hit[1][:limit]]

    try:
        from server.engine.market_truth import _recent_trade_dates

        dates25 = _recent_trade_dates(engine, td, 25)
        if not dates25 or dates25[-1] != td:
            return []
        s25 = dates25[0]
        s5 = dates25[-5] if len(dates25) >= 5 else s25
        iph = ", ".join(f":ind{i}" for i in range(len(inds)))
        iparams = {f"ind{i}": v for i, v in enumerate(inds)}

        with engine.connect() as conn:
            meta_rows = conn.execute(
                text(
                    f"SELECT stock_code, short_name, industry FROM sm_stock_snapshot "
                    f"WHERE industry IN ({iph}) "
                    f"AND (stock_code LIKE '00%' OR stock_code LIKE '60%')"
                ),
                iparams,
            ).mappings().all()
            meta = {}
            for r in meta_rows:
                name = str(r.get("short_name") or "")
                if "ST" in name.upper() or "退" in name:
                    continue
                sc = str(r["stock_code"]).strip().zfill(6)
                meta[sc] = {"stock_name": name or sc, "industry": str(r.get("industry") or "")}
            if not meta:
                return []

            codes = sorted(meta.keys())
            cph = ", ".join(f":c{i}" for i in range(len(codes)))
            cparams: dict[str, Any] = {f"c{i}": c for i, c in enumerate(codes)}
            k_rows = conn.execute(
                text(
                    f"SELECT stock_code, trade_date, close, amount, change_pct FROM sm_stock_kline "
                    f"WHERE k_type = 1 AND adjust_type = 0 AND stock_code IN ({cph}) "
                    f"AND trade_date BETWEEN :s AND :e AND close > 0 "
                    f"ORDER BY stock_code, trade_date ASC"
                ),
                {**cparams, "s": s25, "e": td},
            ).fetchall()
            f_rows = conn.execute(
                text(
                    f"SELECT stock_code, trade_date, main_net_inflow FROM sm_stock_capital_flow_daily "
                    f"WHERE stock_code IN ({cph}) AND trade_date BETWEEN :s AND :e"
                ),
                {**cparams, "s": s5, "e": td},
            ).fetchall()

        bars_by_code: dict[str, list[tuple[str, float, float, float]]] = {}
        for sc, rdt, cl, amt, chg in k_rows:
            c = str(sc).strip().zfill(6)
            bars_by_code.setdefault(c, []).append(
                (str(rdt)[:10], _sf(cl), _sf(amt), _sf(chg))
            )

        flow_td: dict[str, float] = {}
        flow_5d: dict[str, float] = {}
        for sc, rdt, mni in f_rows:
            c = str(sc).strip().zfill(6)
            v = _sf(mni)
            flow_5d[c] = flow_5d.get(c, 0.0) + v
            if str(rdt)[:10] == td:
                flow_td[c] = v

        cands: list[dict[str, Any]] = []
        for sc, bars in bars_by_code.items():
            if not bars or bars[-1][0] != td or len(bars) < 15:
                continue
            _, cl, amt, chg = bars[-1]
            if amt < 2e8 or not (0.0 <= chg <= 6.5):
                continue
            mni = flow_td.get(sc, 0.0)
            cf5 = flow_5d.get(sc, 0.0)
            if mni <= 0 or cf5 <= 0:
                continue
            closes = [b[1] for b in bars]
            ma5 = sum(closes[-5:]) / 5.0
            ma20_win = closes[-20:]
            ma20 = sum(ma20_win) / len(ma20_win)
            if cl <= ma5 or cl <= ma20:
                continue
            if len(closes) >= 12 and closes[-12] > 0:
                ret10_prev = (closes[-2] / closes[-12] - 1.0) * 100.0
                if not (-5.0 <= ret10_prev <= 12.0):
                    continue
            amt5_sum = sum(b[2] for b in bars[-5:])
            cf5_ratio = (cf5 / amt5_sum * 100.0) if amt5_sum > 0 else 0.0
            inflow_ratio = (mni / amt * 100.0) if amt > 0 else 0.0
            cands.append({
                "stock_code": sc,
                "stock_name": meta[sc]["stock_name"],
                "industry": meta[sc]["industry"],
                "prev_close": round(cl, 2),
                "prev_change_pct": round(chg, 2),
                "prev_amount_yi": round(amt / 1e8, 2),
                "net_inflow_yi": round(mni / 1e8, 2),
                "cf5_yi": round(cf5 / 1e8, 2),
                "_score": cf5_ratio * 0.6 + inflow_ratio * 0.4,
            })

        cands.sort(key=lambda x: (-x["_score"], -x["cf5_yi"]))
        cleaned = [{k: v for k, v in x.items() if k != "_score"} for x in cands[: max(limit, 8)]]
        with _CACHE_LOCK:
            if len(_WATCH_BASE_CACHE) > 24:
                _WATCH_BASE_CACHE.clear()
            _WATCH_BASE_CACHE[key] = (now_m, cleaned)
        return [dict(x) for x in cleaned[:limit]]
    except Exception as exc:
        _LOG.debug("flow-backed radar watch lookup skipped: %s", type(exc).__name__)
        return []


def build_live_intraday_pulse(
    engine: Engine,
    *,
    close_trade_date: str,
    mainline_radar: Mapping[str, Any] | None = None,
    decision: Mapping[str, Any] | None = None,
    current_engine: Engine | None = None,
    include_watch_candidates: bool = True,
    today: str | None = None,
) -> dict[str, Any]:
    """Build real-time intraday market pulse when today's live session is newer than ``close_trade_date``."""
    close_td = str(close_trade_date or "").strip()[:10]
    today_td = str(today or datetime.now(_CN_TZ).strftime("%Y-%m-%d")).strip()[:10]
    inactive: dict[str, Any] = {"active": False, "close_trade_date": close_td}
    if close_td and today_td <= close_td:
        return inactive

    try:
        with engine.connect() as conn:
            obs = conn.execute(
                text(
                    "SELECT trade_date, observed_at, source_snapshot_at, session_minute, "
                    "observed_count, positive_breadth_pct, median_return_pct, "
                    "equal_weight_return_pct, total_amount, market_json, sector_json, benchmark_json "
                    "FROM sm_intraday_alert_observation "
                    "WHERE trade_date = :td "
                    "ORDER BY session_minute DESC, observed_at DESC LIMIT 1"
                ),
                {"td": today_td},
            ).mappings().first()
            if not obs:
                return inactive
            live_td = str(obs["trade_date"])[:10]
            bounds = conn.execute(
                text(
                    "SELECT MIN(positive_breadth_pct) AS min_up, MAX(positive_breadth_pct) AS max_up, "
                    "MIN(median_return_pct) AS min_med "
                    "FROM sm_intraday_alert_observation "
                    "WHERE trade_date = :ltd AND session_minute >= 5"
                ),
                {"ltd": live_td},
            ).mappings().first()
    except Exception as exc:
        _LOG.debug("build_live_intraday_pulse observation read skipped: %s", type(exc).__name__)
        return inactive

    session_min = int(obs.get("session_minute") or 0)
    observed_at = str(obs.get("observed_at") or obs.get("source_snapshot_at") or "")[:19]
    up_pct = round(_sf(obs.get("positive_breadth_pct")), 1)
    med_pct = round(_sf(obs.get("median_return_pct")), 2)
    ew_pct = round(_sf(obs.get("equal_weight_return_pct")), 2)
    live_amt_yi = round(_sf(obs.get("total_amount")) / 1e8, 1)
    est_amt_yi = estimate_full_day_amount_yi(live_amt_yi, session_min)
    prev_amt_yi = _prev_day_total_amount_yi(engine, close_td)
    amt_vs_prev_pct = (
        round((est_amt_yi / prev_amt_yi - 1.0) * 100.0, 1)
        if (est_amt_yi and prev_amt_yi and prev_amt_yi > 0)
        else None
    )

    min_up_pct = round(_sf((bounds or {}).get("min_up"), up_pct), 1)
    max_up_pct = round(_sf((bounds or {}).get("max_up"), up_pct), 1)
    rebound_from_low_pct = round(max(0.0, up_pct - min_up_pct), 1)

    # Core live indices from benchmark_json
    bench_doc = _parse_json(obs.get("benchmark_json"))
    by_code = bench_doc.get("by_code") if isinstance(bench_doc.get("by_code"), dict) else {}
    benchmarks: list[dict[str, Any]] = []
    for code, fallback_name in _BENCH_ORDER:
        b = by_code.get(code)
        if isinstance(b, dict) and b.get("change_pct") is not None:
            benchmarks.append({
                "code": code,
                "name": str(b.get("instrument_name") or fallback_name),
                "price": round(_sf(b.get("price")), 2),
                "change_pct": round(_sf(b.get("change_pct")), 2),
            })

    # Live sector rankings from sector_json
    sec_doc = _parse_json(obs.get("sector_json"))
    raw_secs = [s for s in (sec_doc.get("items") or []) if isinstance(s, dict) and s.get("name")]
    raw_secs.sort(key=lambda s: _sf(s.get("equal_weight_return_pct")), reverse=True)
    sector_by_name: dict[str, dict[str, Any]] = {}
    formatted_secs: list[dict[str, Any]] = []
    for rank_idx, s in enumerate(raw_secs, start=1):
        nm = str(s.get("name") or s.get("industry_name") or "").strip()
        if not nm:
            continue
        item = {
            "rank": rank_idx,
            "name": nm,
            "return_pct": round(_sf(s.get("equal_weight_return_pct")), 2),
            "median_pct": round(_sf(s.get("median_return_pct")), 2),
            "breadth_pct": round(_sf(s.get("positive_breadth_pct")), 1),
            "amount_yi": round(_sf(s.get("amount")) / 1e8, 1),
        }
        formatted_secs.append(item)
        sector_by_name[nm] = item

    # Match yesterday's mainline_radar sectors & leader quotes against live tape
    radar = mainline_radar if isinstance(mainline_radar, Mapping) else {}
    radar_sectors_live: list[dict[str, Any]] = []
    ignited_industries: list[str] = []
    for sec in (radar.get("sectors") or []):
        if not isinstance(sec, Mapping):
            continue
        ind = str(sec.get("industry") or "").strip()
        if not ind:
            continue
        live_s = sector_by_name.get(ind)
        l_ret = live_s["return_pct"] if live_s else None
        l_med = live_s["median_pct"] if live_s else None
        l_up = live_s["breadth_pct"] if live_s else None
        l_rank = live_s["rank"] if live_s else None
        ignited = bool(
            live_s is not None
            and l_ret is not None and l_ret >= 1.5
            and l_up is not None and l_up >= 70.0
            and l_rank is not None and l_rank <= 5
        )
        if ignited:
            ignited_industries.append(ind)
        radar_sectors_live.append({
            "industry": ind,
            "core_count": int(sec.get("core_count") or 0),
            "sample_names": list(sec.get("sample_names") or []),
            "live_return_pct": l_ret,
            "live_median_pct": l_med,
            "live_breadth_pct": l_up,
            "live_rank": l_rank,
            "ignited": ignited,
        })

    # Collect leader stock codes from hot_clusters + flow-backed watch candidates
    leader_codes: list[str] = []
    for hc in (radar.get("hot_clusters") or []):
        if isinstance(hc, Mapping):
            for ld in (hc.get("leaders") or []):
                if isinstance(ld, Mapping) and ld.get("stock_code"):
                    leader_codes.append(str(ld["stock_code"]).zfill(6))

    watch_candidates: list[dict[str, Any]] = []
    broad_reversal_live = bool(
        up_pct >= 58.0
        and med_pct >= 0.35
        and (
            (session_min >= 30 and rebound_from_low_pct >= 15.0)
            or (amt_vs_prev_pct is not None and amt_vs_prev_pct >= 8.0)
        )
    )
    watch_industries = list(ignited_industries)
    if not watch_industries and broad_reversal_live:
        watch_industries = [
            s["name"]
            for s in formatted_secs[:2]
            if s.get("name") and float(s.get("return_pct") or 0.0) >= 1.0
        ]
    if include_watch_candidates and watch_industries and close_td:
        watch_candidates = _load_flow_backed_mainboard_candidates(
            engine, close_td, watch_industries, limit=5
        )
        leader_codes.extend(c["stock_code"] for c in watch_candidates)

    q_eng = current_engine or engine
    live_qmap = _load_live_quotes_map(q_eng, leader_codes, live_td)

    # Enrich watch candidates with live quotes + anti-chase status
    enriched_watch: list[dict[str, Any]] = []
    for c in watch_candidates:
        lq = live_qmap.get(c["stock_code"])
        l_chg = lq["live_change_pct"] if lq else None
        l_px = lq["live_price"] if lq else c["prev_close"]
        if l_chg is None:
            w_status, w_tag = "NO_LIVE", "待实时价"
        elif l_chg >= 7.0:
            w_status, w_tag = "OVERHEATED", "🔴 已大涨≥7%禁追"
        elif l_chg < -2.0:
            w_status, w_tag = "WEAK", "🟡 逆板块走弱跳过"
        else:
            w_status, w_tag = "WATCH_READY", "🟢 未涨停·看分时承接"
        enriched_watch.append({
            **c,
            "live_price": l_px,
            "live_change_pct": l_chg,
            "watch_status": w_status,
            "watch_tag": w_tag,
        })

    # Summarize live performance of yesterday's hot_clusters leaders
    radar_leader_quotes = {
        sc: {"live_price": q["live_price"], "live_change_pct": q["live_change_pct"]}
        for sc, q in live_qmap.items()
    }
    cluster_live_up = 0
    cluster_live_total = 0
    for hc in (radar.get("hot_clusters") or []):
        if not isinstance(hc, Mapping):
            continue
        for ld in (hc.get("leaders") or []):
            if not isinstance(ld, Mapping):
                continue
            sc = str(ld.get("stock_code") or "").zfill(6)
            if sc in live_qmap:
                cluster_live_total += 1
                if live_qmap[sc]["live_change_pct"] > 0:
                    cluster_live_up += 1

    # Classify live intraday regime vs yesterday's plan
    plan_status = str((decision or {}).get("status") or "").upper()
    plan_is_cash = plan_status != "TRADE"
    vol_expanding = amt_vs_prev_pct is not None and amt_vs_prev_pct >= 8.0
    v_rebound = session_min >= 30 and rebound_from_low_pct >= 15.0

    ignited_txt = "、".join(
        f"{s['industry']}({s['live_return_pct']:+.2f}%/{s['live_breadth_pct']:.0f}%红)"
        for s in radar_sectors_live if s["ignited"]
    )
    vol_txt = (
        f"预估全天 {est_amt_yi / 10000:.2f}万亿（较昨 {amt_vs_prev_pct:+.0f}%）"
        if (est_amt_yi and amt_vs_prev_pct is not None)
        else (f"实时成交 {live_amt_yi:.0f}亿" if live_amt_yi > 0 else "")
    )

    if up_pct >= 58.0 and med_pct >= 0.35 and (v_rebound or vol_expanding or ignited_industries):
        regime_code = "INTRADAY_REVERSAL"
        tone = "bull"
        diverged = plan_is_cash
        regime_label = (
            "🔥 盘中放量反转（已偏离昨日空仓结论）"
            if plan_is_cash
            else "🔥 盘中强势放量延续"
        )
        parts = [f"实时红盘 {up_pct:.1f}%（中位数 {med_pct:+.2f}%）"]
        if v_rebound:
            parts.append(f"较早盘低点 {min_up_pct:.1f}% 反弹 +{rebound_from_low_pct:.1f}%")
        if vol_txt:
            parts.append(vol_txt)
        if ignited_txt:
            parts.append(f"昨日雷达领涨：{ignited_txt}")
        headline = "；".join(parts)
        action_hint = (
            "昨日空仓依据已在盘中反转：勿盲追已涨停前排，可重点观察已点火雷达板块内“5日主力净流入且未大涨”的主板承接，小仓试错、严格防守。"
            if plan_is_cash
            else "盘面共振走强，按原计划执行并注意分批锁盈，不追高已偏离品种。"
        )
    elif ignited_industries:
        regime_code = "RADAR_IGNITION"
        tone = "warning"
        diverged = plan_is_cash
        regime_label = "⚡ 昨日雷达主线盘中独立点火"
        headline = f"大盘暂震荡（红盘 {up_pct:.1f}%），但昨日雷达点名的 {ignited_txt} 逆势领涨，资金高度聚焦主线"
        action_hint = "大盘尚未全面放量，主线呈结构性领涨；仅盯雷达主线内未涨停的主力净流入主板回踩，严禁追高连板。"
    elif up_pct <= 28.0 and med_pct <= -0.8:
        regime_code = "INTRADAY_WEAK_SELLOFF"
        tone = "danger"
        diverged = not plan_is_cash
        regime_label = "⚠️ 盘中普跌走弱（防守优先）"
        headline = f"实时红盘仅 {up_pct:.1f}%（中位数 {med_pct:+.2f}%），{vol_txt or '承接偏弱'}，管住手控回撤"
        action_hint = "盘面普跌弱承接：停止新开仓，已有实盘持仓严格按止损/5日线防守。"
    elif up_pct >= 58.0 and med_pct >= 0.35:
        regime_code = "INTRADAY_STRONG"
        tone = "safe"
        diverged = plan_is_cash
        regime_label = "☀️ 盘中普涨修复"
        headline = f"实时红盘 {up_pct:.1f}%（中位数 {med_pct:+.2f}%），{vol_txt or '成交平稳'}，情绪明显好于昨日收盘"
        action_hint = "盘面普涨但未显著放量：切忌追高，仅围绕领涨主线观察回踩机会。"
    else:
        regime_code = "INTRADAY_CHOPPY"
        tone = "neutral"
        diverged = False
        regime_label = "🫧 盘中震荡分化（维持昨日判断）"
        headline = f"实时红盘 {up_pct:.1f}%（中位数 {med_pct:+.2f}%），{vol_txt or '量能平稳'}，暂无全面反转信号"
        action_hint = "盘面仍属震荡轮动：维持昨日空仓/既定纪律，耐心等待放量或主线确认。"

    return {
        "active": True,
        "trade_date": live_td,
        "close_trade_date": close_td,
        "observed_at": observed_at,
        "session_minute": session_min,
        "regime_code": regime_code,
        "regime_label": regime_label,
        "tone": tone,
        "diverged_from_plan": diverged,
        "plan_was_cash": plan_is_cash,
        "headline": headline,
        "action_hint": action_hint,
        "metrics": {
            "up_pct": up_pct,
            "median_pct": med_pct,
            "equal_weight_pct": ew_pct,
            "min_up_pct": min_up_pct,
            "max_up_pct": max_up_pct,
            "rebound_from_low_pct": rebound_from_low_pct,
            "live_amount_yi": live_amt_yi,
            "est_full_day_amount_yi": est_amt_yi,
            "prev_day_amount_yi": prev_amt_yi,
            "amount_vs_prev_pct": amt_vs_prev_pct,
        },
        "benchmarks": benchmarks,
        "top_sectors": formatted_secs[:5],
        "bottom_sectors": list(reversed(formatted_secs[-3:])) if len(formatted_secs) >= 3 else [],
        "radar_live": {
            "sectors": radar_sectors_live,
            "ignited_industries": ignited_industries,
            "leader_quotes": radar_leader_quotes,
            "cluster_live_up": cluster_live_up,
            "cluster_live_total": cluster_live_total,
        },
        "watch_candidates": enriched_watch,
        "watch_disclaimer": "盘中观察参考（昨日5日主力净流入主板，已过滤ST/高估值偏离）：不入固定模拟盘自动买单，严禁追买涨幅≥7%品种。",
    }


def apply_live_quotes_to_radar(
    mainline_radar: Mapping[str, Any] | None,
    pulse: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Return a shallow-cloned ``mainline_radar`` annotated with live intraday quotes & sector moves."""
    if not isinstance(mainline_radar, Mapping):
        return {}
    out = dict(mainline_radar)
    if not isinstance(pulse, Mapping) or not pulse.get("active"):
        return out
    rl = pulse.get("radar_live") if isinstance(pulse.get("radar_live"), Mapping) else {}
    sec_map = {
        str(s.get("industry") or ""): s
        for s in (rl.get("sectors") or [])
        if isinstance(s, Mapping)
    }
    qmap = rl.get("leader_quotes") if isinstance(rl.get("leader_quotes"), Mapping) else {}

    if isinstance(out.get("sectors"), list):
        new_secs = []
        for s in out["sectors"]:
            if not isinstance(s, Mapping):
                continue
            sc = dict(s)
            ls = sec_map.get(str(sc.get("industry") or ""))
            if ls:
                sc["live_return_pct"] = ls.get("live_return_pct")
                sc["live_breadth_pct"] = ls.get("live_breadth_pct")
                sc["live_rank"] = ls.get("live_rank")
                sc["ignited"] = bool(ls.get("ignited"))
            new_secs.append(sc)
        out["sectors"] = new_secs

    if isinstance(out.get("hot_clusters"), list):
        new_hcs = []
        for hc in out["hot_clusters"]:
            if not isinstance(hc, Mapping):
                continue
            hcc = dict(hc)
            new_lds = []
            for ld in (hcc.get("leaders") or []):
                if not isinstance(ld, Mapping):
                    continue
                ldc = dict(ld)
                code = str(ldc.get("stock_code") or "").zfill(6)
                lq = qmap.get(code)
                if isinstance(lq, Mapping):
                    ldc["live_price"] = lq.get("live_price")
                    ldc["live_change_pct"] = lq.get("live_change_pct")
                new_lds.append(ldc)
            hcc["leaders"] = new_lds
            new_hcs.append(hcc)
        out["hot_clusters"] = new_hcs
    return out
