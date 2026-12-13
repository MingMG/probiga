# -*- coding: utf-8 -*-
"""Calibrated chart-pattern and theme-relay screeners.

Both scanners are strictly read-only research tools that operate on historical
as-of K-line/flow facts (`trade_date <= requested_date`) without lookahead and
never authorize automated orders.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
import logging
import re
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

LOGGER = logging.getLogger(__name__)
_A_SHARE_RE = re.compile(r"^(?:00|30|60|68|92)[0-9]{4}$")


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        num = float(value)
        return num if num == num else default
    except (TypeError, ValueError):
        return default


def _limit_up_threshold(code: str) -> float:
    if code.startswith(("30", "68")):
        return 19.6
    if code.startswith("92"):
        return 29.5
    return 9.6


def _is_st_name(name: str) -> bool:
    norm = str(name or "").lower().replace(" ", "")
    return "st" in norm or "退" in str(name or "")


def _recent_trade_dates(engine: Engine, as_of_date: str, count: int) -> list[str]:
    requested = str(as_of_date or "").strip()[:10]
    with engine.connect() as conn:
        # Fast path: 000001 index dates (tiny table, instant).
        try:
            where = "AND trade_date <= :d" if requested else ""
            params = {"d": requested, "lim": count} if requested else {"lim": count}
            rows = conn.execute(
                text(
                    f"SELECT trade_date FROM sm_index_kline "
                    f"WHERE index_code = '000001' {where} "
                    f"ORDER BY trade_date DESC LIMIT :lim"
                ),
                params,
            ).fetchall()
            dates = [str(r[0])[:10] for r in rows if r and r[0]]
            if len(dates) >= count:
                return dates
        except Exception:
            pass

        # Fallback (e.g. SQLite tests or index table empty): walk sm_stock_kline via bounded window.
        dates = []
        cursor = requested
        for _ in range(count):
            if cursor:
                row = conn.execute(
                    text(
                        "SELECT trade_date FROM sm_stock_kline "
                        "WHERE k_type = 1 AND adjust_type = 0 AND trade_date <= :d "
                        "ORDER BY trade_date DESC LIMIT 1"
                    ),
                    {"d": cursor},
                ).first()
            else:
                row = conn.execute(
                    text(
                        "SELECT trade_date FROM sm_stock_kline "
                        "WHERE k_type = 1 AND adjust_type = 0 "
                        "ORDER BY trade_date DESC LIMIT 1"
                    )
                ).first()
            if not row or not row[0]:
                break
            found = str(row[0])[:10]
            dates.append(found)
            cursor = (date.fromisoformat(found) - timedelta(days=1)).isoformat()
        return dates


def _sql_in(prefix: str, values: list[str]) -> tuple[str, dict[str, Any]]:
    placeholders = []
    params: dict[str, Any] = {}
    for idx, val in enumerate(values):
        key = f"{prefix}_{idx}"
        placeholders.append(f":{key}")
        params[key] = val
    return ",".join(placeholders), params


def _load_short_names(engine: Engine) -> dict[str, str]:
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("SELECT stock_code, short_name FROM si_all_code")).mappings().all()
        return {
            str(r["stock_code"]).strip().zfill(6): str(r["short_name"] or "").strip()
            for r in rows
            if r.get("stock_code")
        }
    except Exception:
        return {}


_NOISE_CONCEPT_EXACT = frozenset({
    "融资融券", "转融券标的", "深股通", "沪股通", "国企改革", "央企国企改革", "地方国资改革",
    "专精特新", "一带一路", "西部大开发", "人民币贬值受益", "粤港澳大湾区", "长三角一体化",
    "京津冀一体化", "雄安新区", "成渝特区", "东北振兴", "新疆振兴", "海南自贸区", "上海国企改革",
    "深圳国企改革", "同花顺漂亮100", "富时罗素概念", "富时罗素概念股", "标普道琼斯A股",
    "MSCI概念", "证金持股", "汇金持股", "证金汇金", "高股息精选", "破净股", "低价股",
    "百元股", "中字头股票", "股权转让", "并购重组", "回购增持再贷款概念", "增持回购",
    "参股券商", "参股银行", "参股保险", "参股新三板", "创投", "举牌", "定增", "ST板块",
    "昨日涨停", "昨日连板", "昨日首板", "昨日触板", "次新股", "注册制次新股", "高送转",
    "分拆上市意愿", "债转股", "可转债标的", "养老金持股", "社保重仓", "基金重仓", "机构重仓",
})

_NOISE_CONCEPT_SUBSTRINGS = (
    "融资融券", "转融券", "深股通", "沪股通", "预增", "预盈", "季报", "中报", "年报",
    "昨日", "连板", "涨停", "跌停", "首板", "触板", "重仓", "持股", "漂亮100", "MSCI",
    "富时罗素", "标普道琼斯", "国企改革", "国资改革", "专精特新", "大湾区", "自贸区",
    "一带一路", "西部大开发", "人民币贬值", "破净", "高股息", "次新", "高送转", "退市", "ST",
)


def _is_noise_concept_name(name: str) -> bool:
    clean = str(name or "").strip()
    if not clean or clean in _NOISE_CONCEPT_EXACT:
        return True
    return any(tok in clean for tok in _NOISE_CONCEPT_SUBSTRINGS)


def _load_ths_concept_map(
    engine: Engine,
    *,
    max_members: int = 850,
    min_members: int = 5,
) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """Load non-noise THS concept memberships (concept -> codes, code -> concepts)."""
    concept_to_codes: dict[str, set[str]] = defaultdict(set)
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT c.name AS concept_name, m.stock_code "
                    "FROM si_concept_code_ths c "
                    "JOIN si_concept_constituent_ths m ON m.query_key = c.index_code"
                )
            ).mappings().all()
            for r in rows:
                cname = str(r.get("concept_name") or "").strip()
                code = str(r.get("stock_code") or "").strip().zfill(6)
                if cname and _A_SHARE_RE.fullmatch(code) and not _is_noise_concept_name(cname):
                    concept_to_codes[cname].add(code)
    except Exception:
        concept_to_codes.clear()

    if not concept_to_codes:
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT name AS concept_name, stock_code "
                        "FROM si_stock_concept_map "
                        "WHERE source = 'ths'"
                    )
                ).mappings().all()
                for r in rows:
                    cname = str(r.get("concept_name") or "").strip()
                    code = str(r.get("stock_code") or "").strip().zfill(6)
                    if cname and _A_SHARE_RE.fullmatch(code) and not _is_noise_concept_name(cname):
                        concept_to_codes[cname].add(code)
        except Exception:
            return {}, {}

    filtered_c2s: dict[str, set[str]] = {}
    code_to_concepts: dict[str, set[str]] = defaultdict(set)
    for cname, codes in concept_to_codes.items():
        if min_members <= len(codes) <= max_members:
            filtered_c2s[cname] = codes
            for code in codes:
                code_to_concepts[code].add(cname)
    return filtered_c2s, dict(code_to_concepts)


def _detect_concept_bursts(
    strong_rows: dict[str, dict[str, Any]],
    concept_to_codes: dict[str, set[str]],
    sw_map: dict[str, str],
    *,
    min_theme_members: int = 3,
    min_theme_amt: float = 30.0e8,
    dedup_overlap: bool = True,
) -> dict[str, dict[str, Any]]:
    """Detect cross-industry THS concept bursts without duplicating single-industry alerts."""
    if not strong_rows or not concept_to_codes:
        return {}
    candidates: list[dict[str, Any]] = []
    for cname, members in concept_to_codes.items():
        hits = [strong_rows[c] for c in members if c in strong_rows]
        if len(hits) < min_theme_members:
            continue
        distinct_inds = {sw_map[h["stock_code"]] for h in hits if sw_map.get(h["stock_code"])}
        if len(distinct_inds) < 2:
            continue
        member_cnt = len(members)
        limit_up_cnt = sum(1 for h in hits if h.get("limit_up_locked"))
        total_amt = sum(_safe_float(h.get("amount")) for h in hits)
        if member_cnt <= 250:
            need_cnt = max(min_theme_members, 4)
            need_amt = min_theme_amt * 1.2
            need_lu = 1
        else:
            need_cnt = 6 if limit_up_cnt >= 4 else 8
            need_amt = min_theme_amt * 1.5
            need_lu = 3
        if len(hits) < need_cnt or total_amt < need_amt or limit_up_cnt < need_lu:
            continue
        candidates.append(
            {
                "theme_name": f"概念·{cname}",
                "concept_name": cname,
                "theme_kind": "concept",
                "member_count": member_cnt,
                "distinct_industry_count": len(distinct_inds),
                "limit_up_count": limit_up_cnt,
                "strong_count": len(hits),
                "total_amt": total_amt,
                "hit_codes": {h["stock_code"] for h in hits},
                "hits": hits,
            }
        )

    candidates.sort(
        key=lambda x: (
            x["limit_up_count"],
            round(x["strong_count"] / max(x["member_count"], 50), 4),
            x["strong_count"],
            x["total_amt"],
        ),
        reverse=True,
    )
    accepted: dict[str, dict[str, Any]] = {}
    accepted_code_sets: list[set[str]] = []
    for cand in candidates:
        if dedup_overlap:
            cset = cand["hit_codes"]
            if any(len(cset & prev) / max(1, len(cset)) >= 0.70 for prev in accepted_code_sets):
                continue
        accepted[cand["theme_name"]] = cand
        accepted_code_sets.append(cand["hit_codes"])
    return accepted


def _load_sw_l2_map(engine: Engine) -> dict[str, str]:
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT stock_code, industry_name FROM si_industry_sw "
                    "WHERE industry_type = '申万二级'"
                )
            ).mappings().all()
        return {
            str(r["stock_code"]).strip().zfill(6): str(r["industry_name"] or "").strip()
            for r in rows
            if r.get("stock_code") and r.get("industry_name")
        }
    except Exception:
        return {}


def _load_kline_history_chunked(
    engine: Engine,
    codes: list[str],
    start_date: str,
    end_date: str,
    *,
    chunk_size: int = 3,
    max_exec_ms: int = 12000,
) -> dict[str, list[dict[str, Any]]]:
    """Load per-stock daily kline history in small indexed chunks to avoid cold-cache timeouts."""
    by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
    if not codes:
        return by_code
    step = max(1, int(chunk_size))
    with engine.connect() as conn:
        for idx in range(0, len(codes), step):
            batch = codes[idx : idx + step]
            ph, hparams = _sql_in("kh", batch)
            hparams.update({"s": start_date, "e": end_date})
            try:
                rows = conn.execute(
                    text(
                        f"SELECT /*+ MAX_EXECUTION_TIME({int(max_exec_ms)}) "
                        f"INDEX(sm_stock_kline idx_kline_code_type_date) */ "
                        f"stock_code, trade_date, open, high, low, close, volume "
                        f"FROM sm_stock_kline "
                        f"WHERE stock_code IN ({ph}) AND k_type = 1 AND adjust_type = 0 "
                        f"AND trade_date BETWEEN :s AND :e "
                        f"ORDER BY stock_code, trade_date DESC"
                    ),
                    hparams,
                ).mappings().all()
            except Exception as exc:
                LOGGER.warning("kline history chunk %d..%d skipped: %s", idx, idx + len(batch), type(exc).__name__)
                continue
            for row in rows:
                by_code[str(row["stock_code"]).strip().zfill(6)].append(dict(row))
    return by_code


def _load_flow_for_codes(engine: Engine, trade_date: str, codes: list[str]) -> dict[str, float]:
    if not codes or not trade_date:
        return {}
    ph, params = _sql_in("fl", codes)
    params["d"] = trade_date
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT stock_code, main_net_inflow "
                    f"FROM sm_stock_capital_flow_daily "
                    f"WHERE trade_date = :d AND stock_code IN ({ph})"
                ),
                params,
            ).mappings().all()
        return {
            str(r["stock_code"]).strip().zfill(6): _safe_float(r.get("main_net_inflow"))
            for r in rows
        }
    except Exception:
        return {}


def scan_bottom_volume_probe(
    engine: Engine,
    trade_date: str = "",
    *,
    top: int = 100,
    min_prev_change: float = 5.0,
    vol_boost: float = 1.5,
    probe_vol_ratio: float = 1.3,
    min_upper_shadow_pct: float = 2.5,
    exclude_st: bool = True,
) -> dict[str, Any]:
    """Scan for: bearish low base -> T-1 volume multi-MA breakout -> T0 massive-volume upper-shadow probe."""
    requested = str(trade_date or "").strip()[:10]
    dates = _recent_trade_dates(engine, requested, 2)
    if len(dates) < 2:
        return {
            "mode": "bottom_volume_probe",
            "requested_date": requested,
            "data_date": dates[0] if dates else "",
            "date": dates[0] if dates else "",
            "freshness": "unavailable",
            "data": [],
            "total": 0,
            "note": "日线数据不足两个交易日",
        }
    d0, d1 = dates[0], dates[1]
    freshness = "exact" if (not requested or d0 == requested) else "fallback"

    with engine.connect() as conn:
        k0_rows = conn.execute(
            text(
                "SELECT stock_code, open, high, low, close, change_pct, volume, amount, turnover_ratio "
                "FROM sm_stock_kline WHERE trade_date = :d0 AND k_type = 1 AND adjust_type = 0"
            ),
            {"d0": d0},
        ).mappings().all()
        k1_rows = conn.execute(
            text(
                "SELECT stock_code, open, high, low, close, change_pct, volume, amount "
                "FROM sm_stock_kline WHERE trade_date = :d1 AND k_type = 1 AND adjust_type = 0"
            ),
            {"d1": d1},
        ).mappings().all()

    names = _load_short_names(engine)
    k1_map = {str(r["stock_code"]).strip().zfill(6): r for r in k1_rows}
    pre: list[tuple[str, str, dict[str, Any], dict[str, Any]]] = []

    for r0 in k0_rows:
        code = str(r0["stock_code"] or "").strip().zfill(6)
        if not _A_SHARE_RE.fullmatch(code):
            continue
        name = names.get(code) or code
        if exclude_st and _is_st_name(name):
            continue
        r1 = k1_map.get(code)
        if not r1:
            continue
        o1, c1 = _safe_float(r1["open"]), _safe_float(r1["close"])
        chg1, v1 = _safe_float(r1["change_pct"]), _safe_float(r1["volume"])
        o0, h0, l0, c0 = (
            _safe_float(r0["open"]),
            _safe_float(r0["high"]),
            _safe_float(r0["low"]),
            _safe_float(r0["close"]),
        )
        v0 = _safe_float(r0["volume"])
        if c1 <= 0 or c0 <= 0 or v1 <= 0 or v0 <= 0:
            continue
        if chg1 < min_prev_change or c1 <= o1:
            continue
        if v0 < v1 * probe_vol_ratio:
            continue
        upper0 = h0 - max(o0, c0)
        body0 = abs(c0 - o0)
        if upper0 / c0 < (min_upper_shadow_pct / 100.0):
            continue
        if upper0 < max(body0 * 0.8, c0 * 0.015):
            continue
        if c0 < (o1 + c1) / 2.0:
            continue
        pre.append((code, name, dict(r0), dict(r1)))

    if not pre:
        return {
            "mode": "bottom_volume_probe",
            "requested_date": requested or d0,
            "data_date": d0,
            "date": d0,
            "prev_date": d1,
            "freshness": freshness,
            "data": [],
            "total": 0,
        }

    pre.sort(key=lambda x: _safe_float(x[2].get("amount")), reverse=True)
    pre = pre[:30]
    codes = [x[0] for x in pre]
    start_date = (date.fromisoformat(d0) - timedelta(days=190)).isoformat()
    by_code = _load_kline_history_chunked(engine, codes, start_date, d0, chunk_size=3, max_exec_ms=12000)

    flow_map = _load_flow_for_codes(engine, d0, codes)
    sw_map = _load_sw_l2_map(engine)
    matched: list[dict[str, Any]] = []

    for code, name, r0, r1 in pre:
        bars = by_code.get(code) or []
        if len(bars) < 62:
            continue
        closes = [_safe_float(x["close"]) for x in bars]
        lows = [_safe_float(x["low"]) for x in bars]
        vols = [_safe_float(x["volume"]) for x in bars]

        ma5_1 = sum(closes[1:6]) / 5.0
        ma10_1 = sum(closes[1:11]) / 10.0
        ma20_1 = sum(closes[1:21]) / 20.0
        ma30_1 = sum(closes[1:31]) / 30.0
        ma60_1 = sum(closes[1:61]) / 60.0
        ma20_2 = sum(closes[2:22]) / 20.0
        ma60_2 = sum(closes[2:62]) / 60.0
        ma120_0 = sum(closes[0:120]) / 120.0 if len(closes) >= 120 else None

        low_15 = min(lows[1:min(16, len(lows))])
        low_60 = min(lows[1:min(61, len(lows))])
        if low_60 <= 0 or low_15 > low_60 * 1.06:
            continue

        depressed = (ma20_2 <= ma60_2 * 1.03) and (closes[2] <= ma60_2 * 1.04)
        if ma120_0 is not None:
            depressed = depressed and (ma60_2 <= ma120_0 * 1.05)
        if not depressed:
            continue

        o1, c1 = _safe_float(r1["open"]), _safe_float(r1["close"])
        if c1 < ma5_1 or c1 < ma10_1 or c1 < ma20_1:
            continue
        anchor_low = min(o1, closes[2])
        crossed_mas = [
            label
            for label, mval in (
                ("MA5", ma5_1),
                ("MA10", ma10_1),
                ("MA20", ma20_1),
                ("MA30", ma30_1),
                ("MA60", ma60_1),
            )
            if c1 >= mval and anchor_low <= mval * 1.015
        ]
        if len(crossed_mas) < 2:
            continue

        prior_vols = vols[2:22]
        avg_v20 = sum(prior_vols) / len(prior_vols) if prior_vols else 0.0
        prev_vol_ratio = (vols[1] / avg_v20) if avg_v20 > 0 else 0.0
        if prev_vol_ratio < vol_boost:
            continue

        o0, h0, c0 = _safe_float(r0["open"]), _safe_float(r0["high"]), _safe_float(r0["close"])
        t0_vs_t1_vol = vols[0] / vols[1] if vols[1] > 0 else 0.0
        upper_shadow_pct = (h0 - max(o0, c0)) / c0 * 100.0
        gap_pct = (o0 / c1 - 1.0) * 100.0
        near_ma120 = ma120_0 is not None and h0 >= ma120_0 * 0.94
        probe_stage = "顶半年线试盘" if near_ma120 else "放量长上影分歧"
        breakout_mid = round((o1 + c1) / 2.0, 2)
        confirm_low = breakout_mid
        confirm_high = round(c1, 2)
        invalidation_price = round(o1 + (c1 - o1) * 0.4, 2)

        pattern_summary = (
            f"{probe_stage}：昨+{_safe_float(r1['change_pct']):.1f}%({prev_vol_ratio:.1f}倍量穿{len(crossed_mas)}线)，"
            f"今跳空{gap_pct:+.1f}%/再爆{t0_vs_t1_vol:.1f}倍量/上影{upper_shadow_pct:.1f}%；"
            f"次日看回踩 {confirm_low:.2f}~{confirm_high:.2f} 缩量企稳或反包，破 {invalidation_price:.2f} 放弃"
        )
        matched.append(
            {
                "stock_code": code,
                "short_name": name,
                "stock_name": name,
                "industry_name": sw_map.get(code, ""),
                "close": round(c0, 2),
                "price": round(c0, 2),
                "change_pct": round(_safe_float(r0["change_pct"]), 2),
                "turnover_ratio": round(_safe_float(r0.get("turnover_ratio")), 2) if r0.get("turnover_ratio") is not None else None,
                "amount": round(_safe_float(r0.get("amount")), 2),
                "main_net_inflow": flow_map.get(code),
                "vol_ratio": round(t0_vs_t1_vol, 2),
                "prev_change_pct": round(_safe_float(r1["change_pct"]), 2),
                "prev_vol_ratio": round(prev_vol_ratio, 2),
                "upper_shadow_pct": round(upper_shadow_pct, 2),
                "gap_pct": round(gap_pct, 2),
                "crossed_ma_count": len(crossed_mas),
                "crossed_mas": crossed_mas,
                "ma120": round(ma120_0, 2) if ma120_0 is not None else None,
                "near_ma120": near_ma120,
                "low_15d": round(low_15, 2),
                "probe_stage": probe_stage,
                "confirm_zone": f"{confirm_low:.2f}~{confirm_high:.2f}",
                "invalidation_price": invalidation_price,
                "pattern_summary": pattern_summary,
                "pattern_hit": True,
                "data_date": d0,
            }
        )

    matched.sort(
        key=lambda x: (
            1 if x["near_ma120"] else 0,
            1 if x["crossed_ma_count"] >= 3 else 0,
            1 if x["gap_pct"] > 0 else 0,
            round(x["vol_ratio"] * x["prev_vol_ratio"], 2),
            x["amount"],
        ),
        reverse=True,
    )
    matched = matched[: max(1, int(top))]
    return {
        "mode": "bottom_volume_probe",
        "requested_date": requested or d0,
        "data_date": d0,
        "date": d0,
        "prev_date": d1,
        "freshness": freshness,
        "data": matched,
        "total": len(matched),
    }


def scan_theme_ignition_relay(
    engine: Engine,
    trade_date: str = "",
    *,
    top: int = 100,
    min_theme_members: int = 3,
    min_theme_amount_yi: float = 30.0,
    min_stock_amount_yi: float = 5.0,
    exclude_st: bool = True,
) -> dict[str, Any]:
    """Detect Day-1 theme ignition bursts and Day-2/3 pullback-relay opportunities."""
    requested = str(trade_date or "").strip()[:10]
    dates = _recent_trade_dates(engine, requested, 3)
    if len(dates) < 3:
        return {
            "mode": "theme_ignition_relay",
            "requested_date": requested,
            "data_date": dates[0] if dates else "",
            "date": dates[0] if dates else "",
            "freshness": "unavailable",
            "themes": {"day1_ignited": [], "prev_active": []},
            "data": [],
            "total": 0,
            "note": "日线数据不足三个交易日",
        }
    d0, d1, d2 = dates[0], dates[1], dates[2]
    freshness = "exact" if (not requested or d0 == requested) else "fallback"

    with engine.connect() as conn:
        k3 = conn.execute(
            text(
                "SELECT trade_date, stock_code, open, high, low, close, change_pct, amount, turnover_ratio "
                "FROM sm_stock_kline "
                "WHERE trade_date IN (:d0, :d1, :d2) AND k_type = 1 AND adjust_type = 0"
            ),
            {"d0": d0, "d1": d1, "d2": d2},
        ).mappings().all()
        f0 = conn.execute(
            text(
                "SELECT stock_code, main_net_inflow FROM sm_stock_capital_flow_daily WHERE trade_date = :d0"
            ),
            {"d0": d0},
        ).mappings().all()

    names = _load_short_names(engine)
    sw_map = _load_sw_l2_map(engine)
    concept_to_codes, code_to_concepts = _load_ths_concept_map(engine)
    flow_map = {str(r["stock_code"]).strip().zfill(6): _safe_float(r.get("main_net_inflow")) for r in f0}
    by_day: dict[str, dict[str, dict[str, Any]]] = {d0: {}, d1: {}, d2: {}}
    for row in k3:
        td = str(row["trade_date"])[:10]
        code = str(row["stock_code"] or "").strip().zfill(6)
        if td in by_day and _A_SHARE_RE.fullmatch(code):
            by_day[td][code] = dict(row)

    min_stock_amt = min_stock_amount_yi * 1e8
    min_theme_amt = min_theme_amount_yi * 1e8

    def detect_bursts(day: str, *, dedup_concepts: bool = True) -> dict[str, list[tuple[str, float, float]]]:
        grouped: dict[str, list[tuple[str, float, float]]] = defaultdict(list)
        strong_rows: dict[str, dict[str, Any]] = {}
        for code, r in by_day[day].items():
            name = names.get(code) or code
            if exclude_st and _is_st_name(name):
                continue
            chg = _safe_float(r.get("change_pct"))
            amt = _safe_float(r.get("amount"))
            if chg >= 5.0 and amt >= min_stock_amt:
                ind = sw_map.get(code)
                if ind:
                    grouped[ind].append((code, chg, amt))
                c_px = _safe_float(r.get("close"))
                h_px = _safe_float(r.get("high"))
                strong_rows[code] = {
                    "stock_code": code,
                    "change_pct": chg,
                    "amount": amt,
                    "limit_up_locked": chg >= _limit_up_threshold(code) and (h_px <= 0 or abs(h_px - c_px) <= 0.01),
                }
        bursts: dict[str, list[tuple[str, float, float]]] = {
            ind: vals
            for ind, vals in grouped.items()
            if len(vals) >= min_theme_members and sum(v[2] for v in vals) >= min_theme_amt
        }
        concept_bursts = _detect_concept_bursts(
            strong_rows,
            concept_to_codes,
            sw_map,
            min_theme_members=min_theme_members,
            min_theme_amt=min_theme_amt,
            dedup_overlap=dedup_concepts,
        )
        for tname, cinfo in concept_bursts.items():
            bursts[tname] = [(h["stock_code"], h["change_pct"], h["amount"]) for h in cinfo["hits"]]
        return bursts

    ign_today = detect_bursts(d0, dedup_concepts=True)
    ign_prev: dict[str, dict[str, Any]] = {}
    for prev_day in (d1, d2):
        for ind, vals in detect_bursts(prev_day, dedup_concepts=False).items():
            total_amt = sum(v[2] for v in vals)
            existing = ign_prev.get(ind)
            if not existing or len(vals) > existing["strong_count"]:
                ign_prev[ind] = {
                    "theme_name": ind,
                    "theme_kind": "concept" if ind.startswith("概念·") else "industry",
                    "ignite_date": prev_day,
                    "strong_count": len(vals),
                    "total_amount_yi": round(total_amt / 1e8, 1),
                }

    day1_themes = [
        {
            "theme_name": ind,
            "theme_kind": "concept" if ind.startswith("概念·") else "industry",
            "ignite_date": d0,
            "strong_count": len(vals),
            "total_amount_yi": round(sum(v[2] for v in vals) / 1e8, 1),
            "is_continuing": ind in ign_prev,
        }
        for ind, vals in sorted(ign_today.items(), key=lambda kv: (-len(kv[1]), -sum(v[2] for v in kv[1])))
    ]
    prev_themes = sorted(ign_prev.values(), key=lambda x: (-x["strong_count"], -x["total_amount_yi"]))

    candidates: dict[str, dict[str, Any]] = {}

    # 1) Day 2/3 pullback-relay candidates inside recently ignited hot themes (first priority!)
    for code, r0 in by_day[d0].items():
        ind = sw_map.get(code)
        matched_theme = ind if (ind and ind in ign_prev) else None
        if matched_theme is None and code_to_concepts:
            c_matches = [
                f"概念·{cname}"
                for cname in code_to_concepts.get(code, ())
                if f"概念·{cname}" in ign_prev
            ]
            if c_matches:
                matched_theme = max(
                    c_matches,
                    key=lambda t: (ign_prev[t]["strong_count"], ign_prev[t]["total_amount_yi"]),
                )
        if not matched_theme:
            continue
        name = names.get(code) or code
        if exclude_st and _is_st_name(name):
            continue
        r1 = by_day[d1].get(code)
        r2 = by_day[d2].get(code)
        strong_ref = None
        for rp in (r1, r2):
            if rp and _safe_float(rp.get("change_pct")) >= 5.0 and _safe_float(rp.get("amount")) >= min_stock_amt:
                strong_ref = rp
                break
        if strong_ref is None:
            continue
        chg0 = _safe_float(r0.get("change_pct"))
        amt0 = _safe_float(r0.get("amount"))
        c0 = _safe_float(r0.get("close"))
        h0 = _safe_float(r0.get("high"))
        if amt0 < min_stock_amt or c0 <= 0:
            continue
        limit_locked = chg0 >= _limit_up_threshold(code) and abs(h0 - c0) <= 0.01
        if limit_locked or not (-5.5 <= chg0 <= 6.5):
            continue
        ref_mid = (_safe_float(strong_ref.get("open")) + _safe_float(strong_ref.get("close"))) / 2.0
        if ref_mid > 0 and c0 < ref_mid * 0.96:
            continue
        tinfo = ign_prev[matched_theme]
        flow0 = flow_map.get(code, 0.0)
        invalidation = round(max(ref_mid * 0.97, c0 * 0.94), 2)
        confirm_low = round(min(c0, max(ref_mid, c0 * 0.985)), 2)
        confirm_high = round(c0 * 1.015, 2)
        candidates[code] = {
            "stock_code": code,
            "short_name": name,
            "stock_name": name,
            "industry_name": ind or matched_theme,
            "theme_name": matched_theme,
            "theme_role": "次日分歧接力",
            "theme_ignite_date": tinfo["ignite_date"],
            "theme_strong_count": tinfo["strong_count"],
            "theme_total_amount_yi": tinfo["total_amount_yi"],
            "close": round(c0, 2),
            "price": round(c0, 2),
            "change_pct": round(chg0, 2),
            "turnover_ratio": round(_safe_float(r0.get("turnover_ratio")), 2) if r0.get("turnover_ratio") is not None else None,
            "amount": round(amt0, 2),
            "main_net_inflow": flow0,
            "limit_up_locked": False,
            "confirm_zone": f"{confirm_low:.2f}~{confirm_high:.2f}",
            "invalidation_price": invalidation,
            "pattern_summary": (
                f"【次日分歧接力·{matched_theme}】{tinfo['ignite_date']}主线爆发({tinfo['strong_count']}只大涨/{tinfo['total_amount_yi']}亿)，"
                f"今分歧换手{chg0:+.1f}%/成交{amt0/1e8:.1f}亿；关注承接区 {confirm_low:.2f}~{confirm_high:.2f}，破 {invalidation:.2f} 防守"
            ),
            "pattern_hit": True,
            "data_date": d0,
            "_priority": 2,
        }

    # 2) Day-1 theme ignition leaders (so Day 1 bursts are caught immediately!)
    for tinfo in day1_themes[:6]:
        ind = tinfo["theme_name"]
        for code, chg0, amt0 in sorted(ign_today[ind], key=lambda x: (-flow_map.get(x[0], 0.0), -x[2]))[:6]:
            if code in candidates:
                continue
            r0 = by_day[d0][code]
            name = names.get(code) or code
            c0 = _safe_float(r0.get("close"))
            o0 = _safe_float(r0.get("open"))
            h0 = _safe_float(r0.get("high"))
            limit_locked = chg0 >= _limit_up_threshold(code) and abs(h0 - c0) <= 0.01
            mid0 = round((o0 + c0) / 2.0, 2) if o0 > 0 else round(c0 * 0.96, 2)
            flow0 = flow_map.get(code, 0.0)
            candidates[code] = {
                "stock_code": code,
                "short_name": name,
                "stock_name": name,
                "industry_name": sw_map.get(code) or ind,
                "theme_name": ind,
                "theme_role": "首日主线发酵（次日盯分歧）" if limit_locked else "首日主线发酵",
                "theme_ignite_date": d0,
                "theme_strong_count": tinfo["strong_count"],
                "theme_total_amount_yi": tinfo["total_amount_yi"],
                "close": round(c0, 2),
                "price": round(c0, 2),
                "change_pct": round(chg0, 2),
                "turnover_ratio": round(_safe_float(r0.get("turnover_ratio")), 2) if r0.get("turnover_ratio") is not None else None,
                "amount": round(amt0, 2),
                "main_net_inflow": flow0,
                "limit_up_locked": limit_locked,
                "confirm_zone": f"{mid0:.2f}~{c0:.2f}",
                "invalidation_price": round(mid0 * 0.97, 2),
                "pattern_summary": (
                    f"【首日发酵·{ind}】今日{tinfo['strong_count']}只放量大涨({tinfo['total_amount_yi']}亿)，"
                    f"个股{chg0:+.1f}%/成交{amt0/1e8:.1f}亿{'（已封板，明日看分歧回踩）' if limit_locked else '（未封死）'}"
                ),
                "pattern_hit": True,
                "data_date": d0,
                "_priority": 1,
            }

    ranked = sorted(
        candidates.values(),
        key=lambda x: (
            x["_priority"],
            1 if (x.get("main_net_inflow") or 0) > 0 else 0,
            x["amount"],
        ),
        reverse=True,
    )
    for item in ranked:
        item.pop("_priority", None)
    ranked = ranked[: max(1, int(top))]
    return {
        "mode": "theme_ignition_relay",
        "requested_date": requested or d0,
        "data_date": d0,
        "date": d0,
        "prev_dates": [d1, d2],
        "freshness": freshness,
        "themes": {
            "day1_ignited": day1_themes[:8],
            "prev_active": prev_themes[:8],
        },
        "data": ranked,
        "total": len(ranked),
    }
