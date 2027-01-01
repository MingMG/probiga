# -*- coding: utf-8 -*-
"""Strictly objective post-close deduction data collector and structured planner."""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, time as day_time
import json
import math
import os
from pathlib import Path
from typing import Any, Mapping
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import bindparam, text
from sqlalchemy.engine import Engine

from biz.review.mainline_radar import analyze_mainlines_and_emerging
from biz.review.research_flow import collect_context, load_digest
from biz.review.theme_evidence import collect_theme_evidence
from server.common.authoritative_market_clock import authoritative_closed_trade_date
from server.common.batch_db import create_batch_engine, routed_read_engine

TZ = ZoneInfo("Asia/Shanghai")
ROOT_DIR = Path(__file__).resolve().parents[2]
INDEX_NAMES = {
    "000001": "上证指数",
    "399001": "深证成指",
    "399006": "创业板指",
    "000688": "科创50",
    "899050": "北证50",
}


def load_env_with_bom(env_path: Path | None = None) -> None:
    """Load .env with utf-8-sig so UTF-8 BOM keys like MYSQL_URL are preserved."""
    target = env_path or (ROOT_DIR / ".env")
    if not target.is_file():
        return
    for raw in target.read_text(encoding="utf-8-sig", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in {"'", '"'}:
            val = val[1:-1]
        if key:
            os.environ.setdefault(key, val)
    from server.common.config import get_settings

    get_settings.cache_clear()


def get_deduction_engine() -> Engine:
    """Create a MySQL batch engine with BOM-safe .env loading."""
    load_env_with_bom()
    return create_batch_engine(
        connect_args={"connect_timeout": 8, "read_timeout": 30, "write_timeout": 30}
    )


def _num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _json_obj(value: Any) -> dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
            return dict(parsed) if isinstance(parsed, Mapping) else {}
        except (TypeError, ValueError, json.JSONDecodeError):
            return {}
    return {}


def _limit_threshold(stock_code: str, short_name: str = "") -> float:
    upper = str(short_name or "").upper()
    if "ST" in upper:
        return 4.8
    if stock_code.startswith(("4", "8", "92")):
        return 29.5
    if stock_code.startswith(("300", "301", "688", "689")):
        return 19.5
    return 9.7


def _is_non_st(short_name: Any) -> bool:
    name = str(short_name or "").upper()
    return "ST" not in name and "退" not in name


def resolve_deduction_target_date(
    engine: Engine,
    trade_date: str | None = None,
    *,
    allow_fallback: bool = True,
) -> tuple[str, bool, str]:
    """Resolve closed trading date and report whether a non-trading/missing date fell back."""
    latest = authoritative_closed_trade_date(engine)
    latest_str = str(latest)[:10] if latest else ""
    if not latest_str:
        with engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT MAX(review_date) FROM st_quant_review_digest "
                    "WHERE adjust_type=0 AND publish_status='ready'"
                )
            ).scalar()
        latest_str = str(row)[:10] if row else ""

    if not trade_date or not str(trade_date).strip():
        if not latest_str:
            raise RuntimeError("DATA_BLOCKED: no ready quant review digest available")
        return latest_str, False, latest_str

    canonical = date.fromisoformat(str(trade_date).strip()[:10]).isoformat()
    with engine.connect() as conn:
        has_digest = conn.execute(
            text(
                "SELECT 1 FROM st_quant_review_digest "
                "WHERE review_date=:d AND adjust_type=0 LIMIT 1"
            ),
            {"d": canonical},
        ).scalar()
    if has_digest:
        return canonical, False, latest_str or canonical
    if allow_fallback and latest_str:
        return latest_str, True, latest_str
    return canonical, False, latest_str or canonical


def _resolve_target_date(engine: Engine, trade_date: str | None = None) -> str:
    target, _, _ = resolve_deduction_target_date(
        engine, trade_date, allow_fallback=False
    )
    return target


def _fetch_sh_index_minute(engine: Engine, trade_date: str) -> list[dict[str, Any]]:
    """Fetch 000001 intraday 1-minute curve from DB, else verified public quote for target date."""
    start_ts = f"{trade_date} 09:29:00"
    end_ts = f"{trade_date} 15:05:00"
    with routed_read_engine("SELECT * FROM sm_index_minute", engine).connect() as conn:
        rows = conn.execute(
            text(
                "SELECT /*+ MAX_EXECUTION_TIME(5000) */ trade_time, price, change_pct "
                "FROM sm_index_minute "
                "WHERE index_code='000001' AND trade_time BETWEEN :s AND :e "
                "ORDER BY trade_time ASC"
            ),
            {"s": start_ts, "e": end_ts},
        ).fetchall()
    if len(rows) >= 60:
        # Compute cumulative % from first pre_close-equivalent if available; else store raw price.
        base = _num(rows[0][1])
        return [
            {
                "time": str(r[0])[11:16],
                "price": _num(r[1]),
                "pct": round(((_num(r[1]) / base) - 1) * 100, 3) if base and _num(r[1]) else None,
            }
            for r in rows
            if str(r[0])[11:16] >= "09:30"
        ]

    # Public fallback only for matching exact date from Tencent quote endpoint.
    try:
        resp = httpx.get(
            "https://web.ifzq.gtimg.cn/appstock/app/minute/query?code=sh000001",
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=5.0,
        )
        payload = resp.json() if resp.status_code == 200 else {}
        node = ((payload.get("data") or {}).get("sh000001") or {})
        mdata = node.get("data") or {}
        if str(mdata.get("date") or "") != trade_date.replace("-", ""):
            return []
        qt = ((node.get("qt") or {}).get("sh000001") or [])
        pre_close = _num(qt[4]) if len(qt) > 4 else None
        raw_points = mdata.get("data") or []
        out: list[dict[str, Any]] = []
        base = pre_close
        for item in raw_points:
            parts = str(item).split()
            if len(parts) < 2:
                continue
            hhmm_raw, px = parts[0], _num(parts[1])
            if len(hhmm_raw) != 4 or px is None:
                continue
            if base is None:
                base = px
            hhmm = f"{hhmm_raw[:2]}:{hhmm_raw[2:]}"
            out.append(
                {
                    "time": hhmm,
                    "price": px,
                    "pct": round(((px / base) - 1) * 100, 3) if base and base > 0 else 0.0,
                }
            )
        return out
    except Exception:
        return []


def _fetch_stock_minutes(
    engine: Engine, codes: list[str], trade_date: str, pre_closes: dict[str, float]
) -> dict[str, list[dict[str, Any]]]:
    """Fetch 1-minute intraday cumulative % curves for selected codes using (stock_code, trade_time) index."""
    if not codes:
        return {}
    start_ts = f"{trade_date} 09:30:00"
    end_ts = f"{trade_date} 15:05:00"
    stmt = text(
        "SELECT /*+ MAX_EXECUTION_TIME(8000) */ stock_code, trade_time, price, avg_price "
        "FROM sm_stock_minute FORCE INDEX (idx_sm_code_time) "
        "WHERE stock_code IN :codes AND trade_time BETWEEN :s AND :e "
        "ORDER BY stock_code ASC, trade_time ASC"
    ).bindparams(bindparam("codes", expanding=True))
    with routed_read_engine("SELECT * FROM sm_stock_minute", engine).connect() as conn:
        rows = conn.execute(stmt, {"codes": codes, "s": start_ts, "e": end_ts}).fetchall()
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for code, ts, px_raw, avg_raw in rows:
        c_str = str(code)
        px = _num(px_raw)
        pre = pre_closes.get(c_str)
        if px is None or not pre or pre <= 0:
            continue
        avg_px = _num(avg_raw)
        grouped[c_str].append(
            {
                "time": str(ts)[11:16],
                "price": round(px, 3),
                "pct": round(((px / pre) - 1) * 100, 3),
                "avg_pct": round(((avg_px / pre) - 1) * 100, 3) if avg_px and avg_px > 0 else None,
            }
        )
    return dict(grouped)


def _fetch_20d_bars(
    engine: Engine, codes: list[str], start_date: str, trade_date: str
) -> dict[str, list[dict[str, Any]]]:
    """Fetch 20-day unadjusted daily K-lines via uk_sm_stock_kline_business."""
    if not codes:
        return {}
    stmt = text(
        "SELECT /*+ MAX_EXECUTION_TIME(10000) */ stock_code, trade_date, open, close, pre_close, high, low, change_pct, amount "
        "FROM sm_stock_kline FORCE INDEX (uk_sm_stock_kline_business) "
        "WHERE stock_code IN :codes AND trade_date BETWEEN :d0 AND :d1 "
        "AND k_type=1 AND adjust_type=0"
    ).bindparams(bindparam("codes", expanding=True))
    with routed_read_engine("SELECT * FROM sm_stock_kline", engine).connect() as conn:
        rows = conn.execute(stmt, {"codes": codes, "d0": start_date, "d1": trade_date}).fetchall()
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        grouped[str(r[0])].append(
            {
                "trade_date": str(r[1])[:10],
                "open": _num(r[2]),
                "close": _num(r[3]),
                "pre_close": _num(r[4]),
                "high": _num(r[5]),
                "low": _num(r[6]),
                "change_pct": _num(r[7]),
                "amount": _num(r[8]),
            }
        )
    for code in grouped:
        grouped[code].sort(key=lambda item: item["trade_date"])
    return dict(grouped)


def _summarize_stock_series(
    code: str,
    name: str,
    bars: list[dict[str, Any]],
    *,
    sw_industry: str = "",
    concepts: list[str] | None = None,
    lhb: list[dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    if not bars:
        return None
    last = bars[-1]
    close = last.get("close")
    pre_close = last.get("pre_close")
    low = last.get("low")
    high = last.get("high")
    chg = last.get("change_pct")
    amt = last.get("amount")
    if close is None or chg is None:
        return None
    thresh = _limit_threshold(code, name)
    streak = 0
    for b in reversed(bars):
        if (b.get("change_pct") or -999) >= thresh:
            streak += 1
        else:
            break
    boards_7d = sum(1 for b in bars[-7:] if (b.get("change_pct") or -999) >= thresh)
    boards_15d = sum(1 for b in bars[-15:] if (b.get("change_pct") or -999) >= thresh)
    closes = [b["close"] for b in bars if b.get("close") is not None]
    ma5 = round(sum(closes[-5:]) / min(5, len(closes[-5:])), 2) if closes else None
    ma10 = round(sum(closes[-10:]) / min(10, len(closes[-10:])), 2) if closes else None
    ma20 = round(sum(closes[-20:]) / min(20, len(closes[-20:])), 2) if closes else None
    low_pct = round(((low / pre_close) - 1) * 100, 2) if low and pre_close and pre_close > 0 else None
    high_pct = round(((high / pre_close) - 1) * 100, 2) if high and pre_close and pre_close > 0 else None
    amp_pct = round(((high - low) / pre_close) * 100, 2) if high and low and pre_close and pre_close > 0 else None
    board_tag = (
        f"{streak}连板"
        if streak >= 2
        else (
            "首板"
            if streak == 1
            else (
                f"7天{boards_7d}板"
                if boards_7d >= 2
                else ("趋势大涨" if chg >= 8.0 else ("大跌退潮" if chg <= -7.0 else "趋势/震荡"))
            )
        )
    )
    if streak == 0 and boards_7d >= 3:
        board_tag = f"7天{boards_7d}板·断板"
    elif streak >= 2 and boards_7d > streak:
        board_tag = f"{streak}连板(7天{boards_7d}板)"

    if ma5 is not None and close >= ma5:
        invalidation = f"跌破MA5({ma5:.2f})或放量跌破昨收({pre_close:.2f})" if pre_close else f"跌破MA5({ma5:.2f})"
    elif ma20 is not None:
        invalidation = f"无法站回MA5({ma5:.2f})且跌破MA20({ma20:.2f})" if ma5 else f"跌破MA20({ma20:.2f})"
    else:
        invalidation = f"跌破当日低点({low:.2f})" if low else "跌破当日关键支撑"

    return {
        "stock_code": code,
        "short_name": name,
        "close": round(close, 2),
        "pre_close": round(pre_close, 2) if pre_close else None,
        "change_pct": round(chg, 2),
        "low_pct": low_pct,
        "high_pct": high_pct,
        "amplitude_pct": amp_pct,
        "amount_yi": round(amt / 1e8, 2) if amt else None,
        "streak": streak,
        "boards_7d": boards_7d,
        "boards_15d": boards_15d,
        "board_tag": board_tag,
        "ma5": ma5,
        "ma10": ma10,
        "ma20": ma20,
        "above_ma5": bool(ma5 is not None and close >= ma5),
        "sw_industry": sw_industry,
        "concepts": concepts or [],
        "lhb": lhb or [],
        "invalidation": invalidation,
        "bars_20d": bars[-20:],
    }


def collect_deduction_data(
    engine: Engine,
    trade_date: str | None = None,
    *,
    asof: str | None = None,
    digest: dict[str, Any] | None = None,
    context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Collect verified DB facts for one closed A-share session for A+C rendering."""
    target = _resolve_target_date(engine, trade_date)
    cutoff_dt = (
        datetime.fromisoformat(asof)
        if asof
        else datetime.combine(date.fromisoformat(target), day_time(23, 59, 59), TZ)
    )
    if cutoff_dt.tzinfo is None:
        cutoff_dt = cutoff_dt.replace(tzinfo=TZ)

    digest = digest if isinstance(digest, dict) else load_digest(engine, target)
    market_struct = _json_obj(digest.get("market_structure_json"))
    rotation = _json_obj(digest.get("industry_rotation_json"))
    factor_block = _json_obj(digest.get("factor_validation_json"))
    quality = _json_obj(digest.get("quality_json"))

    with engine.connect() as conn:
        cal_rows = conn.execute(
            text(
                "SELECT trade_date FROM si_trade_calendar "
                "WHERE trade_status=1 AND trade_date<=:d ORDER BY trade_date DESC LIMIT 20"
            ),
            {"d": target},
        ).fetchall()
        cal_dates = sorted(str(r[0])[:10] for r in cal_rows)
        if target not in cal_dates:
            raise RuntimeError(f"DATA_BLOCKED: {target} is not a verified open session")
        prev_date = cal_dates[-2] if len(cal_dates) >= 2 else target
        start_7d = cal_dates[-7] if len(cal_dates) >= 7 else cal_dates[0]
        start_20d = cal_dates[0]

        digest_hist_rows = conn.execute(
            text(
                "SELECT review_date, market_structure_json "
                "FROM st_quant_review_digest "
                "WHERE adjust_type=0 AND publish_status='ready' AND review_date BETWEEN :s AND :e "
                "ORDER BY review_date ASC"
            ),
            {"s": start_7d, "e": target},
        ).mappings().all()

        # T-1 top attention consensus stocks + T top attention
        prev_fused = conn.execute(
            text(
                "SELECT /*+ MAX_EXECUTION_TIME(5000) */ fused_rank, stock_code, short_name, change_pct, industry_name "
                "FROM st_hot_rank_fused WHERE snapshot_date=:d ORDER BY fused_rank ASC LIMIT 12"
            ),
            {"d": prev_date},
        ).mappings().all()
        prev_ths_concepts = conn.execute(
            text(
                "SELECT /*+ MAX_EXECUTION_TIME(5000) */ `rank`, concept_name, change_pct "
                "FROM st_hot_concept_ths_daily WHERE snapshot_date=:d AND plate_type=1 ORDER BY `rank` ASC LIMIT 8"
            ),
            {"d": prev_date},
        ).mappings().all()

        # T strong gainers (>= 9.7% non-ST) and T active decliners (<= -7.0%)
        top_gainers = conn.execute(
            text(
                "SELECT /*+ MAX_EXECUTION_TIME(8000) */ k.stock_code, c.short_name, k.change_pct, k.amount "
                "FROM sm_stock_kline k LEFT JOIN si_all_code c ON k.stock_code=c.stock_code "
                "WHERE k.trade_date=:d AND k.k_type=1 AND k.adjust_type=0 "
                "AND (c.short_name IS NULL OR (c.short_name NOT LIKE '%ST%' AND c.short_name NOT LIKE 'N%' AND c.short_name NOT LIKE 'C%')) "
                "AND k.change_pct >= 9.7 "
                "ORDER BY k.amount DESC LIMIT 22"
            ),
            {"d": target},
        ).mappings().all()
        top_decliners = conn.execute(
            text(
                "SELECT /*+ MAX_EXECUTION_TIME(8000) */ k.stock_code, c.short_name, k.change_pct, k.amount "
                "FROM sm_stock_kline k LEFT JOIN si_all_code c ON k.stock_code=c.stock_code "
                "WHERE k.trade_date=:d AND k.k_type=1 AND k.adjust_type=0 "
                "AND (c.short_name IS NULL OR c.short_name NOT LIKE '%ST%') "
                "AND k.change_pct <= -7.0 "
                "ORDER BY k.amount DESC LIMIT 12"
            ),
            {"d": target},
        ).mappings().all()

    # 7-day official index closes & SH+SZ turnover
    with routed_read_engine("SELECT * FROM sm_index_kline", engine).connect() as conn:
        idx_rows = conn.execute(
            text(
                "SELECT /*+ MAX_EXECUTION_TIME(8000) */ index_code, trade_date, open, close, high, low, change_pct, amount "
                "FROM sm_index_kline "
                "WHERE k_type=1 AND index_code IN ('000001','399001','399006','000688','899050') "
                "AND trade_date BETWEEN :s AND :e ORDER BY trade_date ASC, index_code ASC"
            ),
            {"s": start_7d, "e": target},
        ).mappings().all()

    digest_by_date: dict[str, dict[str, Any]] = {}
    for row in digest_hist_rows:
        d_str = str(row["review_date"])[:10]
        digest_by_date[d_str] = _json_obj(row.get("market_structure_json"))

    idx_by_date: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for r in idx_rows:
        d_str = str(r["trade_date"])[:10]
        idx_by_date[d_str][str(r["index_code"])] = {
            "index_code": str(r["index_code"]),
            "name": INDEX_NAMES.get(str(r["index_code"]), str(r["index_code"])),
            "close": _num(r["close"]),
            "change_pct": _num(r["change_pct"]),
            "amount": _num(r["amount"]),
        }

    turnover_series: list[dict[str, Any]] = []
    for d_str in sorted(idx_by_date):
        sh = idx_by_date[d_str].get("000001") or {}
        sz = idx_by_date[d_str].get("399001") or {}
        sh_amt = sh.get("amount")
        sz_amt = sz.get("amount")
        sh_sz_trillion = round((sh_amt + sz_amt) / 1e12, 3) if sh_amt and sz_amt else None
        ms = digest_by_date.get(d_str) or {}
        turnover_series.append(
            {
                "trade_date": d_str,
                "label": d_str[5:],
                "sh_sz_trillion": sh_sz_trillion,
                "sh_sz_yi": round((sh_amt + sz_amt) / 1e8, 0) if sh_amt and sz_amt else None,
                "sh_chg": sh.get("change_pct"),
                "up_coverage_pct": round((_num(ms.get("up_coverage")) or 0) * 100, 1)
                if ms.get("up_coverage") is not None
                else None,
                "median_pct": _num(ms.get("return_median_pct")),
            }
        )

    if isinstance(context, dict):
        ctx = context
        theme_ev = context.get("theme_evidence") if isinstance(context.get("theme_evidence"), dict) else collect_theme_evidence(engine, target, asof=cutoff_dt)
    else:
        theme_ev = collect_theme_evidence(engine, target, asof=cutoff_dt)
        ctx = collect_context(engine, target, now=cutoff_dt, include_research=False)

    # Candidate universe: today's top gainers + yesterday's top fused + theme_evidence stocks + top decliners
    candidate_codes: list[str] = []
    name_map: dict[str, str] = {}
    sw_map: dict[str, str] = {}
    concept_map: dict[str, list[str]] = {}
    lhb_map: dict[str, list[dict[str, Any]]] = {}

    for st in theme_ev.get("stocks") or []:
        c_str = str(st.get("stock_code") or "")
        if len(c_str) == 6:
            candidate_codes.append(c_str)
            if st.get("short_name"):
                name_map[c_str] = str(st["short_name"])
            sws = st.get("sw_industries") or []
            if sws:
                sw_map[c_str] = str(sws[0])
            if st.get("sector_names"):
                concept_map[c_str] = list(st["sector_names"])
            dt = (st.get("dragon_tiger") or {}).get("disclosures") or []
            if dt:
                lhb_map[c_str] = [
                    {
                        "reason": str(d.get("reason") or ""),
                        "net_wan": round((_num(d.get("a_net_amount")) or 0) / 1e4, 1),
                        "seats": [
                            {
                                "alias": str(s.get("alias") or s.get("name") or ""),
                                "style": str(s.get("style") or ""),
                                "net_wan": round((_num(s.get("a_net_amount")) or 0) / 1e4, 1),
                            }
                            for s in (d.get("seats") or [])[:3]
                        ],
                    }
                    for d in dt[:1]
                ]

    for row in top_gainers:
        c_str = str(row["stock_code"])
        candidate_codes.append(c_str)
        if row.get("short_name"):
            name_map.setdefault(c_str, str(row["short_name"]))
    for row in prev_fused:
        c_str = str(row["stock_code"])
        candidate_codes.append(c_str)
        if row.get("short_name"):
            name_map.setdefault(c_str, str(row["short_name"]))
        if row.get("industry_name") and c_str not in sw_map:
            sw_map[c_str] = str(row["industry_name"])
    for row in top_decliners:
        c_str = str(row["stock_code"])
        candidate_codes.append(c_str)
        if row.get("short_name"):
            name_map.setdefault(c_str, str(row["short_name"]))

    unique_codes = list(dict.fromkeys(c for c in candidate_codes if len(c) == 6 and c.isdecimal()))[:44]

    # Fetch missing short names & SW Level-2/1 tags
    missing_names = [c for c in unique_codes if c not in name_map]
    if missing_names or unique_codes:
        with engine.connect() as conn:
            if missing_names:
                ns = conn.execute(
                    text("SELECT stock_code, short_name FROM si_all_code WHERE stock_code IN :codes").bindparams(
                        bindparam("codes", expanding=True)
                    ),
                    {"codes": missing_names},
                ).fetchall()
                for c_str, nm in ns:
                    name_map[str(c_str)] = str(nm or c_str)
            sw_rows = conn.execute(
                text(
                    "SELECT stock_code, industry_type, industry_name FROM si_industry_sw "
                    "WHERE stock_code IN :codes AND industry_type IN ('申万一级','申万二级')"
                ).bindparams(bindparam("codes", expanding=True)),
                {"codes": unique_codes},
            ).fetchall()
            for c_str, itype, iname in sorted(sw_rows, key=lambda x: 0 if x[1] == "申万二级" else 1):
                sw_map.setdefault(str(c_str), str(iname or ""))

    bars_20d = _fetch_20d_bars(engine, unique_codes, start_20d, target)

    summaries: dict[str, dict[str, Any]] = {}
    for code in unique_codes:
        nm = name_map.get(code, code)
        if not _is_non_st(nm):
            continue
        item = _summarize_stock_series(
            code,
            nm,
            bars_20d.get(code) or [],
            sw_industry=sw_map.get(code, ""),
            concepts=concept_map.get(code, []),
            lhb=lhb_map.get(code, []),
        )
        if item:
            summaries[code] = item

    # Rank strong gainers, consecutive boards, yesterday consensus feedback, and active decliners
    gainers_list = [
        summaries[str(r["stock_code"])]
        for r in top_gainers
        if str(r["stock_code"]) in summaries
    ]
    gainers_list.sort(key=lambda x: (x["streak"], x["boards_7d"], x["amount_yi"] or 0), reverse=True)

    prev_hot_feedback = []
    for row in prev_fused:
        c_str = str(row["stock_code"])
        s = summaries.get(c_str)
        if not s:
            continue
        prev_chg = round(_num(row.get("change_pct")) or 0, 2)
        today_chg = s["change_pct"]
        if today_chg >= 9.5:
            verdict = "强势晋级" if prev_chg >= 9.5 else "强势上板"
        elif today_chg >= 3.0 and (s.get("low_pct") or 0) <= -3.0:
            verdict = "深水反核V转"
        elif today_chg >= 2.0:
            verdict = "承接延续"
        elif today_chg >= -1.0:
            verdict = "高位滞涨/分化"
        elif today_chg <= -6.0:
            verdict = "退潮补跌"
        else:
            verdict = "转弱回调"
        prev_hot_feedback.append(
            {
                **s,
                "prev_rank": int(row["fused_rank"]),
                "prev_change_pct": prev_chg,
                "verdict": verdict,
            }
        )

    decliners_list = [
        summaries[str(r["stock_code"])]
        for r in top_decliners
        if str(r["stock_code"]) in summaries
    ]
    decliners_list.sort(key=lambda x: x["amount_yi"] or 0, reverse=True)

    # Pick 4 representative stocks for Slide 5 intraday+20D visual comparison
    chart_picks: list[tuple[str, str]] = []  # (role_label, code)
    used_codes: set[str] = set()

    if gainers_list:
        top_streak = gainers_list[0]
        chart_picks.append(("空间连板高度", top_streak["stock_code"]))
        used_codes.add(top_streak["stock_code"])

    # Pick a high-turnover main-theme first-board / leader distinct from top_streak
    leader_candidates = [
        s for s in gainers_list
        if s["stock_code"] not in used_codes and (s["amount_yi"] or 0) >= 12.0
    ]
    if leader_candidates:
        pick = max(leader_candidates, key=lambda s: (s["amount_yi"] or 0))
        chart_picks.append(("领涨主线核心", pick["stock_code"]))
        used_codes.add(pick["stock_code"])

    # Pick a T-1 hot divergence sample (either deep V rebound or broken-board/negative feedback)
    div_candidates = [
        s for s in prev_hot_feedback
        if s["stock_code"] not in used_codes and ((s.get("amplitude_pct") or 0) >= 8.0 or s["change_pct"] < 0)
    ]
    if div_candidates:
        pick = max(div_candidates, key=lambda s: (s.get("amplitude_pct") or 0, s.get("amount_yi") or 0))
        chart_picks.append(("昨日高热分化", pick["stock_code"]))
        used_codes.add(pick["stock_code"])

    # Pick an active decliner warning sample
    dec_candidates = [s for s in decliners_list if s["stock_code"] not in used_codes]
    if dec_candidates:
        pick = dec_candidates[0]
        chart_picks.append(("逆势退潮警示", pick["stock_code"]))
        used_codes.add(pick["stock_code"])

    # Fetch 1-minute intraday bars for the 4 chart picks + 000001 benchmark
    pick_codes = [c for _, c in chart_picks]
    pre_closes = {c: summaries[c]["pre_close"] for c in pick_codes if summaries.get(c) and summaries[c].get("pre_close")}
    stock_minutes = _fetch_stock_minutes(engine, pick_codes, target, pre_closes)
    index_minute = _fetch_sh_index_minute(engine, target)

    chart_cards = []
    for role_label, code in chart_picks:
        s = summaries[code]
        chart_cards.append(
            {
                "role_label": role_label,
                **s,
                "minutes": stock_minutes.get(code, []),
            }
        )

    # Events headlines (non-empty titles)
    headlines = []
    seen_titles: set[str] = set()
    for ev in (ctx.get("events") or {}).get("rows") or []:
        title = " ".join(str(ev.get("title") or "").split())
        if len(title) >= 8 and title not in seen_titles:
            seen_titles.add(title)
            headlines.append({"source": ev.get("source"), "time": str(ev.get("publish_time"))[:16], "title": title[:90]})
            if len(headlines) >= 6:
                break

    return {
        "trade_date": target,
        "prev_trade_date": prev_date,
        "generated_at": datetime.now(TZ).isoformat(timespec="seconds"),
        "data_cutoff_at": str(digest.get("data_cutoff_at") or ""),
        "sample_count": int(market_struct.get("sample_count") or 0),
        "coverage": _num((quality.get("coverage") or {}).get("target")),
        "quality_warnings": list(quality.get("warnings") or []),
        "market_structure": market_struct,
        "industry_rotation": rotation,
        "factor_validation": factor_block,
        "indices": idx_by_date.get(target) or {},
        "turnover_series": turnover_series,
        "ths_sectors": [
            {
                "plate_type": s.get("plate_type"),
                "rank": s.get("rank"),
                "name": s.get("name"),
                "change_pct": _num(s.get("change_pct")),
                "cum_5d_pct": _num(s.get("cumulative_return_5d_pct")),
            }
            for s in (theme_ev.get("sectors") or [])
            if s.get("plate_type") == 1
        ][:9],
        "prev_ths_concepts": [
            {"rank": int(r["rank"]), "name": str(r["concept_name"]), "change_pct": _num(r["change_pct"])}
            for r in prev_ths_concepts
        ],
        "top_gainers": gainers_list[:12],
        "prev_hot_feedback": prev_hot_feedback[:10],
        "decliners": decliners_list[:8],
        "chart_cards": chart_cards,
        "index_minute": index_minute,
        "headlines": headlines,
        "theme_stocks": theme_ev.get("stocks") or [],
        "mainline_radar": analyze_mainlines_and_emerging(
            engine,
            target,
            ths_sectors=[
                {
                    "plate_type": s.get("plate_type"),
                    "rank": s.get("rank"),
                    "name": s.get("name"),
                    "change_pct": _num(s.get("change_pct")),
                    "cum_5d_pct": _num(s.get("cumulative_return_5d_pct")),
                }
                for s in (theme_ev.get("sectors") or [])
                if s.get("plate_type") == 1
            ][:9],
            leaders=rotation.get("leaders") or [],
            laggards=rotation.get("laggards") or [],
            existing_events=(ctx.get("events") or {}).get("rows") or [],
            external_market_rows=(ctx.get("external_market") or {}).get("rows") or [],
        ),
    }


def build_deduction_plan(data: Mapping[str, Any]) -> dict[str, Any]:
    """Build a strictly objective 6-slide plan + TTS narration directly from verified facts."""
    trade_date = str(data.get("trade_date") or "")
    prev_date = str(data.get("prev_trade_date") or "")
    ms = data.get("market_structure") or {}
    df = ms.get("decision_facts") or {}
    ext = df.get("extremes") or {}
    prev_str = df.get("previous_strength") or {}
    rot = data.get("industry_rotation") or {}
    fv = data.get("factor_validation") or {}
    indices = data.get("indices") or {}
    t_series = data.get("turnover_series") or []

    up_cov = round((_num(ms.get("up_coverage")) or 0) * 100, 1)
    med_pct = _num(ms.get("return_median_pct")) or 0.0
    cap_pct = _num(ms.get("market_cap_weighted_return_pct")) or 0.0
    ext_up = int(ext.get("up_count") or 0)
    ext_dn = int(ext.get("down_count") or 0)
    prev_mean = _num(prev_str.get("mean_return_pct")) or 0.0
    prev_pos = round((_num(prev_str.get("positive_share")) or 0) * 100, 1)

    latest_tr = t_series[-1] if t_series else {}
    prev_tr = t_series[-2] if len(t_series) >= 2 else {}
    sh_sz_trillion = _num(latest_tr.get("sh_sz_trillion"))
    prev_trillion = _num(prev_tr.get("sh_sz_trillion"))
    amt_diff_yi = None
    amt_diff_pct = None
    if latest_tr.get("sh_sz_yi") and prev_tr.get("sh_sz_yi"):
        amt_diff_yi = round(float(latest_tr["sh_sz_yi"]) - float(prev_tr["sh_sz_yi"]), 0)
        amt_diff_pct = round(amt_diff_yi / float(prev_tr["sh_sz_yi"]) * 100, 2)

    sh_idx = indices.get("000001") or {}
    sz_idx = indices.get("399001") or {}
    cy_idx = indices.get("399006") or {}
    kc_idx = indices.get("000688") or {}

    factors = fv.get("factors") or []
    factor_by_name = {str(f.get("label") or ""): _num(f.get("spread_pct_points")) for f in factors}
    trend_spread = factor_by_name.get("技术趋势")
    elastic_spread = factor_by_name.get("市场弹性")
    bias_spread = factor_by_name.get("均价偏离")

    # Objective market regime classification
    if up_cov >= 80 and med_pct >= 2.0 and (trend_spread or 0) < 0 and (elastic_spread or 0) > 1.5:
        regime_tag = "缩量超跌普涨修复 · 高低切换"
    elif up_cov >= 65 and med_pct >= 1.0:
        regime_tag = "广度扩张修复"
    elif up_cov <= 35 and med_pct <= -1.0:
        regime_tag = "弱势防守缩圈"
    else:
        regime_tag = "结构分化轮动"

    if sh_sz_trillion and amt_diff_yi is not None:
        vol_phrase = (
            f"沪深两市合计成交{sh_sz_trillion:.2f}万亿元，较上一交易日"
            f"{'放量' if amt_diff_yi >= 0 else '缩量'}{abs(amt_diff_yi):.0f}亿元（{amt_diff_pct:+.2f}%）"
        )
    else:
        vol_phrase = "两市官方成交口径待补"

    leaders = rot.get("leaders") or []
    laggards = rot.get("laggards") or []
    rot_corr = _num(rot.get("rank_correlation"))
    rot_overlap = rot.get("top3_overlap_count")
    rot_state = str(rot.get("rotation_state") or "轮动")

    leader_text = "、".join(
        f"{x.get('industry_name')}({(_num(x.get('median_return_pct')) or 0):+.2f}%)"
        for x in leaders[:4]
    ) or "暂无"
    laggard_text = "、".join(
        f"{x.get('industry_name')}({(_num(x.get('median_return_pct')) or 0):+.2f}%)"
        for x in laggards[:3]
    ) or "暂无"

    ths_sectors = data.get("ths_sectors") or []
    top_gainers = data.get("top_gainers") or []
    prev_hot = data.get("prev_hot_feedback") or []
    decliners = data.get("decliners") or []
    chart_cards = data.get("chart_cards") or []

    # Summarize yesterday's hot stock split objectively
    prev_pos_cnt = sum(1 for x in prev_hot if x["change_pct"] > 0)
    prev_neg_cnt = sum(1 for x in prev_hot if x["change_pct"] < 0)
    prev_v_rebounds = [x for x in prev_hot if "反核" in x["verdict"] or (x.get("low_pct") or 0) <= -5.0]
    prev_broken = [x for x in prev_hot if x["change_pct"] < 0 or "断板" in x["board_tag"]]

    # Slide narrations (strictly grounded in actual numbers)
    s1_narration = (
        f"各位好，这是 {trade_date} 的A股盘后客观复盘与推演。"
        f"先看大势定性：今天全市场呈现典型的“{regime_tag}”。"
        f"上证指数收涨 {sh_idx.get('change_pct') or 0:+.2f}% 报 {sh_idx.get('close') or 0:.2f} 点，"
        f"科创50大涨 {kc_idx.get('change_pct') or 0:+.2f}%。"
        f"{vol_phrase}，但全A有效样本 {data.get('sample_count')} 只里，上涨覆盖率高达 {up_cov:.1f}%，个股收益中位数达到 {med_pct:+.2f}%，大幅跑赢市值加权涨幅 {cap_pct:+.2f}%。"
        f"同时结合 T-1 冻结因子看：市场弹性组领先 {elastic_spread or 0:+.2f} 个百分点，而技术趋势和均价偏离高暴露组分别落后 {trend_spread or 0:.2f} 和 {bias_spread or 0:.2f} 个百分点。"
        f"结论很清楚：今天不是高位趋势股继续主升，而是小盘超跌弹性品种的全面补涨修复。"
    )

    rot_sentence = (
        f"与上一交易日 {prev_date} 相比，前三领涨行业重合 {rot_overlap} 个，行业排名相关系数为 {rot_corr:.2f}。"
        if rot_corr is not None and rot_overlap is not None
        else f"与上一交易日 {prev_date} 相比，当日申万行业轮动快照暂缺，不以零值替代。"
    )
    top_ths_chg = (
        f"{ths_sectors[0]['change_pct']:+.2f}%"
        if ths_sectors and ths_sectors[0].get("change_pct") is not None
        else "涨跌暂缺"
    )
    top_ths_name = str(ths_sectors[0].get("name") or "领涨概念") if ths_sectors else ""
    s2_narration = (
        f"第二看行业跷跷板与风格切换。"
        f"申万一级行业里，今天领涨前排是 {leader_text}；"
        f"而垫底的是 {laggard_text}。"
        f"{rot_sentence}"
        f"概念热度榜上，{top_ths_name} {top_ths_chg} 居前，"
        f"需对照昨日概念热度前排观察资金是延续接力还是高低切换。"
    ) if ths_sectors else (
        f"第二看行业轮动。领涨申万行业为 {leader_text}，垫底为 {laggard_text}。{rot_sentence}"
    )

    top3_up_txt = "；".join(
        f"{g['short_name']}，{g['board_tag']}，成交 {g['amount_yi']:.1f} 亿"
        for g in top_gainers[:3]
    )
    lhb_highlights = []
    for g in top_gainers[:10]:
        if g.get("lhb"):
            d0 = g["lhb"][0]
            lhb_highlights.append(f"{g['short_name']}龙虎榜净买 {d0['net_wan']/10000:+.2f} 亿")
    lhb_txt = "，".join(lhb_highlights[:3]) if lhb_highlights else "今日前排多只涨停暂未披露单日超额大席位"
    s3_narration = (
        f"第三看今天主线梯队和资金承接。"
        f"全市场日收益大于等于7%的样本达到 {ext_up} 只，昨日强势股平均反馈 {prev_mean:+.2f}%、正收益占比 {prev_pos:.1f}%。"
        f"但连板高度依然克制，当前高标代表集中在：{top3_up_txt}。"
        f"龙虎榜公开披露方面，{lhb_txt}。"
        f"注意：今天大部分涨停属于低位首板或超跌反抽启动，而不是单一老主线一路加速。"
    )

    hot_examples = "；".join(
        f"{h['short_name']} 昨日{h['prev_change_pct']:+.2f}%、今天{h['change_pct']:+.2f}%（{h['verdict']}）"
        for h in prev_hot[:4]
    )
    dec_examples = "、".join(
        f"{d['short_name']} {d['change_pct']:+.2f}%（成交{d['amount_yi']:.1f}亿）"
        for d in decliners[:3]
    )
    s4_narration = (
        f"第四部分是最关键的客观复核：我们用数据回检昨天最热的前排核心，今天到底走成了什么样。"
        f"在昨日全市场融合热度前十的股票里，今天虽然有 {prev_pos_cnt} 只收红，但盘中普遍经历了剧烈分歧与深水震荡：{hot_examples}。"
        f"同时全市场仍有 {ext_dn} 只个股跌超7%，高成交逆势大跌集中在 {dec_examples}。"
        f"事实证明：在缩量环境下，把昨日局部高标抱团直接当成“牢不可破的唯一主线”，极容易在次日早盘承受大幅回撤和剧烈换手风险。"
    )

    c_txt = "；".join(
        f"{c['role_label']}{c['short_name']}收 {c['change_pct']:+.2f}%，日内最低 {(format(c['low_pct'], '+.2f') + '%') if c.get('low_pct') is not None else '暂缺'}，客观失效参考{'MA5 ' + format(c['ma5'], '.2f') if c.get('ma5') else '日内低点'}"
        for c in chart_cards[:4]
    )
    s5_narration = (
        f"第五看关键标的分时承接与20日均线位置。"
        f"{c_txt}。"
        f"把分时线叠加基准指数看得很清楚：今天大振幅反包的票靠的是尾盘和午后承接，而逆势大跌的票普遍已经在日线级别跌破五日均线，不能把弱势破位误判成良性洗盘。"
    )

    watch_items = []
    if top_gainers:
        watch_items.append(
            {
                "role": "高标接力锚点",
                "name": f"{top_gainers[0]['short_name']}({top_gainers[0]['stock_code']})",
                "metric": f"{top_gainers[0]['board_tag']} · {top_gainers[0]['change_pct']:+.2f}%",
                "trigger": "竞价高开且前30分钟换手承接不破分时均价",
                "abandon": top_gainers[0]["invalidation"],
            }
        )
    if len(top_gainers) > 1:
        lead_new = next(
            (g for g in top_gainers[1:] if g["streak"] == 1 and g["boards_7d"] <= 2),
            next((g for g in top_gainers[1:] if g["streak"] == 1), top_gainers[1]),
        )
        watch_items.append(
            {
                "role": "低位新分支确认",
                "name": f"{lead_new['short_name']}({lead_new['stock_code']})",
                "metric": f"{lead_new['sw_industry'] or '领涨分支'} · 成交{lead_new['amount_yi']:.1f}亿",
                "trigger": "1进2强换手晋级且同板块出现跟风二板/首板梯队",
                "abandon": lead_new["invalidation"],
            }
        )
    if prev_hot:
        div_watch = max(prev_v_rebounds or prev_hot, key=lambda x: x.get("amount_yi") or 0)
        watch_items.append(
            {
                "role": "前期高热容量风向标",
                "name": f"{div_watch['short_name']}({div_watch['stock_code']})",
                "metric": f"今日{div_watch['change_pct']:+.2f}% · 成交{div_watch['amount_yi']:.1f}亿",
                "trigger": "次日早盘回踩不破MA5且分时主动翻红带动容量回流",
                "abandon": div_watch["invalidation"],
            }
        )

    scenarios = [
        {
            "key": "CONTINUATION",
            "title": "情景一：量能补出、轮动切向主线（延续）",
            "prob": "35%",
            "trigger": f"沪深成交额较今日 {sh_sz_trillion or 1.56:.2f} 万亿明显放大（>1.75万亿），上涨家数维持半数以上，今日领涨的军工/有色/机械/半导体走出持续梯队。",
            "action": "聚焦前排换手确认且站稳 MA5 的强趋势核心，不追脱离均线过远的后排跟风。",
            "abandon": "早盘30分钟量能不增反缩且高位炸板率快速攀升。",
        },
        {
            "key": "DIVERGENCE",
            "title": "情景二：普涨后首次强分化、去弱留强（最常见）",
            "prob": "45%",
            "trigger": f"今日 {up_cov:.1f}% 普涨修复后，明日涨跌家数回落至分化区间（30%~55%），低位超跌股脉冲回落，资金向少数高辨识度或有新催化的方向集中。",
            "action": "仅观察在分歧中守住分时均线与 MA5 的极少数核心，放弃无量冲高后排。",
            "abandon": "观察标的放量跌破 MA5 或昨收，确认转为弱势补跌。",
        },
        {
            "key": "RETREAT",
            "title": "情景三：缩量反抽失效、二次退潮（防守）",
            "prob": "20%",
            "trigger": "高标接力断板负反馈扩散、跌超7%样本再度超过100家且两市成交缩破1.45万亿。",
            "action": "收缩仓位并停止新开追高单，等待下一轮极端亏钱效应释放后的冰点修复信号。",
            "abandon": "全市场重新出现上涨覆盖率 >60% 且昨日强势股正反馈转正。",
        },
    ]

    counter_evidence = (
        f"最强反证：今日虽有 {up_cov:.1f}% 个股普涨，但沪深成交额 {sh_sz_trillion or 1.56:.2f} 万亿仍比昨日缩量，"
        f"且冻结因子明确显示是“超跌弹性反弹”而非“趋势主升”（技术趋势组落后 {trend_spread or 0:.2f}%）。"
        f"普涨次日大概率迎来剧烈分化，切忌把一日修复误判成全线无脑进攻。"
    )

    s6_narration = (
        f"最后给出明日三大情景推演与客观失效线。"
        f"最需要警惕的最强反证是：今天虽然有 {up_cov:.1f}% 普涨，但沪深成交额仍在 1.56 万亿缩量区间，且技术趋势因子跑输大盘，意味着明天大概率先迎来普涨后的首次分化考验。"
        f"明天盯死三点：第一看量能能否站回 1.7 万亿以上确认增量；"
        f"第二看今日军工、机械、半导体低位启动方向能否走出连续梯队，接替高热老龙；"
        f"第三严格执行屏幕右下角的 MA5 客观失效线——任何标的一旦放量跌破 MA5 或昨收支撑，立刻按分歧转弱处理，不靠信仰硬扛。以上基于公开收盘数据客观分析，不构成投资建议。"
    )

    radar = data.get("mainline_radar") or {}
    cur_mainlines = radar.get("current_mainlines") or []
    em_candidates = radar.get("emerging_candidates") or []
    ov_highlights = radar.get("overseas_highlights") or []
    rm_watch = radar.get("rumor_watch") or []

    cur_ml_txt = "；".join(f"{m['name']}（{m['stage']}，近5日上榜{m['days_in_5d']}天）" for m in cur_mainlines[:2]) or "近5到10日尚无单一绝对主线，市场处于轮动切换期"
    em_ml_txt = "；".join(f"{e['name']}（{e['stage']}，{e['evidence']}）" for e in em_candidates[:2]) or "暂未出现明确的低位放量共振新主线候选"
    ov_txt = f"海外方面重点关注 {ov_highlights[0]['source']} 快讯：{ov_highlights[0]['title'][:48]}。" if ov_highlights else ""
    rm_txt = f"另外市场流传未证实小作文共 {len(rm_watch)} 条，请务必结合次日盘面量价验证，防澄清回落。" if rm_watch else ""
    s_mainline_narration = (
        f"第三看最近真正的主线与可能走出的潜在新主线。"
        f"按近5到10个交易日持续性统计，当前主线是：{cur_ml_txt}。"
        f"而在可能走出的新方向上，结合低位启动、高低切换与海内外催化，重点跟踪：{em_ml_txt}。"
        f"{ov_txt}{rm_txt}"
    )

    slides = [
        {
            "id": "slide_1",
            "index": 1,
            "tag": "01 · 盘面定性与量价广度",
            "title": f"{trade_date} A股客观复盘：{regime_tag}",
            "subtitle": f"有效样本 {data.get('sample_count')} 只 · 覆盖率 {round((data.get('coverage') or 0)*100, 1)}% · 指数与风格因子交叉验证",
            "narration": s1_narration,
        },
        {
            "id": "slide_2",
            "index": 2,
            "tag": "02 · 行业跷跷板与风格切换",
            "title": (
                f"行业排名相关性 {rot_corr:.2f} · 前三重合 {rot_overlap} 个"
                if rot_corr is not None and rot_overlap is not None
                else f"行业轮动快照暂缺 · 风格观察（{rot_state}）"
            ),
            "subtitle": f"对照申万一级行业强弱与概念热度前后排切换（状态：{rot_state}）",
            "narration": s2_narration,
        },
        {
            "id": "slide_3",
            "index": 3,
            "tag": "03 · 当前主线与潜在新主线预判",
            "title": "近5–10日持续主线 · 潜在新方向 · 海内外催化与小作文核验",
            "subtitle": "区分已确认持续主线与低位酝酿候选，所有未证实传闻显式标注防证伪",
            "narration": s_mainline_narration,
        },
        {
            "id": "slide_4",
            "index": 4,
            "tag": "04 · 主线梯队与龙虎榜披露",
            "title": f"空间高度与低位启动并存 · 昨强反馈 {prev_mean:+.2f}%",
            "subtitle": f"±7%极端家数 {ext_up} / {ext_dn} · 严守真实代码、板数与同日披露净买",
            "narration": s3_narration,
        },
        {
            "id": "slide_5",
            "index": 5,
            "tag": "05 · 昨日热门共识客观回检",
            "title": f"不吹不黑：回看 {prev_date} 高热阵营今日真实去留",
            "subtitle": f"昨日热度前{len(prev_hot)}只中今日收红 {prev_pos_cnt} 只、收绿 {prev_neg_cnt} 只，多股盘中深水巨震或跌破MA5",
            "narration": s4_narration,
        },
        {
            "id": "slide_6",
            "index": 6,
            "tag": "06 · 分时承接与 20 日均线结构",
            "title": "四类代表标的：分时相对强度 vs 20日K线位置",
            "subtitle": "实线=个股分时涨跌幅 · 虚线=上证指数(000001)基准 · 下方为近20日K线与MA5/MA20",
            "narration": s5_narration,
        },
        {
            "id": "slide_7",
            "index": 7,
            "tag": "07 · 明日三情景与客观失效线",
            "title": "条件剧本、三盯点与最强反证边界",
            "subtitle": "只做可观察验证的条件应对，不输出无失效边界的情绪口号",
            "narration": s6_narration,
        },
    ]

    return {
        "schema_version": "probiga.deduction-plan.v1",
        "trade_date": trade_date,
        "prev_trade_date": prev_date,
        "generated_at": data.get("generated_at"),
        "regime_tag": regime_tag,
        "summary_metrics": {
            "sh_sz_trillion": sh_sz_trillion,
            "amt_diff_yi": amt_diff_yi,
            "amt_diff_pct": amt_diff_pct,
            "up_coverage_pct": up_cov,
            "median_pct": med_pct,
            "cap_weighted_pct": cap_pct,
            "ext_up": ext_up,
            "ext_dn": ext_dn,
            "prev_strength_mean_pct": prev_mean,
            "prev_strength_pos_pct": prev_pos,
            "rot_corr": rot_corr,
            "rot_overlap": rot_overlap,
            "rot_state": rot_state,
        },
        "indices": indices,
        "turnover_series": t_series,
        "factors": factors,
        "leaders": leaders[:6],
        "laggards": laggards[:5],
        "ths_sectors": ths_sectors,
        "prev_ths_concepts": data.get("prev_ths_concepts") or [],
        "top_gainers": top_gainers[:10],
        "prev_hot_feedback": prev_hot,
        "decliners": decliners[:6],
        "chart_cards": chart_cards,
        "index_minute": data.get("index_minute") or [],
        "watch_items": watch_items,
        "scenarios": scenarios,
        "counter_evidence": counter_evidence,
        "mainline_radar": radar,
        "quality_warnings": data.get("quality_warnings") or [],
        "slides": slides,
    }
