# -*- coding: utf-8 -*-
"""Dual-track tactical daily review: holdings 5D diagnosis, mainline ladders,
pre-empted vs true-repair checks, and multi-mode action board.

Design principles:
- Strictly point-in-time (PIT) bounded to ``review_date``; never uses future data
  or fabricates prices, cash balances, or earnings.
- Adaptive to market ecology (trend main-wave, capacity hugging-group, board
  relay, pullback weak-to-strong, event expectation gap, oversold bounce) rather
  than locking the trader into one rigid style.
- Separates "watch" from "trade" and splits sizing across a steady core track
  (heavier, trend/main-wave) and a short-term elastic track (lighter, capped
  risk) using the four-question yardstick: logic×price-volume match, watch,
  trade trigger, and position sizing (amount first, shares second).
- Pure analysis/observation packet; never triggers automated order submission.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta
import logging
import math
import os
from typing import Any, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine

from biz.review.mainline_radar import match_theme_families

logger = logging.getLogger(__name__)

SCHEMA_VERSION = "probiga.tactical-review.v1"
COMPLIANCE_NOTE = (
    "以上为基于已闭市数据的客观复盘与仓位参考，不触发自动下单；"
    "实盘委托须人工核对证券代码、方向、金额/股数及价格后确认执行。"
)

_POST_CLOSE_NEWS_FAMILIES: dict[str, tuple[str, ...]] = {
    "消费电子": ("苹果", "iphone", "消费电子", "果链", "端侧", "穿戴"),
    "电子": ("苹果", "iphone", "消费电子", "芯片", "半导体", "存储", "果链"),
    "自动化设备": ("机器人", "人形机器人", "仿生", "具身", "物理ai", "半马", "松延动力"),
    "机械设备": ("机器人", "人形机器人", "仿生", "具身", "物理ai", "半马", "松延动力", "丝杠", "减速器"),
    "通用设备": ("机器人", "人形机器人", "减速器", "丝杠", "具身", "松延动力"),
    "电网设备": ("800v", "特高压", "电网", "虚拟电厂", "直流供电", "变压器", "六张网"),
    "电力": ("电力", "虚拟电厂", "核电", "华龙一号", "火电", "绿电"),
    "公用事业": ("电力", "虚拟电厂", "核电", "热电", "电网"),
    "电力设备": ("800v", "特高压", "电网", "变压器", "储能", "电源", "六张网", "柔直"),
    "汽车": ("消费税", "二手小汽车", "二手车", "乘用车", "比亚迪", "fsd", "智驾"),
    "乘用车": ("消费税", "二手小汽车", "二手车", "乘用车", "比亚迪"),
    "纺织服饰": ("消费税", "贵重首饰", "珠宝玉石", "首饰"),
    "饰品": ("消费税", "贵重首饰", "珠宝玉石", "首饰"),
    "计算机": ("deepseek", "昇腾", "华为云", "算力", "ai应用", "大模型", "语料"),
    "软件开发": ("deepseek", "昇腾", "华为云", "算力", "ai应用", "大模型"),
    "IT服务": ("deepseek", "昇腾", "华为云", "算力", "ai应用", "大模型"),
    "通信": ("光模块", "cpo", "光通信", "算力", "deepseek", "华为"),
    "半导体": ("半导体", "芯片", "存储", "晶圆", "光刻", "算力芯片"),
    "传媒": ("短剧", "微短剧", "语料", "出版", "影视", "冰雪", "传媒"),
    "影视院线": ("短剧", "微短剧", "影视", "电影", "下架"),
    "出版": ("语料", "出版", "教材", "冰雪", "传媒"),
}

_NEGATIVE_NEWS_WORDS = ("下架", "违规", "整改", "立案", "问询", "处罚", "下调目标价", "下调至", "减持", "预亏", "暴雷", "暂停北美部分工厂")
_DOMESTIC_PRIORITY_WORDS = ("财政部", "发改委", "工信部", "央行", "证监会", "金融监管", "消费税", "苹果", "华为", "人形机器人", "松延动力", "亦庄", "电网", "特高压", "六张网", "微短剧", "deepseek", "昇腾", "算力")
_US_NOISE_WORDS = ("microsoft 365", "stellantis", "片山皋月", "日本财务大臣")


def _num(value: Any, digits: int | None = None) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        val = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(val):
        return None
    return round(val, digits) if digits is not None else val


def _is_mysql(engine: Engine) -> bool:
    return getattr(getattr(engine, "dialect", None), "name", "") == "mysql"


def _hint(engine: Engine, ms: int = 8000) -> str:
    return f"/*+ MAX_EXECUTION_TIME({int(ms)}) */ " if _is_mysql(engine) else ""


def _safe_rows(engine: Engine, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(sql), params or {}).mappings().all()
            return [dict(r) for r in rows]
    except Exception as exc:
        logger.debug("tactical_review query skipped: %s", str(exc)[:180])
        return []


def _in_binds(values: Sequence[str], prefix: str = "c") -> tuple[str, dict[str, Any]]:
    binds = ", ".join(f":{prefix}{i}" for i in range(len(values)))
    params = {f"{prefix}{i}": val for i, val in enumerate(values)}
    return binds, params


def _is_20cm(code: str) -> bool:
    return code.startswith(("30", "68"))


def _is_bse(code: str) -> bool:
    return code.startswith(("4", "8", "9"))


def _is_limit_up(code: str, change_pct: float | None) -> bool:
    if change_pct is None or _is_bse(code):
        return False
    return change_pct >= (19.5 if _is_20cm(code) else 9.7)


def _is_limit_down(code: str, change_pct: float | None) -> bool:
    if change_pct is None or _is_bse(code):
        return False
    return change_pct <= (-19.5 if _is_20cm(code) else -9.7)


def _board_style(o: float | None, h: float | None, l: float | None, c: float | None) -> str:
    if o is None or h is None or l is None or c is None:
        return "换手"
    if abs(o - c) < 0.015 and abs(h - l) < 0.015:
        return "一字"
    if abs(o - h) < 0.015:
        return "T板"
    return "换手"


def _fade_pct(high: float | None, close: float | None, pre_close: float | None) -> float:
    base = pre_close if (pre_close and pre_close > 0) else close
    if high is None or close is None or not base or base <= 0:
        return 0.0
    return round(max(0.0, (high - close) / base * 100.0), 2)


def _body_pct(open_p: float | None, close: float | None) -> float:
    if not open_p or open_p <= 0 or close is None:
        return 0.0
    return round((close - open_p) / open_p * 100.0, 2)


def _fmt_yi(amount_yuan: float | None, signed: bool = False) -> str:
    if amount_yuan is None:
        return "—"
    yi = amount_yuan / 1e8
    if signed:
        return f"{yi:+.2f}亿"
    return f"{yi:.1f}亿" if abs(yi) >= 10 else f"{yi:.2f}亿"


def _fmt_wan(amount_yuan: float | None) -> str:
    if amount_yuan is None:
        return "—"
    return f"{amount_yuan / 1e4:.2f}万"


def _lot_plan_text(target_amount_yuan: float, ref_price: float | None, *, pct_label: str = "") -> str:
    """Format position sizing with amount FIRST and 100-share A-share lots SECOND."""
    if not ref_price or ref_price <= 0 or target_amount_yuan <= 0:
        return f"{pct_label}（待核对价格）" if pct_label else "待核对价格"
    lots = max(1, int(round(target_amount_yuan / (ref_price * 100.0))))
    shares = lots * 100
    actual_yuan = shares * ref_price
    base = f"约 {actual_yuan / 1e4:.2f} 万元（{shares:,} 股）"
    return f"{base}（{pct_label}）" if pct_label else base


def _resolve_account_cash_and_equity(holdings_mv: float) -> tuple[float | None, float, str]:
    """Read optional configured account cash/equity without ever fabricating balances."""
    env_equity = _num(os.environ.get("PROBIGA_ACCOUNT_EQUITY"))
    env_cash = _num(os.environ.get("PROBIGA_ACCOUNT_CASH"))
    if env_cash is not None and env_cash >= 0:
        equity = max(holdings_mv + env_cash, env_equity or 0.0)
        return env_cash, equity, "configured_cash"
    if env_equity is not None and env_equity > holdings_mv:
        return round(env_equity - holdings_mv, 2), env_equity, "configured_equity"
    return None, holdings_mv, "holdings_mv_only"


def _load_previous_trade_date(engine: Engine, review_date: str) -> str | None:
    rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 3000)}trade_date FROM si_trade_calendar "
        "WHERE trade_status = 1 AND trade_date < :d ORDER BY trade_date DESC LIMIT 1",
        {"d": review_date},
    )
    if rows:
        return str(rows[0].get("trade_date") or "")[:10] or None
    rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 3000)}MAX(trade_date) AS d FROM sm_stock_snapshot WHERE trade_date < :d",
        {"d": review_date},
    )
    return str((rows[0] if rows else {}).get("d") or "")[:10] or None


def _load_day_snapshots(engine: Engine, review_date: str) -> list[dict[str, Any]]:
    rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 8000)}"
        "stock_code, short_name, open, high, low, close, pre_close, change_pct, "
        "change_3d, change_5d, change_10d, volume, amount, turnover_ratio, "
        "main_net_inflow, max_net_inflow, lg_net_inflow, industry "
        "FROM sm_stock_snapshot WHERE trade_date = :d",
        {"d": review_date},
    )
    cleaned: list[dict[str, Any]] = []
    for r in rows:
        code = str(r.get("stock_code") or "").strip().zfill(6)
        close = _num(r.get("close"), 3)
        if not code or close is None or close <= 0:
            continue
        o = _num(r.get("open"), 3)
        h = _num(r.get("high"), 3)
        l = _num(r.get("low"), 3)
        pc = _num(r.get("pre_close"), 3)
        chg = _num(r.get("change_pct"), 2)
        amt = _num(r.get("amount"), 2) or 0.0
        cleaned.append(
            {
                "stock_code": code,
                "short_name": str(r.get("short_name") or code).strip(),
                "open": o,
                "high": h,
                "low": l,
                "close": close,
                "pre_close": pc,
                "change_pct": chg,
                "change_3d": _num(r.get("change_3d"), 2),
                "change_5d": _num(r.get("change_5d"), 2),
                "change_10d": _num(r.get("change_10d"), 2),
                "volume": _num(r.get("volume"), 2) or 0.0,
                "amount": amt,
                "turnover_ratio": _num(r.get("turnover_ratio"), 2),
                "main_net_inflow": _num(r.get("main_net_inflow"), 2),
                "max_net_inflow": _num(r.get("max_net_inflow"), 2),
                "lg_net_inflow": _num(r.get("lg_net_inflow"), 2),
                "industry": str(r.get("industry") or "").strip(),
                "fade_pct": _fade_pct(h, close, pc),
                "body_pct": _body_pct(o, close),
                "limit_up": _is_limit_up(code, chg),
                "limit_down": _is_limit_down(code, chg),
                "board_style": _board_style(o, h, l, close),
            }
        )
    return cleaned


def _load_prev_total_amount(engine: Engine, prev_date: str | None, digest: Mapping[str, Any] | None) -> float | None:
    if isinstance(digest, Mapping):
        ms = digest.get("market_structure_json") or {}
        df = ms.get("decision_facts") if isinstance(ms, Mapping) else {}
        to = df.get("turnover") if isinstance(df, Mapping) else {}
        prev_val = _num((to or {}).get("prev_total_amount") or (to or {}).get("previous_total_amount"))
        if prev_val and prev_val > 0:
            return prev_val
    if not prev_date:
        return None
    # Fast path (~40ms): sum Shanghai + Shenzhen composite index daily turnover.
    idx_rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 3000)}SUM(amount) AS total_amt FROM sm_index_kline "
        "WHERE trade_date = :d AND k_type = 1 AND index_code IN ('000001', '399001')",
        {"d": prev_date},
    )
    idx_amt = _num((idx_rows[0] if idx_rows else {}).get("total_amt"))
    if idx_amt and idx_amt > 1e11:
        return idx_amt
    rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 5000)}SUM(amount) AS total_amt FROM sm_stock_snapshot WHERE trade_date = :d",
        {"d": prev_date},
    )
    return _num((rows[0] if rows else {}).get("total_amt"))


def _load_kline_metrics(
    engine: Engine,
    codes: Sequence[str],
    review_date: str,
    *,
    calendar_days: int = 190,
    chunk_size: int = 2,
    max_exec_ms: int = 15000,
) -> dict[str, dict[str, Any]]:
    """Batch-fetch bounded daily klines via indexed chunks for MA & high/low structure."""
    clean = list(dict.fromkeys(str(c).strip().zfill(6) for c in codes if c))
    if not clean:
        return {}
    start_dt = (date.fromisoformat(review_date) - timedelta(days=calendar_days)).isoformat()
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    hint_sql = (
        f"/*+ MAX_EXECUTION_TIME({int(max_exec_ms)}) INDEX(sm_stock_kline idx_kline_code_type_date) */ "
        if _is_mysql(engine)
        else ""
    )
    step = max(1, int(chunk_size))
    for idx in range(0, len(clean), step):
        chunk = clean[idx : idx + step]
        binds, params = _in_binds(chunk, "k")
        params.update({"s": start_dt, "e": review_date})
        rows = _safe_rows(
            engine,
            f"SELECT {hint_sql}stock_code, trade_date, open, high, low, close, volume "
            f"FROM sm_stock_kline "
            f"WHERE stock_code IN ({binds}) AND k_type = 1 AND adjust_type = 0 "
            "AND trade_date BETWEEN :s AND :e "
            "ORDER BY stock_code ASC, trade_date DESC",
            params,
        )
        for r in rows:
            code = str(r.get("stock_code") or "").strip().zfill(6)
            if len(grouped[code]) < 125:
                grouped[code].append(r)

    metrics: dict[str, dict[str, Any]] = {}
    for code, rows in grouped.items():
        if not rows:
            continue
        closes = [_num(r.get("close"), 3) for r in rows]
        closes = [c for c in closes if c is not None and c > 0]
        highs = [_num(r.get("high"), 3) for r in rows if _num(r.get("high")) is not None]
        lows = [_num(r.get("low"), 3) for r in rows if _num(r.get("low")) is not None]
        vols = [_num(r.get("volume"), 2) for r in rows if _num(r.get("volume")) is not None]
        if not closes:
            continue

        def _ma(n: int) -> float | None:
            return round(sum(closes[:n]) / n, 2) if len(closes) >= n else None

        hi20 = max(highs[:20]) if highs[:20] else None
        lo20 = min(lows[:20]) if lows[:20] else None
        hi60 = max(highs[:60]) if highs[:60] else None
        lo60 = min(lows[:60]) if lows[:60] else None
        latest_c = closes[0]
        dist_hi60 = round((hi60 - latest_c) / latest_c * 100.0, 2) if (hi60 and latest_c > 0) else None
        dist_hi20 = round((hi20 - latest_c) / latest_c * 100.0, 2) if (hi20 and latest_c > 0) else None
        vol_ratio5 = (
            round(vols[0] / (sum(vols[1:6]) / len(vols[1:6])), 2)
            if len(vols) >= 6 and sum(vols[1:6]) > 0
            else None
        )
        ma5, ma10, ma20, ma30, ma60, ma120 = _ma(5), _ma(10), _ma(20), _ma(30), _ma(60), _ma(120)
        # Classify MA alignment cleanly.
        if ma5 and ma20 and ma60:
            spread_pct = (max(ma5, ma20, ma60) - min(ma5, ma20, ma60)) / latest_c * 100.0
            if ma5 >= ma20 >= ma60 and latest_c >= ma5:
                ma_state = "标准多头"
            elif spread_pct <= 4.5 and latest_c >= min(ma5, ma20, ma60):
                ma_state = "均线粘合蓄势"
            elif latest_c < ma20 and latest_c < ma60:
                ma_state = "空头压制"
            elif latest_c >= ma20 and latest_c < ma60:
                ma_state = "反抽临近MA60压制"
            else:
                ma_state = "震荡整理"
        else:
            ma_state = "均线样本不足"

        metrics[code] = {
            "bars": len(closes),
            "close": latest_c,
            "ma5": ma5,
            "ma10": ma10,
            "ma20": ma20,
            "ma30": ma30,
            "ma60": ma60,
            "ma120": ma120,
            "hi20": hi20,
            "lo20": lo20,
            "hi60": hi60,
            "lo60": lo60,
            "dist_hi20_pct": dist_hi20,
            "dist_hi60_pct": dist_hi60,
            "vol_ratio5": vol_ratio5,
            "ma_state": ma_state,
        }
    return metrics


def _load_capital_flows(
    engine: Engine, codes: Sequence[str], review_date: str, *, days: int = 15
) -> dict[str, dict[str, Any]]:
    clean = list(dict.fromkeys(str(c).strip().zfill(6) for c in codes if c))
    if not clean:
        return {}
    start_dt = (date.fromisoformat(review_date) - timedelta(days=days * 2 + 5)).isoformat()
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for idx in range(0, len(clean), 15):
        chunk = clean[idx : idx + 15]
        binds, params = _in_binds(chunk, "f")
        params.update({"s": start_dt, "e": review_date})
        rows = _safe_rows(
            engine,
            f"SELECT {_hint(engine, 6000)}stock_code, trade_date, main_net_inflow, max_net_inflow, lg_net_inflow "
            f"FROM sm_stock_capital_flow_daily "
            f"WHERE stock_code IN ({binds}) AND trade_date BETWEEN :s AND :e "
            "ORDER BY stock_code ASC, trade_date DESC",
            params,
        )
        for r in rows:
            code = str(r.get("stock_code") or "").strip().zfill(6)
            if len(grouped[code]) < days:
                grouped[code].append(r)

    result: dict[str, dict[str, Any]] = {}
    for code, rows in grouped.items():
        series = []
        for r in rows:
            m = _num(r.get("main_net_inflow"), 2) or 0.0
            s = _num(r.get("max_net_inflow"), 2) or 0.0
            series.append(
                {
                    "date": str(r.get("trade_date") or "")[:10],
                    "main_yuan": m,
                    "super_yuan": s,
                }
            )
        last5 = series[:5]
        last10 = series[:10]
        pos5 = sum(1 for x in last5 if x["main_yuan"] > 0)
        peak = max(series, key=lambda x: x["main_yuan"]) if series else None
        result[code] = {
            "sum5_yuan": round(sum(x["main_yuan"] for x in last5), 2),
            "sum10_yuan": round(sum(x["main_yuan"] for x in last10), 2),
            "pos_days_5d": pos5,
            "today_yuan": series[0]["main_yuan"] if series else 0.0,
            "today_super_yuan": series[0]["super_yuan"] if series else 0.0,
            "peak_day": peak if (peak and peak["main_yuan"] >= 5e7) else None,
            "daily_5d": last5,
        }
    return result


def _load_finance_profiles(
    engine: Engine, codes: Sequence[str], review_date: str
) -> dict[str, dict[str, Any]]:
    clean = list(dict.fromkeys(str(c).strip().zfill(6) for c in codes if c))
    if not clean:
        return {}
    start_dt = (date.fromisoformat(review_date) - timedelta(days=540)).isoformat()
    force_idx = "FORCE INDEX (uk_code_date) " if _is_mysql(engine) else ""
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for idx in range(0, len(clean), 15):
        chunk = clean[idx : idx + 15]
        binds, params = _in_binds(chunk, "q")
        params.update({"s": start_dt, "d": review_date})
        rows = _safe_rows(
            engine,
            f"SELECT {_hint(engine, 6000)}stock_code, report_date, report_type, notice_date, "
            "total_rev, total_rev_yoy_gr, net_profit_attr_sh, net_profit_yoy_gr, "
            "non_gaap_net_profit, gross_margin, net_margin, asset_liab_ratio, oper_cf_ps "
            f"FROM si_stock_finance {force_idx}"
            f"WHERE stock_code IN ({binds}) AND report_date >= :s AND report_date <= :d "
            "AND (notice_date IS NULL OR notice_date <= :d) "
            "ORDER BY stock_code ASC, report_date DESC",
            params,
        )
        for r in rows:
            code = str(r.get("stock_code") or "").strip().zfill(6)
            if len(grouped[code]) < 3:
                grouped[code].append(r)

    profiles: dict[str, dict[str, Any]] = {}
    for code, rows in grouped.items():
        latest = rows[0]
        rev = _num(latest.get("total_rev"))
        rev_yoy = _num(latest.get("total_rev_yoy_gr"), 1)
        np_val = _num(latest.get("net_profit_attr_sh"))
        np_yoy = _num(latest.get("net_profit_yoy_gr"), 1)
        gm = _num(latest.get("gross_margin"), 1)
        debt = _num(latest.get("asset_liab_ratio"), 1)
        ocf = _num(latest.get("oper_cf_ps"), 2)

        flags: list[str] = []
        risk_level = "稳健"
        if np_val is not None and np_val < 0:
            flags.append("归母净利亏损")
            risk_level = "偏弱（亏损）"
        elif np_yoy is not None and np_yoy <= -50:
            flags.append(f"净利大降({np_yoy:+.0f}%)")
            risk_level = "偏弱"
        elif np_yoy is not None and np_yoy >= 20:
            flags.append(f"净利高增({np_yoy:+.0f}%)")
            risk_level = "优秀"

        if rev_yoy is not None and rev_yoy >= 15 and np_yoy is not None and np_yoy <= -25:
            flags.append("增收不增利")
        if debt is not None and debt >= 65:
            flags.append(f"高负债({debt:.0f}%)")
        if len(rows) >= 2:
            prev_np = _num(rows[1].get("net_profit_attr_sh"))
            prev_ocf = _num(rows[1].get("oper_cf_ps"))
            if (
                str(latest.get("report_type") or "") == "三季报"
                and str(rows[1].get("report_type") or "") == "中报"
                and np_val is not None
                and prev_np is not None
            ):
                q3_single = np_val - prev_np
                if q3_single > max(abs(prev_np), 5e7) and prev_np > 0:
                    flags.append(f"Q3单季大反弹({_fmt_yi(q3_single, signed=True)})")
                elif prev_np > 5e7 and q3_single < prev_np * 0.15:
                    flags.append(f"Q3单季失速({_fmt_yi(q3_single, signed=True)})")
            if ocf is not None and prev_ocf is not None and ocf < 0 and prev_ocf < 0:
                flags.append("经营现金流连负")

        profiles[code] = {
            "report_type": str(latest.get("report_type") or str(latest.get("report_date") or "")[:10]),
            "report_date": str(latest.get("report_date") or "")[:10],
            "rev_yuan": rev,
            "rev_yoy": rev_yoy,
            "np_yuan": np_val,
            "np_yoy": np_yoy,
            "gross_margin": gm,
            "debt_ratio": debt,
            "oper_cf_ps": ocf,
            "flags": flags,
            "risk_level": risk_level,
            "has_loss_or_severe_drop": bool((np_val is not None and np_val < 0) or (np_yoy is not None and np_yoy <= -50)),
        }
    return profiles


def _load_day_news(engine: Engine, review_date: str, context: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    ctx_events = ((context or {}).get("events") or {}).get("rows") or []
    for ev in ctx_events:
        title = " ".join(str(ev.get("title") or "").split())
        if not title or title in seen:
            continue
        seen.add(title)
        pub = str(ev.get("publish_time") or ev.get("published_at") or "")[:19]
        items.append(
            {
                "title": title[:160],
                "source": str(ev.get("source") or "资讯"),
                "publish_time": pub,
                "is_post_close": pub[11:16] >= "15:00" if len(pub) >= 16 else False,
            }
        )

    # Fetch complete post-close window (15:00..23:59) first so key policy/broker catalysts
    # at 15:50..20:00 are never truncated by late-night US headlines.
    post_rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 5000)}source, title, publish_time "
        "FROM st_news_flash "
        "WHERE publish_time >= :s AND publish_time <= :e "
        "ORDER BY publish_time ASC LIMIT 1200",
        {"s": f"{review_date} 15:00:00", "e": f"{review_date} 23:59:59"},
    )
    intra_rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 5000)}source, title, publish_time "
        "FROM st_news_flash "
        "WHERE publish_time >= :s AND publish_time < :e "
        "ORDER BY publish_time DESC LIMIT 300",
        {"s": f"{review_date} 08:30:00", "e": f"{review_date} 15:00:00"},
    )
    for r in [*post_rows, *intra_rows]:
        title = " ".join(str(r.get("title") or "").split())
        if not title or title in seen:
            continue
        low = title.lower()
        if any(nw in low for nw in _US_NOISE_WORDS):
            continue
        seen.add(title)
        pub = str(r.get("publish_time") or "")[:19]
        items.append(
            {
                "title": title[:160],
                "source": str(r.get("source") or "快讯"),
                "publish_time": pub,
                "is_post_close": pub[11:16] >= "15:00" if len(pub) >= 16 else False,
                "priority": 1 if any(pw in low for pw in _DOMESTIC_PRIORITY_WORDS) else 0,
            }
        )
    items.sort(key=lambda x: (x.get("priority", 0), 1 if x.get("is_post_close") else 0, x.get("publish_time", "")), reverse=True)
    return items


def _load_stock_notices(
    engine: Engine, codes: Sequence[str], review_date: str
) -> dict[str, list[dict[str, str]]]:
    clean = list(dict.fromkeys(str(c).strip().zfill(6) for c in codes if c))
    if not clean:
        return {}
    binds, params = _in_binds(clean, "n")
    params["d"] = review_date
    rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 5000)}stock_code, title, column_name, source_time "
        f"FROM si_notice_eastmoney "
        f"WHERE notice_date = :d AND stock_code IN ({binds}) "
        "AND title IS NOT NULL AND title <> '' "
        "ORDER BY source_time DESC LIMIT 30",
        params,
    )
    grouped: dict[str, list[dict[str, str]]] = defaultdict(list)
    for r in rows:
        code = str(r.get("stock_code") or "").strip().zfill(6)
        if len(grouped[code]) < 2:
            grouped[code].append(
                {
                    "title": " ".join(str(r.get("title") or "").split())[:120],
                    "time": str(r.get("source_time") or "")[:16],
                }
            )
    return grouped


def _match_news_for_industry(industry: str, news_items: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    kws = _POST_CLOSE_NEWS_FAMILIES.get(industry)
    ind_fams = set(match_theme_families(industry)) if not kws else set()
    matched: list[dict[str, Any]] = []
    for item in news_items:
        low = item["title"].lower()
        if (kws and any(kw in low for kw in kws)) or (
            ind_fams and bool(ind_fams.intersection(match_theme_families(item["title"])))
        ):
            matched.append(item)
            if len(matched) >= 6:
                break
    return matched


def _analyze_market_regime(
    snapshots: Sequence[dict[str, Any]],
    prev_total_amount: float | None,
) -> dict[str, Any]:
    total_amt = sum(s["amount"] for s in snapshots)
    up_cnt = sum(1 for s in snapshots if (s["change_pct"] or 0.0) > 0)
    down_cnt = sum(1 for s in snapshots if (s["change_pct"] or 0.0) < 0)
    lu_rows = [s for s in snapshots if s["limit_up"]]
    ld_rows = [s for s in snapshots if s["limit_down"]]
    amt_delta = (total_amt - prev_total_amount) if (prev_total_amount and prev_total_amount > 0) else None
    amt_delta_pct = round(amt_delta / prev_total_amount * 100.0, 1) if (amt_delta is not None and prev_total_amount) else None

    # Meltdown / 核按钮亏钱效应源头
    meltdown_anchors = [
        s
        for s in snapshots
        if (
            ((s["change_pct"] or 0.0) <= -8.5 and s["amount"] >= 3e8)
            or (
                (s["change_10d"] or 0.0) >= 15.0
                and (s["change_pct"] or 0.0) <= -2.5
                and (s["main_net_inflow"] or 0.0) <= -5e8
            )
        )
    ]
    meltdown_anchors.sort(key=lambda x: (-(x["amount"] or 0.0), x["change_pct"] or 0.0))

    # Active hugging-group cores (high turnover + strong multi-day gain + positive close)
    hugging_active = [
        s
        for s in snapshots
        if s["amount"] >= 15e8
        and ((s["change_10d"] or 0.0) >= 12.0 or (s["change_5d"] or 0.0) >= 10.0)
        and (s["change_pct"] or 0.0) >= 2.0
        and (s["main_net_inflow"] or 0.0) > 0
    ]
    relay_active = [
        s for s in lu_rows if s["board_style"] != "一字" and (s["change_5d"] or 0.0) >= 18.0 and s["amount"] >= 3e8
    ]
    pullback_active = [
        s
        for s in snapshots
        if s["amount"] >= 8e8
        and (s["change_10d"] or 0.0) >= 20.0
        and -3.5 <= (s["change_pct"] or 0.0) <= 5.0
        and s["fade_pct"] <= 6.0
    ]

    total_yi = round(total_amt / 1e8, 1)
    delta_yi = round(amt_delta / 1e8, 1) if amt_delta is not None else None
    shrinking = (delta_yi is not None and delta_yi <= -1000.0) or (amt_delta_pct is not None and amt_delta_pct <= -8.0)
    expanding = (delta_yi is not None and delta_yi >= 1000.0) or (amt_delta_pct is not None and amt_delta_pct >= 8.0)
    up_ratio = up_cnt / max(1, up_cnt + down_cnt)

    active_playbooks: list[str] = []
    caution_playbooks: list[str] = []

    if len(ld_rows) >= 25 or (up_ratio < 0.25 and len(meltdown_anchors) >= 8):
        regime_label = "退潮冰点防守期"
        active_playbooks = ["防守控仓与老仓减负", "盯冰点最先抗跌反核锚"]
        caution_playbooks = ["高位接力", "无脑左侧抄底", "重仓追突破"]
        allocation = {
            "steady_track_pct": "20%–35%",
            "steady_single_cap_pct": 15,
            "short_track_pct": "0%–10%",
            "short_single_cap_pct": 8,
            "cash_floor_pct": 55,
            "summary": "冰点控仓为主，仅保留核心防守仓，不开常规激进新仓",
        }
    elif shrinking and len(hugging_active) >= 4 and len(meltdown_anchors) >= 3:
        regime_label = "缩量分化 · 容量抱团汰弱留强 + 局部主线轮动"
        active_playbooks = [
            "稳健轨：主线低位/均线粘合中军分歧低吸（不追高开）",
            "短线轨：核心容量抱团活口水下/分歧承接 + 断板弱转强",
            "事件轨：盘中已洗盘+盘后未定价催化修复",
        ]
        caution_playbooks = [
            "早盘追已被抢先手的高开一致票",
            "高位后排杂毛接力（先看核按钮源头是否止跌）",
            "缩量硬追无承接的突破口",
        ]
        allocation = {
            "steady_track_pct": "45%–60%",
            "steady_single_cap_pct": 25,
            "short_track_pct": "15%–25%",
            "short_single_cap_pct": 10,
            "cash_floor_pct": 20,
            "summary": "主升稳健底仓与短线抱团轻仓双轨并行，保留 ≥20% 机动现金做 T/防缩量回撤",
        }
    elif expanding and up_ratio >= 0.55 and len(ld_rows) <= 10:
        regime_label = "放量增量进攻 · 主升与情绪共振"
        active_playbooks = [
            "稳健轨：主线核心中军右侧突破主升（可给重仓）",
            "短线轨：高度换手连板接力 + 20cm 弹射套利",
        ]
        caution_playbooks = ["频繁卖飞核心趋势龙", "逆势死守破位弱票"]
        allocation = {
            "steady_track_pct": "55%–70%",
            "steady_single_cap_pct": 25,
            "short_track_pct": "15%–25%",
            "short_single_cap_pct": 12,
            "cash_floor_pct": 10,
            "summary": "放量环境可提高稳健主升底仓占比，同步配短线弹性仓赚加速段",
        }
    elif len(relay_active) >= 5 and len(ld_rows) <= 8:
        regime_label = "情绪连板活跃 · 题材高度接力期"
        active_playbooks = [
            "短线轨：高度换手龙头晋级 + 断板首阴弱转强",
            "稳健轨：主线分支核心中军低吸跟随",
        ]
        caution_playbooks = ["死守无题材的冷门阴跌票", "盲顶缩量加速一字板"]
        allocation = {
            "steady_track_pct": "40%–55%",
            "steady_single_cap_pct": 20,
            "short_track_pct": "20%–30%",
            "short_single_cap_pct": 12,
            "cash_floor_pct": 20,
            "summary": "适当提高短线弹性轨权重，同时保留稳健主升底仓平滑波动",
        }
    else:
        regime_label = "存量结构轮动 · 精选主线分歧与预期差"
        active_playbooks = [
            "稳健轨：业绩无雷+主力连买的低位蓄势中军低吸",
            "短线轨：未定价事件首日套利 / 高辨识度错杀反抽（快进快出）",
        ]
        caution_playbooks = ["追一日游高潮后排", "把短线票熬成深套中线"]
        allocation = {
            "steady_track_pct": "40%–55%",
            "steady_single_cap_pct": 20,
            "short_track_pct": "15%–20%",
            "short_single_cap_pct": 10,
            "cash_floor_pct": 25,
            "summary": "存量轮动控制总仓，稳健主升低吸为主、短线轻仓快进快出",
        }

    if pullback_active and not any("断板" in p for p in active_playbooks):
        active_playbooks.append("短线轨：高辨识度断板分歧承接博次日弱转强")

    return {
        "regime_label": regime_label,
        "total_amount_yi": total_yi,
        "amount_delta_yi": delta_yi,
        "amount_delta_pct": amt_delta_pct,
        "up_count": up_cnt,
        "down_count": down_cnt,
        "limit_up_count": len(lu_rows),
        "limit_down_count": len(ld_rows),
        "active_playbooks": active_playbooks,
        "caution_playbooks": caution_playbooks,
        "track_allocation": allocation,
        "meltdown_anchors": [
            {
                "stock_code": m["stock_code"],
                "short_name": m["short_name"],
                "change_pct": m["change_pct"],
                "change_5d": m["change_5d"],
                "amount_yi": round(m["amount"] / 1e8, 1),
                "main_yi": round((m["main_net_inflow"] or 0.0) / 1e8, 2),
                "industry": m["industry"],
            }
            for m in meltdown_anchors[:6]
        ],
    }


def _build_holdings_review(
    engine: Engine,
    review_date: str,
    snap_by_code: Mapping[str, dict[str, Any]],
    snapshots: Sequence[dict[str, Any]],
    news_items: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 5000)}stock_code, short_name, cost_price, shares, "
        "position_source, position_date, notes "
        "FROM st_user_portfolio WHERE is_holding = 1 AND shares > 0 "
        "ORDER BY sort_order ASC, id ASC LIMIT 20",
    )
    if not rows:
        return {"count": 0, "total_mv_yuan": 0.0, "cash_yuan": None, "total_equity_yuan": 0.0, "cash_source": "empty", "items": []}

    codes = [str(r["stock_code"]).strip().zfill(6) for r in rows]
    klines = _load_kline_metrics(engine, codes, review_date)
    flows = _load_capital_flows(engine, codes, review_date, days=15)
    finances = _load_finance_profiles(engine, codes, review_date)
    notices = _load_stock_notices(engine, codes, review_date)

    # First pass for market values
    raw_items: list[dict[str, Any]] = []
    total_mv = 0.0
    for r in rows:
        code = str(r["stock_code"]).strip().zfill(6)
        snap = snap_by_code.get(code) or {}
        kl = klines.get(code) or {}
        close = snap.get("close") or kl.get("close") or _num(r.get("cost_price"), 3) or 0.0
        shares = int(r.get("shares") or 0)
        cost = _num(r.get("cost_price"), 4) or 0.0
        mv = round(close * shares, 2)
        total_mv += mv
        raw_items.append({"row": r, "code": code, "snap": snap, "kl": kl, "close": close, "shares": shares, "cost": cost, "mv": mv})

    cash_yuan, total_equity, cash_source = _resolve_account_cash_and_equity(total_mv)
    equity_base = total_equity if total_equity > 0 else max(total_mv, 1.0)

    items: list[dict[str, Any]] = []
    for entry in raw_items:
        r = entry["row"]
        code = entry["code"]
        snap = entry["snap"]
        kl = entry["kl"]
        fl = flows.get(code) or {}
        fin = finances.get(code)
        close = entry["close"]
        shares = entry["shares"]
        cost = entry["cost"]
        mv = entry["mv"]
        name = str(snap.get("short_name") or r.get("short_name") or code).strip()
        ind = str(snap.get("industry") or "").strip()
        pos_date = str(r.get("position_date") or "")[:10]
        t1_locked = bool(pos_date and pos_date == review_date)
        pnl_pct = round((close - cost) / cost * 100.0, 2) if cost > 0 else 0.0
        pnl_yuan = round((close - cost) * shares, 2) if cost > 0 else 0.0
        weight_pct = round(mv / equity_base * 100.0, 1)

        # Peer comparison in same industry
        peers = [
            s for s in snapshots if ind and s["industry"] == ind and s["stock_code"] != code and s["amount"] >= 2e8
        ]
        peers.sort(key=lambda x: -(x["change_pct"] or -99.0))
        top_peers = [f"{p['short_name']}({p['change_pct']:+.2f}%)" for p in peers[:3]]

        # Direct & industry catalysts
        direct_news = [
            n for n in news_items if name in n["title"] or code in n["title"]
        ][:2]
        ind_news = _match_news_for_industry(ind, news_items) if ind else []
        post_close_pos = [n for n in ind_news if n["is_post_close"] and not any(w in n["title"] for w in _NEGATIVE_NEWS_WORDS)]
        neg_news = [n for n in [*direct_news, *ind_news] if any(w in n["title"] for w in _NEGATIVE_NEWS_WORDS)]

        ma5 = kl.get("ma5")
        ma20 = kl.get("ma20")
        ma60 = kl.get("ma60")
        ma120 = kl.get("ma120")
        ma_state = kl.get("ma_state") or "均线样本不足"
        sum5 = fl.get("sum5_yuan", 0.0)
        today_fl = fl.get("today_yuan", snap.get("main_net_inflow") or 0.0)
        fade = snap.get("fade_pct") or 0.0

        # Four-question diagnosis
        if ma_state == "标准多头" and sum5 > 0 and (not fin or not fin["has_loss_or_severe_drop"]):
            match_grade = "逻辑量价匹配偏强"
            watch_decision = "必跟"
            trade_decision = "解冻控回撤/趋势持有" if t1_locked else "持有看突破/遇阻锁盈"
            track_role = "短线强势多头" if (snap.get("turnover_ratio") or 0) >= 8.0 else "稳健主升持仓"
        elif ma_state == "空头压制" or (pnl_pct <= -12.0 and (fin and ("Q3单季失速" in " ".join(fin["flags"]) or "经营现金流连负" in " ".join(fin["flags"])))):
            match_grade = "背离偏弱（均线空头/资金缺主升意愿）"
            watch_decision = "观察减负"
            trade_decision = "借反抽高抛减仓或置换强票（停做微利小T）"
            track_role = "弱势待减负仓"
        elif ma_state in {"均线粘合蓄势", "震荡整理"} and (sum5 > 0 or today_fl > 0):
            match_grade = "洗盘承接+待放量确认" + ("（盘后有行业新催化）" if post_close_pos else "")
            watch_decision = "必跟"
            trade_decision = "持有做T；冲高至成本区优先降超标仓位" if weight_pct >= 30.0 else "持有看放量反包"
            track_role = "弹性主升观察仓"
        else:
            match_grade = "中性分歧（等待放量选方向）"
            watch_decision = "跟踪"
            trade_decision = "观望不加仓，按支撑/压力执行"
            track_role = "中性观察仓"

        # Support & resistance anchors
        high_today = snap.get("high") or close
        low_today = snap.get("low") or close
        open_today = snap.get("open") or close
        res1 = round(max(high_today, open_today, ma20 or close), 2)
        res2 = round(max(res1 * 1.02, cost if cost > close else (kl.get("hi20") or res1 * 1.04)), 2)
        sup1 = round(min(low_today, ma5 or low_today), 2)
        stop_ref = round(
            ma120 if (ma120 and ma120 < close and (close - ma120) / close <= 0.07)
            else (ma20 if (ma20 and ma20 < close and (close - ma20) / close <= 0.08) else low_today * 0.96),
            2,
        )

        # Position sizing advice (amount first, shares second)
        trim_lots = max(1, (shares // 3) // 100) * 100 if shares >= 300 else shares
        t0_lots = max(1, (shares // 3) // 100) * 100 if shares >= 300 else shares
        trim_text = f"约 {trim_lots * res1 / 1e4:.2f} 万元（{trim_lots:,} 股）"
        t0_text = f"约 {t0_lots * sup1 / 1e4:.2f} 万元（{t0_lots:,} 股）"
        stop_lots = max(1, (shares // 2) // 100) * 100 if shares >= 200 else shares
        stop_text = f"约 {stop_lots * stop_ref / 1e4:.2f} 万元（{stop_lots:,} 股）"

        if weight_pct >= 30.0:
            pos_plan = f"现仓位 {weight_pct:.1f}%（{_fmt_wan(mv)}）偏重；反抽 {res1:.2f}–{res2:.2f} 优先减 {trim_text} 降至健康区间"
        elif pnl_pct <= -12.0:
            pos_plan = f"现仓位 {weight_pct:.1f}%（{_fmt_wan(mv)}）浮亏深；反抽 {res1:.2f} 附近高抛减负 {trim_text}，严禁左侧补仓摊平"
        elif t1_locked:
            pos_plan = f"现仓位 {weight_pct:.1f}%（{_fmt_wan(mv)}，今日新买明日解锁）；急冲 {res1:.2f}+ 缩量先锁盈 {trim_text}"
        else:
            pos_plan = f"现仓位 {weight_pct:.1f}%（{_fmt_wan(mv)}）适中；按下方三剧本做 T 或趋势持有"

        if pnl_pct <= -12.0 and ma_state == "空头压制":
            sc_a = f"剧本A（借反抽减负）：若反抽 {res1:.2f} 附近遇阻，果断高抛减负 {trim_text} 置换主线强票，别幻想一口气解套"
        elif weight_pct >= 30.0:
            sc_a = f"剧本A（转强降重仓）：放量站稳 {res1:.2f} 上看 {res2:.2f}；超重仓在 {res2:.2f} 附近先减 {trim_text} 降至健康区间，留底仓搏主升"
        else:
            sc_a = f"剧本A（转强）：放量站稳 {res1:.2f} 上看 {res2:.2f}；若量能持续则持仓，缩量遇阻 {res2:.2f} 先止盈 {trim_text}"

        scenarios = [
            sc_a,
            f"剧本B（震荡做T）：回踩 {sup1:.2f} 附近缩量止跌，可用机动现金低吸 {t0_text} 做正 T，反抽 {res1:.2f} 卖原仓（差价目标 ≥2.5%，不做微利小 T）",
            f"剧本C（破位止损）：放量跌破 {stop_ref:.2f} 且 15 分钟收不回，果断减仓 {stop_text} 控回撤，绝不硬扛",
        ]

        items.append(
            {
                "stock_code": code,
                "short_name": name,
                "industry": ind,
                "track_role": track_role,
                "shares": shares,
                "cost_price": round(cost, 4),
                "close": close,
                "change_pct": snap.get("change_pct"),
                "market_value_yuan": mv,
                "weight_pct": weight_pct,
                "pnl_pct": pnl_pct,
                "pnl_yuan": pnl_yuan,
                "t1_locked": t1_locked,
                "turnover_ratio": snap.get("turnover_ratio"),
                "amount_yi": round((snap.get("amount") or 0.0) / 1e8, 2),
                "fade_pct": fade,
                "finance": fin,
                "flow": fl,
                "kline": kl,
                "peers": top_peers,
                "notices": notices.get(code) or [],
                "post_close_catalysts": [n["title"] for n in post_close_pos[:2]],
                "negative_catalysts": [n["title"] for n in neg_news[:2]],
                "logic_price_match": match_grade,
                "watch_decision": watch_decision,
                "trade_decision": trade_decision,
                "position_plan": pos_plan,
                "support_price": sup1,
                "resistance_price": res1,
                "stop_price": stop_ref,
                "scenarios": scenarios,
            }
        )

    return {
        "count": len(items),
        "total_mv_yuan": round(total_mv, 2),
        "cash_yuan": cash_yuan,
        "total_equity_yuan": round(total_equity, 2),
        "cash_source": cash_source,
        "items": items,
    }


def _build_mainline_ladders(
    snapshots: Sequence[dict[str, Any]],
    news_items: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    by_ind: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in snapshots:
        ind = s["industry"]
        if ind and ind not in {"-", "其他", "综合"} and s["amount"] >= 1e8:
            by_ind[ind].append(s)

    scored: list[tuple[float, str, dict[str, Any]]] = []
    for ind, members in by_ind.items():
        if len(members) < 4:
            continue
        tot_amt = sum(m["amount"] for m in members)
        tot_flow = sum((m["main_net_inflow"] or 0.0) for m in members)
        chgs = sorted((m["change_pct"] or 0.0) for m in members)
        med_chg = chgs[len(chgs) // 2]
        fades = sorted(m["fade_pct"] for m in members)
        med_fade = fades[len(fades) // 2]
        # Measure top liquid leaders (top 6 by amount/flow) so micro-cap tails don't distort pre-empted vs repair.
        top_liquid = sorted(members, key=lambda x: (-(x["amount"] or 0.0)))[:6]
        lead_chgs = sorted((m["change_pct"] or 0.0) for m in top_liquid)
        lead_fades = sorted(m["fade_pct"] for m in top_liquid)
        lead_med_chg = lead_chgs[len(lead_chgs) // 2]
        lead_med_fade = lead_fades[len(lead_fades) // 2]
        lus = [m for m in members if m["limit_up"]]
        lds = [m for m in members if m["limit_down"] or (m["change_pct"] or 0.0) <= -6.0]
        ind_news = _match_news_for_industry(ind, news_items)
        post_news = [n for n in ind_news if n["is_post_close"] and not any(w in n["title"] for w in _NEGATIVE_NEWS_WORDS)]

        # Detect sector expectation state: pre-empted vs true repair vs divergence vs oversold anomaly.
        if tot_flow <= -15e8 and med_chg < 0:
            anchors_in = [m for m in members if m["amount"] >= 20e8 and (m["main_net_inflow"] or 0.0) > 1e8]
            expectation = "反常错杀观察（看护盘锚止跌）" if anchors_in else "持续失血退潮（暂避）"
            rank_score = abs(tot_flow) / 1e8 * 0.7 + (18.0 if anchors_in else 0.0)
        elif post_news and (
            (med_chg >= 1.5 and med_fade <= 1.8 and tot_flow >= 5e8)
            or (lead_med_chg >= 3.0 and lead_med_fade <= 2.3 and tot_flow >= 10e8)
            or (med_chg >= 1.8 and tot_flow >= 20e8 and len(lus) >= 3)
        ):
            expectation = "已被抢先手（警惕明早高开兑现）"
            rank_score = tot_flow / 1e8 * 1.15 + len(lus) * 6.0 + max(lead_med_chg, med_chg) * 4.0
        elif post_news and max(med_fade, lead_med_fade) >= 2.2 and lead_med_chg <= 2.2 and tot_flow >= -5e8 and med_chg >= -0.3:
            expectation = "真修复预期（今日洗盘 + 盘后新催化未定价）"
            rank_score = tot_amt / 1e9 * 1.2 + len(lus) * 7.0 + len(post_news) * 10.0
        elif len(lus) >= 2 and len(lds) >= 2:
            expectation = "强分歧淘汰赛（活口承接 vs 后排核按钮）"
            rank_score = tot_amt / 1e9 * 1.1 + len(lus) * 6.0 + len(lds) * 4.0
        elif len(lus) >= 2 or tot_flow >= 10e8:
            expectation = "主线强化（次日只做分歧低吸，不追早盘一致）"
            rank_score = tot_flow / 1e8 * 1.2 + len(lus) * 8.0 + med_chg * 4.0
        else:
            continue

        lus_sorted = sorted(lus, key=lambda x: (-(x["main_net_inflow"] or 0.0), -(x["amount"] or 0.0)))
        cores = [
            m
            for m in members
            if not m["limit_up"]
            and m["amount"] >= 6e8
            and (m["main_net_inflow"] or 0.0) > 0
            and (m["change_pct"] or 0.0) >= 0.3
        ]
        cores.sort(key=lambda x: (-(x["main_net_inflow"] or 0.0), -(x["amount"] or 0.0)))
        avoid = [
            m
            for m in members
            if m["amount"] >= 6e8
            and (
                (m["main_net_inflow"] or 0.0) <= -1.5e8
                or (m["fade_pct"] >= 4.5 and (m["body_pct"] or 0.0) <= -3.0)
                or (m["change_pct"] or 0.0) <= -4.0
            )
        ]
        avoid.sort(key=lambda x: (x["main_net_inflow"] or 0.0))

        scored.append(
            (
                rank_score,
                ind,
                {
                    "industry": ind,
                    "expectation_state": expectation,
                    "member_count": len(members),
                    "total_amount_yi": round(tot_amt / 1e8, 1),
                    "total_flow_yi": round(tot_flow / 1e8, 1),
                    "median_change_pct": round(med_chg, 2),
                    "median_fade_pct": round(med_fade, 2),
                    "limit_up_count": len(lus),
                    "post_close_catalysts": [n["title"] for n in post_news[:2]],
                    "limit_up_anchors": [
                        {
                            "stock_code": x["stock_code"],
                            "short_name": x["short_name"],
                            "close": x["close"],
                            "change_pct": x["change_pct"],
                            "board_style": x["board_style"],
                            "amount_yi": round(x["amount"] / 1e8, 1),
                            "main_yi": round((x["main_net_inflow"] or 0.0) / 1e8, 2),
                            "change_5d": x["change_5d"],
                        }
                        for x in lus_sorted[:4]
                    ],
                    "capacity_cores": [
                        {
                            "stock_code": x["stock_code"],
                            "short_name": x["short_name"],
                            "close": x["close"],
                            "change_pct": x["change_pct"],
                            "amount_yi": round(x["amount"] / 1e8, 1),
                            "main_yi": round((x["main_net_inflow"] or 0.0) / 1e8, 2),
                            "fade_pct": x["fade_pct"],
                            "change_5d": x["change_5d"],
                        }
                        for x in cores[:4]
                    ],
                    "avoid_in_line": [
                        {
                            "stock_code": x["stock_code"],
                            "short_name": x["short_name"],
                            "close": x["close"],
                            "change_pct": x["change_pct"],
                            "fade_pct": x["fade_pct"],
                            "main_yi": round((x["main_net_inflow"] or 0.0) / 1e8, 2),
                        }
                        for x in avoid[:3]
                    ],
                },
            )
        )

    scored.sort(key=lambda x: x[0], reverse=True)
    # Ensure diversity: keep up to 5 ladders covering mainlines, repair, pre-empted, and oversold anomaly.
    picked: list[dict[str, Any]] = []
    seen_ind: set[str] = set()
    for _, ind, payload in scored:
        if ind in seen_ind:
            continue
        picked.append(payload)
        seen_ind.add(ind)
        if len(picked) >= 5:
            break
    return picked


def _build_action_board(
    engine: Engine,
    review_date: str,
    snapshots: Sequence[dict[str, Any]],
    mainline_ladders: Sequence[dict[str, Any]],
    regime: Mapping[str, Any],
    equity_base: float,
    holding_codes: set[str],
) -> dict[str, list[dict[str, Any]]]:
    """Build dual-track candidates (steady main-wave + short-term elastic + avoid) using 4-question rules."""
    # 1) Pre-filter steady main-wave candidates (liquid, not limit-up chased, low-chase positive flow)
    steady_raw = [
        s
        for s in snapshots
        if s["stock_code"] not in holding_codes
        and not _is_bse(s["stock_code"])
        and not s["limit_up"]
        and s["amount"] >= 6e8
        and 0.8 <= (s["change_pct"] or 0.0) <= 6.5
        and -2.0 <= (s["change_5d"] or 0.0) <= 9.5
        and (s["turnover_ratio"] or 99.0) <= 8.5
        and (s["main_net_inflow"] or 0.0) >= 1.5e7
        and s["fade_pct"] <= 3.5
    ]
    steady_raw.sort(
        key=lambda x: ((x["main_net_inflow"] or 0.0) / 1e8 * 1.5 + (x["amount"] or 0.0) / 1e9),
        reverse=True,
    )
    steady_pool = steady_raw[:18]

    # 2) Pre-filter short-term elastic candidates across multiple live playbooks:
    #    (a) 容量抱团活口  (b) 断板首阴/强分歧弱转强  (c) 换手高度连板
    hugging_raw = [
        s
        for s in snapshots
        if not _is_bse(s["stock_code"])
        and s["amount"] >= 20e8
        and ((s["change_10d"] or 0.0) >= 12.0 or (s["change_5d"] or 0.0) >= 15.0)
        and (s["change_pct"] or 0.0) >= 3.0
        and (s["main_net_inflow"] or 0.0) >= 8e7
    ]
    hugging_raw.sort(key=lambda x: -(x["main_net_inflow"] or 0.0) - x["amount"] * 0.1)

    pullback_raw = [
        s
        for s in snapshots
        if not _is_bse(s["stock_code"])
        and not s["limit_up"]
        and s["amount"] >= 15e8
        and (s["change_10d"] or 0.0) >= 25.0
        and -3.0 <= (s["change_pct"] or 0.0) <= 5.5
        and s["fade_pct"] <= 6.0
        and (s["main_net_inflow"] or 0.0) >= -2e8
    ]
    pullback_raw.sort(key=lambda x: (-(x["main_net_inflow"] or 0.0), -(x["amount"] or 0.0)))

    relay_raw = [
        s
        for s in snapshots
        if s["limit_up"]
        and s["board_style"] != "一字"
        and s["amount"] >= 8e8
        and (s["change_5d"] or 0.0) >= 18.0
        and (s["main_net_inflow"] or 0.0) >= 1.5e8
    ]
    relay_raw.sort(key=lambda x: (-(x["main_net_inflow"] or 0.0), -(x["change_5d"] or 0.0)))

    # Filter steady candidates with fast 5d flow + Q3 finance FIRST, then only hit kline on top 8 finalists!
    preempted_inds = {l["industry"] for l in mainline_ladders if "抢先手" in l["expectation_state"]}
    steady_codes_all = [s["stock_code"] for s in steady_pool if s["industry"] not in preempted_inds]
    short_codes_all = list(
        dict.fromkeys(
            [s["stock_code"] for s in hugging_raw[:4]]
            + [s["stock_code"] for s in pullback_raw[:4]]
            + [s["stock_code"] for s in relay_raw[:3]]
        )
    )
    flows = _load_capital_flows(engine, steady_codes_all + short_codes_all, review_date, days=5)
    finances = _load_finance_profiles(engine, steady_codes_all, review_date)

    steady_finalists = []
    for s in steady_pool:
        code = s["stock_code"]
        if s["industry"] in preempted_inds:
            continue
        fin = finances.get(code)
        if fin and fin["has_loss_or_severe_drop"]:
            continue
        sum5 = (flows.get(code) or {}).get("sum5_yuan", s["main_net_inflow"] or 0.0)
        if sum5 <= 0:
            continue
        steady_finalists.append(s)
        if len(steady_finalists) >= 8:
            break

    # Fetch 105 calendar days (~65 bars for MA5/20/60/hi60) only for the 8 steady finalists,
    # and 35 calendar days (~22 bars for MA5/20) for short-term elastic names.
    klines = _load_kline_metrics(
        engine, [s["stock_code"] for s in steady_finalists], review_date, calendar_days=105, chunk_size=2, max_exec_ms=15000
    )
    klines.update(
        _load_kline_metrics(
            engine, [c for c in short_codes_all if c not in klines], review_date, calendar_days=35, chunk_size=3, max_exec_ms=10000
        )
    )

    steady_cards: list[dict[str, Any]] = []
    alloc = regime.get("track_allocation") or {}
    steady_probe_pct = min(10.0, float(alloc.get("steady_single_cap_pct") or 20) * 0.45)
    short_probe_pct = min(10.0, float(alloc.get("short_single_cap_pct") or 10))
    ref_equity = equity_base if equity_base > 0 else 200_000.0

    for s in steady_finalists:
        code = s["stock_code"]
        kl = klines.get(code) or {}
        fl = flows.get(code) or {}
        fin = finances.get(code)
        sum5 = fl.get("sum5_yuan", s["main_net_inflow"] or 0.0)
        dist60 = kl.get("dist_hi60_pct")
        ma_state = kl.get("ma_state") or "均线样本不足"
        if ma_state in {"空头压制", "反抽临近MA60压制"}:
            continue
        if dist60 is not None and dist60 > 15.0:
            continue

        low_buy = round(max(kl.get("ma5") or s["close"] * 0.985, s["close"] * 0.98), 2)
        hi_buy = round(s["close"] * 0.995, 2)
        brk = round((kl.get("hi60") or kl.get("hi20") or s["close"] * 1.03) * 1.002, 2)
        stop_p = round(min(kl.get("ma20") or s["close"] * 0.955, s["close"] * 0.96), 2)
        fin_txt = (
            f"{fin['report_type']}净利{_fmt_yi(fin['np_yuan'], signed=True)}"
            f"({fin['np_yoy']:+.0f}%)/负债{fin['debt_ratio']:.0f}%"
            if fin and fin.get("np_yuan") is not None and fin.get("np_yoy") is not None and fin.get("debt_ratio") is not None
            else "财报需核对原文"
        )
        steady_cards.append(
            {
                "track": "稳健主升轨",
                "playbook": "均线蓄势/主升突破",
                "stock_code": code,
                "short_name": s["short_name"],
                "industry": s["industry"],
                "close": s["close"],
                "change_pct": s["change_pct"],
                "amount_yi": round(s["amount"] / 1e8, 1),
                "sum5_yi": round(sum5 / 1e8, 2),
                "today_flow_yi": round((s["main_net_inflow"] or 0.0) / 1e8, 2),
                "ma_state": ma_state,
                "dist_hi60_pct": dist60,
                "logic_price_match": f"强匹配：{ma_state}，5日主力{_fmt_yi(sum5, signed=True)}（今{_fmt_yi(s['main_net_inflow'], signed=True)}），{fin_txt}"
                + (f"，距60日高仅+{dist60:.1f}%" if dist60 is not None else ""),
                "watch_decision": "重点跟踪",
                "trade_decision": "值得交易（分歧低吸或放量突破）",
                "trigger_condition": f"回踩 {low_buy:.2f}–{hi_buy:.2f} 缩量承接低吸，或放量站稳 {brk:.2f} 确认主升",
                "invalidation_condition": f"跌破 {stop_p:.2f} 止损",
                "position_plan": f"首笔试仓 {_lot_plan_text(ref_equity * steady_probe_pct / 100.0, low_buy, pct_label=f'{steady_probe_pct:.0f}%')}；确认主升可加至 {alloc.get('steady_single_cap_pct', 20)}%",
            }
        )
        if len(steady_cards) >= 5:
            break

    # Build Short-Term Elastic track (non-rigid, picks active live playbooks)
    short_cards: list[dict[str, Any]] = []
    seen_short: set[str] = set()
    meltdown_cnt = len(regime.get("meltdown_anchors") or [])
    relay_gate = "（须确认核按钮锚止跌后再动手）" if meltdown_cnt >= 3 else ""

    for s in hugging_raw[:3]:
        code = s["stock_code"]
        seen_short.add(code)
        kl = klines.get(code) or {}
        ma5 = kl.get("ma5") or round(s["close"] * 0.95, 2)
        short_cards.append(
            {
                "track": "短线弹性轨",
                "playbook": "容量抱团活口",
                "stock_code": code,
                "short_name": s["short_name"],
                "industry": s["industry"],
                "close": s["close"],
                "change_pct": s["change_pct"],
                "amount_yi": round(s["amount"] / 1e8, 1),
                "today_flow_yi": round((s["main_net_inflow"] or 0.0) / 1e8, 2),
                "logic_price_match": f"高辨识度抱团承接：成交 {s['amount']/1e8:.1f} 亿、换手 {s['turnover_ratio'] or 0:.1f}%、今主力 {_fmt_yi(s['main_net_inflow'], signed=True)}、10日 {s['change_10d'] or 0:+.1f}%",
                "watch_decision": "重点跟踪",
                "trade_decision": f"有条件博弈{relay_gate}",
                "trigger_condition": f"绝不追早盘高开加速，仅等分时急杀承接或回踩 MA5({ma5:.2f}) 企稳低吸",
                "invalidation_condition": f"跌破 MA5({ma5:.2f}) 或盘中回撤超 -5%/同批抱团核按钮即止损",
                "position_plan": f"短线轻仓 {_lot_plan_text(ref_equity * short_probe_pct / 100.0, s['close'], pct_label=f'{short_probe_pct:.0f}%')}，次日不强即兑现",
            }
        )

    for s in pullback_raw[:3]:
        code = s["stock_code"]
        if code in seen_short:
            continue
        seen_short.add(code)
        short_cards.append(
            {
                "track": "短线弹性轨",
                "playbook": "断板分歧弱转强",
                "stock_code": code,
                "short_name": s["short_name"],
                "industry": s["industry"],
                "close": s["close"],
                "change_pct": s["change_pct"],
                "amount_yi": round(s["amount"] / 1e8, 1),
                "today_flow_yi": round((s["main_net_inflow"] or 0.0) / 1e8, 2),
                "logic_price_match": f"首分歧强承接：10日 {s['change_10d'] or 0:+.1f}%，今日换手 {s['turnover_ratio'] or 0:.1f}% 收 {s['change_pct']:+.2f}%（日内最低 {s['low'] or s['close']:.2f} 拉回）",
                "watch_decision": "跟踪",
                "trade_decision": f"仅开盘弱转强交易{relay_gate}",
                "trigger_condition": f"竞价不盲追；开盘 15 分钟迅速翻红站稳均价线且突破 {s['high'] or s['close']:.2f} 附近确认弱转强",
                "invalidation_condition": f"低开补跌破今日低点 {s['low'] or s['close']*0.95:.2f} 放弃；次日冲高不封板即落袋",
                "position_plan": f"短线轻仓 {_lot_plan_text(ref_equity * (short_probe_pct * 0.8) / 100.0, s['close'], pct_label=f'{short_probe_pct*0.8:.0f}%')}，快进快出 T+1/T+2",
            }
        )
        if len(short_cards) >= 5:
            break

    for s in relay_raw[:2]:
        code = s["stock_code"]
        if code in seen_short or len(short_cards) >= 6:
            continue
        seen_short.add(code)
        short_cards.append(
            {
                "track": "短线弹性轨",
                "playbook": "换手高度情绪锚",
                "stock_code": code,
                "short_name": s["short_name"],
                "industry": s["industry"],
                "close": s["close"],
                "change_pct": s["change_pct"],
                "amount_yi": round(s["amount"] / 1e8, 1),
                "today_flow_yi": round((s["main_net_inflow"] or 0.0) / 1e8, 2),
                "logic_price_match": f"高度情绪标尺：{s['board_style']}涨停，5日 {s['change_5d'] or 0:+.1f}%，成交 {s['amount']/1e8:.1f} 亿，主力 {_fmt_yi(s['main_net_inflow'], signed=True)}",
                "watch_decision": "情绪风向标",
                "trade_decision": "仅作温度计/高风偏轻仓换手" if meltdown_cnt >= 3 else "换手分歧晋级观察",
                "trigger_condition": "开盘不核按钮且换手承接转强（核按钮源头同步止跌）",
                "invalidation_condition": "早盘高开低走翻绿或板块跟风掉队即放弃",
                "position_plan": "默认 0% 仅作情绪标尺；若情绪转暖最多轻仓 5%–8%",
            }
        )

    # Build Avoid / Pre-empted & Meltdown list (0% position)
    avoid_cards: list[dict[str, Any]] = []
    seen_avoid: set[str] = set()
    for l in mainline_ladders:
        if "抢先手" in l["expectation_state"]:
            for c in (l.get("limit_up_anchors") or [])[:1] + (l.get("capacity_cores") or [])[:2]:
                if c["stock_code"] in seen_avoid:
                    continue
                seen_avoid.add(c["stock_code"])
                avoid_cards.append(
                    {
                        "track": "排雷轨",
                        "reason_tag": "已被抢先手/防兑现",
                        "stock_code": c["stock_code"],
                        "short_name": c["short_name"],
                        "industry": l["industry"],
                        "close": c["close"],
                        "change_pct": c["change_pct"],
                        "logic_price_match": f"透支预警：板块盘中已拉升（回落仅 {l['median_fade_pct']:.1f}%）而催化在收盘后集中落地，明早高开易成兑现口",
                        "watch_decision": "仅作观察",
                        "trade_decision": "不交易（0 仓位）",
                        "position_plan": "0 元（0%）",
                    }
                )
    for m in (regime.get("meltdown_anchors") or [])[:4]:
        if m["stock_code"] in seen_avoid:
            continue
        seen_avoid.add(m["stock_code"])
        avoid_cards.append(
            {
                "track": "排雷轨",
                "reason_tag": "核按钮/主力出逃",
                "stock_code": m["stock_code"],
                "short_name": m["short_name"],
                "industry": m["industry"],
                "close": None,
                "change_pct": m["change_pct"],
                "logic_price_match": f"剧烈失血：今日 {m['change_pct']:+.2f}%、成交 {m['amount_yi']:.1f} 亿、主力 {m['main_yi']:+.2f} 亿，属亏钱效应源头",
                "watch_decision": "仅作止跌温度计",
                "trade_decision": "禁止左侧接飞刀（0 仓位）",
                "position_plan": "0 元（0%）",
            }
        )

    return {
        "steady_main_wave": steady_cards,
        "short_term_elastic": short_cards,
        "avoid_list": avoid_cards[:6],
    }


def build_tactical_review(
    engine: Engine,
    review_date: str,
    *,
    digest: Mapping[str, Any] | None = None,
    context: Mapping[str, Any] | None = None,
    mainline_radar: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build complete dual-track tactical review packet strictly bounded to ``review_date``."""
    snapshots = _load_day_snapshots(engine, review_date)
    if not snapshots:
        return {
            "schema_version": SCHEMA_VERSION,
            "review_date": review_date,
            "status": "EMPTY",
            "markdown": "",
        }
    snap_by_code = {s["stock_code"]: s for s in snapshots}
    prev_date = _load_previous_trade_date(engine, review_date)
    prev_total_amt = _load_prev_total_amount(engine, prev_date, digest)
    news_items = _load_day_news(engine, review_date, context)

    regime = _analyze_market_regime(snapshots, prev_total_amt)
    holdings = _build_holdings_review(engine, review_date, snap_by_code, snapshots, news_items)
    ladders = _build_mainline_ladders(snapshots, news_items)
    holding_codes = {item["stock_code"] for item in holdings.get("items") or []}
    action_board = _build_action_board(
        engine,
        review_date,
        snapshots,
        ladders,
        regime,
        holdings.get("total_equity_yuan") or 0.0,
        holding_codes,
    )

    payload: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "review_date": review_date,
        "status": "READY",
        "market_regime": regime,
        "holdings_review": holdings,
        "mainline_ladders": ladders,
        "action_board": action_board,
        "compliance_note": COMPLIANCE_NOTE,
    }
    payload["markdown"] = render_tactical_review_markdown(payload)
    return payload


def render_tactical_review_markdown(tactical: Mapping[str, Any]) -> str:
    """Render dual-track tactical review into concise, trader-ready Markdown."""
    if not isinstance(tactical, Mapping) or tactical.get("status") != "READY":
        return ""

    r_date = str(tactical.get("review_date") or "")
    regime = tactical.get("market_regime") or {}
    alloc = regime.get("track_allocation") or {}
    holdings = tactical.get("holdings_review") or {}
    ladders = tactical.get("mainline_ladders") or []
    board = tactical.get("action_board") or {}

    lines: list[str] = [f"## 🎯 双轨实战复盘与明日计划（{r_date}）", ""]

    # 1. Market Ecology & Dual-Track Allocation
    delta_txt = (
        f"（较前日 {regime['amount_delta_yi']:+.0f} 亿 / {regime['amount_delta_pct']:+.1f}%）"
        if regime.get("amount_delta_yi") is not None and regime.get("amount_delta_pct") is not None
        else ""
    )
    lines.append(f"### 1. 市场生态定性与双轨仓位配比：**{regime.get('regime_label', '结构分化')}**")
    lines.append(
        f"- **盘面体温**：两市成交 **{regime.get('total_amount_yi', 0):.0f} 亿**{delta_txt}｜"
        f"涨跌 **{regime.get('up_count', 0)} / {regime.get('down_count', 0)}**｜"
        f"涨停 **{regime.get('limit_up_count', 0)}** / 跌停 **{regime.get('limit_down_count', 0)}**"
    )
    lines.append(
        f"- **双轨建议配比**：稳健主升轨 **{alloc.get('steady_track_pct', '45%–60%')}**（单票上限 `{alloc.get('steady_single_cap_pct', 20)}%`）＋ "
        f"短线弹性轨 **{alloc.get('short_track_pct', '15%–25%')}**（单票上限 `{alloc.get('short_single_cap_pct', 10)}%`）｜"
        f"机动现金底线 **`{alloc.get('cash_floor_pct', 20)}%`**（{alloc.get('summary', '')}）"
    )
    if regime.get("active_playbooks"):
        lines.append("- **当前生效打法**：" + "；".join(regime["active_playbooks"]))
    if regime.get("caution_playbooks"):
        lines.append("- **当前避坑/收缩**：" + "；".join(regime["caution_playbooks"]))
    meltdowns = regime.get("meltdown_anchors") or []
    if meltdowns:
        m_txt = "、".join(
            f"{m['short_name']}({m['change_pct']:+.1f}%, {m['amount_yi']:.0f}亿, 主力{m['main_yi']:+.1f}亿)"
            for m in meltdowns[:4]
        )
        lines.append(f"- **亏钱效应温度计（明日先看是否止跌）**：{m_txt}")

    # 2. Holdings 5-Dimension Diagnosis
    h_items = holdings.get("items") or []
    lines.extend(["", "### 2. 实盘持仓逐股五维精拆与明日剧本"])
    if not h_items:
        lines.append("- 当前 `st_user_portfolio` 无在持仓位。")
    else:
        cash_note = (
            f"可用现金 `{_fmt_wan(holdings.get('cash_yuan'))}`，总资产 `{_fmt_wan(holdings.get('total_equity_yuan'))}`"
            if holdings.get("cash_yuan") is not None
            else f"持仓总市值 `{_fmt_wan(holdings.get('total_mv_yuan'))}`（账户现金未入库，下方占比按持仓总市值基准计算）"
        )
        lines.append(f"> 持仓共 **{len(h_items)}** 只｜{cash_note}")
        lines.append("")
        lines.append("| 股票 | 角色 / 仓位 | 成本 / 今收 / 浮盈亏 | 逻辑×量价匹配 | 跟踪 / 交易结论 | 仓位与明日核心动作 |")
        lines.append("| :--- | :--- | :--- | :--- | :--- | :--- |")
        for h in h_items:
            t1_tag = "（T+1明解锁）" if h.get("t1_locked") else ""
            lines.append(
                f"| **{h['stock_code']} {h['short_name']}** | {h['track_role']} / {h['weight_pct']:.1f}%（{_fmt_wan(h['market_value_yuan'])}） | "
                f"{h['cost_price']:.3f} / {h['close']:.2f}（{h['pnl_pct']:+.1f}%）{t1_tag} | "
                f"{h['logic_price_match']} | {h['watch_decision']} · {h['trade_decision']} | {h['position_plan']} |"
            )
        lines.append("")
        for h in h_items:
            fin = h.get("finance") or {}
            fl = h.get("flow") or {}
            kl = h.get("kline") or {}
            fin_line = (
                f"{fin.get('report_type', '')} 营收{_fmt_yi(fin.get('rev_yuan'))}({fin.get('rev_yoy', 0):+.1f}%)、"
                f"净利{_fmt_yi(fin.get('np_yuan'), signed=True)}({fin.get('np_yoy', 0):+.1f}%)、"
                f"负债率{fin.get('debt_ratio', 0):.1f}%（{'；'.join(fin.get('flags') or [fin.get('risk_level', '中性')])}）"
                if fin.get("np_yuan") is not None
                else "库内暂缺最新财报，入场前请核对公告原文"
            )
            peak = fl.get("peak_day")
            peak_txt = f"；15日峰值吸筹 {peak['date']}({_fmt_yi(peak['main_yuan'], signed=True)})" if peak else ""
            daily_txt = " / ".join(f"{d['date'][5:]} {_fmt_yi(d['main_yuan'], signed=True)}" for d in (fl.get("daily_5d") or [])[:5])
            ma_bits = " / ".join(
                f"{lbl} {kl[k]:.2f}" for lbl, k in (("MA5", "ma5"), ("MA20", "ma20"), ("MA60", "ma60"), ("MA120", "ma120")) if kl.get(k) is not None
            )
            lines.append(f"#### {h['stock_code']} {h['short_name']}（{h['shares']:,} 股，成本 `{h['cost_price']:.3f}`，今收 `{h['close']:.2f}`）")
            lines.append(f"- **财报底色**：{fin_line}")
            lines.append(f"- **主力账本**：5日 `{_fmt_yi(fl.get('sum5_yuan', 0), signed=True)}` / 10日 `{_fmt_yi(fl.get('sum10_yuan', 0), signed=True)}`（{daily_txt or '无逐日流水'}）{peak_txt}")
            lines.append(f"- **均线与关口**：`{kl.get('ma_state', '—')}`（{ma_bits or '样本不足'}）｜支撑 `{h['support_price']:.2f}` / 止损线 `{h['stop_price']:.2f}` / 阻力 `{h['resistance_price']:.2f}`")
            cat_parts: list[str] = []
            if h.get("peers"):
                cat_parts.append("同行对比：" + "、".join(h["peers"]))
            if h.get("notices"):
                cat_parts.append("当日公告：" + "；".join(n["title"] for n in h["notices"]))
            if h.get("post_close_catalysts"):
                cat_parts.append("盘后催化：" + "；".join(h["post_close_catalysts"]))
            if h.get("negative_catalysts"):
                cat_parts.append("负向提示：" + "；".join(h["negative_catalysts"]))
            if cat_parts:
                lines.append("- **催化与映射**：" + "｜".join(cat_parts))
            for sc in h.get("scenarios") or []:
                lines.append(f"  - {sc}")

    # 3. Mainline Ladders & Pre-empted vs True Repair
    if ladders:
        lines.extend(["", "### 3. 核心主线个股梯队与“抢先手 vs 真修复”判别"])
        for lad in ladders:
            lines.append(
                f"- **{lad['industry']}〔{lad['expectation_state']}〕**："
                f"成交 `{lad['total_amount_yi']:.0f} 亿` / 主力 `{lad['total_flow_yi']:+.1f} 亿` / "
                f"中位涨跌 `{lad['median_change_pct']:+.2f}%` / 中位回落 `{lad['median_fade_pct']:.1f}%` / 涨停 `{lad['limit_up_count']}` 家"
            )
            if lad.get("limit_up_anchors"):
                lu_txt = "、".join(
                    f"{x['short_name']}({x['stock_code']}, {x['board_style']}, 主力{x['main_yi']:+.1f}亿)"
                    for x in lad["limit_up_anchors"][:3]
                )
                lines.append(f"  - 涨停标尺：{lu_txt}")
            if lad.get("capacity_cores"):
                co_txt = "、".join(
                    f"{x['short_name']}({x['stock_code']}, {x['change_pct']:+.1f}%, 主力{x['main_yi']:+.1f}亿)"
                    for x in lad["capacity_cores"][:3]
                )
                lines.append(f"  - 核心中军：{co_txt}")
            if lad.get("avoid_in_line"):
                av_txt = "、".join(
                    f"{x['short_name']}({x['change_pct']:+.1f}%, 回落{x['fade_pct']:.1f}%, 主力{x['main_yi']:+.1f}亿)"
                    for x in lad["avoid_in_line"][:3]
                )
                lines.append(f"  - 同线排雷：{av_txt}")
            if lad.get("post_close_catalysts"):
                lines.append("  - 盘后催化：" + "；".join(lad["post_close_catalysts"]))

    # 4. Dual-Track Unified Four-Question Action Board
    steady = board.get("steady_main_wave") or []
    short_t = board.get("short_term_elastic") or []
    avoid = board.get("avoid_list") or []
    lines.extend(["", "### 4. 双轨明日实战决策表（逻辑×量价 · 跟踪 · 交易 · 分轨仓位）"])
    lines.append("| 轨道 / 打法 | 标的 | 逻辑×量价匹配 | 跟踪 / 交易 | 触发条件与止损 | 建议仓位（金额在前、数量在后） |")
    lines.append("| :--- | :--- | :--- | :--- | :--- | :--- |")
    for row in [*steady, *short_t]:
        lines.append(
            f"| **{row['track']}** · {row['playbook']} | **{row['stock_code']} {row['short_name']}**（{row['close']:.2f}, {row['change_pct']:+.1f}%） | "
            f"{row['logic_price_match']} | {row['watch_decision']} / {row['trade_decision']} | "
            f"触发：{row['trigger_condition']}｜失效：{row['invalidation_condition']} | {row['position_plan']} |"
        )
    for row in avoid:
        lines.append(
            f"| **排雷轨** · {row['reason_tag']} | {row['stock_code']} {row['short_name']} | "
            f"{row['logic_price_match']} | {row['watch_decision']} / {row['trade_decision']} | — | {row['position_plan']} |"
        )

    lines.extend(["", f"> {tactical.get('compliance_note') or COMPLIANCE_NOTE}"])
    return "\n".join(lines)
