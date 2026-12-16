# -*- coding: utf-8 -*-
"""Single-source vetted tactical daily review:
1) Market ecology & strategy switches (steady vs short-term dual-track budget),
2) Holdings 5D diagnosis & tomorrow 3 scenarios,
3) Mainline ladders & pre-empted vs true-repair checks,
4) Formal strategy pool review vetting & account hard slot cap (0-2 executable buys),
5) Non-strategy ecology scouting / incubation zone (watch-only, 0 buy authority).

Design principles:
- Strictly point-in-time (PIT) bounded to ``review_date``; zero lookahead and zero
  fabricated prices, cash balances, or earnings.
- Single tradeable signal source: ONLY formal strategy / daily-pool outputs may
  receive executable buy slots after passing review veto gates. Unbacktested
  tape discoveries are strictly quarantined in ``ecology_scouting`` (watch-only).
- Always formats sizing with amount FIRST and 100-share lots SECOND.
- Read-only research/review packet; never triggers automated order submission.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
import json
import logging
import math
import os
from typing import Any, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine

from biz.review.mainline_radar import match_theme_families

logger = logging.getLogger(__name__)

SCHEMA_VERSION = "probiga.tactical-review.v2"
COMPLIANCE_NOTE = (
    "以上为基于已闭市数据的客观复盘与策略审查参考，不触发自动下单；"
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

_NEGATIVE_NEWS_WORDS = (
    "下架", "违规", "整改", "立案", "问询", "处罚",
    "下调目标价", "下调至", "减持", "预亏", "暴雷", "暂停北美部分工厂",
)
_NOTICE_VETO_WORDS = ("减持", "立案", "问询", "处罚", "退市", "警示", "违规", "预亏", "冻结", "诉讼")
_DOMESTIC_PRIORITY_WORDS = (
    "财政部", "发改委", "工信部", "央行", "证监会", "金融监管", "消费税",
    "苹果", "华为", "人形机器人", "松延动力", "亦庄", "电网", "特高压",
    "六张网", "微短剧", "deepseek", "昇腾", "算力",
)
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
    """Read optional configured/saved account cash or equity without ever fabricating balances."""
    from server.common.account_cash import read_account_cash

    env_equity = _num(os.environ.get("PROBIGA_ACCOUNT_EQUITY"))
    cash_info = read_account_cash()
    saved_cash = cash_info.get("available_cash_yuan")
    if saved_cash is not None and saved_cash >= 0:
        equity = max(holdings_mv + saved_cash, env_equity or 0.0)
        src = "configured_cash" if cash_info.get("source") == "env" else "saved_account_cash"
        return float(saved_cash), equity, src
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
    if not rows:
        # daily_review may run before stock_snapshot_daily (18:25) finishes;
        # fall back to the already-verified same-day K-line + flow + industry tables.
        from server.common.batch_db import routed_read_engine

        kline_sql = (
            f"SELECT {_hint(engine, 10000)}"
            "stock_code, short_name, open, high, low, close, pre_close, change_pct, "
            "volume, amount, turnover_ratio "
            "FROM sm_stock_kline WHERE trade_date = :d AND k_type = 1 AND adjust_type = 0"
        )
        rows = _safe_rows(routed_read_engine(kline_sql, engine), kline_sql, {"d": review_date})
        if rows:
            flow_rows = _safe_rows(
                engine,
                f"SELECT {_hint(engine, 6000)}"
                "stock_code, main_net_inflow, max_net_inflow, lg_net_inflow "
                "FROM sm_stock_capital_flow_daily WHERE trade_date = :d",
                {"d": review_date},
            )
            flow_by_code = {str(r.get("stock_code") or "").strip().zfill(6): r for r in flow_rows}
            ind_rows = _safe_rows(
                engine,
                f"SELECT {_hint(engine, 4000)}"
                "stock_code, industry_name FROM si_industry_sw WHERE industry_type = '申万一级'",
            )
            ind_by_code = {str(r.get("stock_code") or "").strip().zfill(6): str(r.get("industry_name") or "").strip() for r in ind_rows}
            for r in rows:
                c = str(r.get("stock_code") or "").strip().zfill(6)
                fl = flow_by_code.get(c)
                if fl:
                    r["main_net_inflow"] = fl.get("main_net_inflow")
                    r["max_net_inflow"] = fl.get("max_net_inflow")
                    r["lg_net_inflow"] = fl.get("lg_net_inflow")
                if c in ind_by_code and not r.get("industry"):
                    r["industry"] = ind_by_code[c]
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
        low = title.lower()
        if any(nw in low for nw in _US_NOISE_WORDS):
            continue
        seen.add(title)
        pub = str(ev.get("publish_time") or ev.get("published_at") or "")[:19]
        items.append(
            {
                "title": title[:160],
                "source": str(ev.get("source") or "资讯"),
                "publish_time": pub,
                "is_post_close": pub[11:16] >= "15:00" if len(pub) >= 16 else False,
                "priority": 1 if any(pw in low for pw in _DOMESTIC_PRIORITY_WORDS) else 0,
            }
        )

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
    items.sort(
        key=lambda x: (x.get("priority", 0), 1 if x.get("is_post_close") else 0, x.get("publish_time", "")),
        reverse=True,
    )
    return items


def _load_stock_notices(
    engine: Engine, codes: Sequence[str], review_date: str
) -> dict[str, list[dict[str, str]]]:
    clean = list(dict.fromkeys(str(c).strip().zfill(6) for c in codes if c))
    if not clean:
        return {}
    grouped: dict[str, list[dict[str, str]]] = defaultdict(list)
    for idx in range(0, len(clean), 15):
        chunk = clean[idx : idx + 15]
        binds, params = _in_binds(chunk, "n")
        params["d"] = review_date
        rows = _safe_rows(
            engine,
            f"SELECT {_hint(engine, 5000)}stock_code, title, column_name, source_time "
            f"FROM si_notice_eastmoney "
            f"WHERE notice_date = :d AND stock_code IN ({binds}) "
            "AND title IS NOT NULL AND title <> '' "
            "ORDER BY source_time DESC LIMIT 40",
            params,
        )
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


def _load_formal_strategy_candidates(
    engine: Engine, review_date: str
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Read ProBigA's formal strategy/pool outputs strictly on ``review_date`` (zero lookahead)."""
    by_code: dict[str, dict[str, Any]] = {}
    source_status: dict[str, Any] = {}

    def _register(
        code: str,
        *,
        name: str,
        source_label: str,
        strategy_key: str,
        score: float | None,
        reason: str = "",
        entry_low: float | None = None,
        entry_high: float | None = None,
        stop_loss: float | None = None,
        tier: int = 1,
    ) -> None:
        c = str(code or "").strip().zfill(6)
        if not c or len(c) != 6 or _is_bse(c):
            return
        cur = by_code.get(c)
        tag = f"{source_label}:{strategy_key}" if strategy_key else source_label
        if cur is None:
            by_code[c] = {
                "stock_code": c,
                "short_name": str(name or "").strip(),
                "sources": [tag],
                "primary_source": source_label,
                "strategy_key": strategy_key or source_label,
                "strategy_score": score,
                "strategy_reason": reason[:140],
                "strategy_entry_low": entry_low,
                "strategy_entry_high": entry_high,
                "strategy_stop_loss": stop_loss,
                "source_tier": tier,
            }
        else:
            if tag not in cur["sources"]:
                cur["sources"].append(tag)
            if not cur["short_name"] and name:
                cur["short_name"] = str(name).strip()
            if tier < cur["source_tier"]:
                cur["primary_source"] = source_label
                cur["strategy_key"] = strategy_key or source_label
                cur["source_tier"] = tier
                if score is not None:
                    cur["strategy_score"] = score
            if entry_low is not None and cur["strategy_entry_low"] is None:
                cur["strategy_entry_low"] = entry_low
                cur["strategy_entry_high"] = entry_high
                cur["strategy_stop_loss"] = stop_loss

    # Source 1: QMT formal strategy engine (st_qmt_strategy_result)
    qmt_rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 4000)}run_uid, status, result_json "
        "FROM st_qmt_strategy_result WHERE trade_date = :d ORDER BY run_uid DESC LIMIT 1",
        {"d": review_date},
    )
    if qmt_rows:
        q_status = str(qmt_rows[0].get("status") or "").upper()
        q_count = 0
        if q_status and q_status != "DATA_BLOCKED":
            raw_rj = qmt_rows[0].get("result_json")
            rj = json.loads(raw_rj) if isinstance(raw_rj, str) and raw_rj.strip() else (raw_rj or {})
            for sr in (rj.get("strategy_rows") or []) if isinstance(rj, dict) else []:
                skey = str(sr.get("strategy_key") or sr.get("name") or "qmt_strategy")
                for pick in sr.get("selected") or []:
                    if not isinstance(pick, Mapping):
                        continue
                    _register(
                        pick.get("stock_code") or pick.get("code") or "",
                        name=str(pick.get("stock_name") or pick.get("short_name") or ""),
                        source_label="QMT正式策略",
                        strategy_key=skey,
                        score=_num(pick.get("score") or pick.get("effective_score"), 2),
                        reason=str(pick.get("reason") or ""),
                        tier=1,
                    )
                    q_count += 1
        source_status["qmt_strategy"] = {"status": q_status or "UNKNOWN", "count": q_count}
    else:
        source_status["qmt_strategy"] = {"status": "MISSING", "count": 0}

    # Source 2: Strategy Center signals (st_strategy_center_signal)
    sc_rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 4000)}stock_code, stock_name, strategy_key, effective_score, "
        "gate_status, gate_reason, entry_low, entry_high, stop_loss "
        "FROM st_strategy_center_signal "
        "WHERE trade_date = :d AND signal_direction = 'BUY' AND signal_status = 'READY' "
        "ORDER BY effective_score DESC LIMIT 30",
        {"d": review_date},
    )
    for r in sc_rows:
        _register(
            r.get("stock_code") or "",
            name=str(r.get("stock_name") or ""),
            source_label="策略中心",
            strategy_key=str(r.get("strategy_key") or ""),
            score=_num(r.get("effective_score"), 2),
            reason=str(r.get("gate_reason") or r.get("gate_status") or ""),
            entry_low=_num(r.get("entry_low"), 2),
            entry_high=_num(r.get("entry_high"), 2),
            stop_loss=_num(r.get("stop_loss"), 2),
            tier=1,
        )
    source_status["strategy_center"] = {"status": "READY" if sc_rows else "EMPTY", "count": len(sc_rows)}

    # Source 3: Strategy Pool Snapshot (st_strategy_pool_snapshot)
    sp_rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 4000)}stock_code, stock_name, dominant_strategy, opportunity_score, gate_status "
        "FROM st_strategy_pool_snapshot WHERE trade_date = :d ORDER BY rank_no ASC LIMIT 30",
        {"d": review_date},
    )
    for r in sp_rows:
        _register(
            r.get("stock_code") or "",
            name=str(r.get("stock_name") or ""),
            source_label="策略快照池",
            strategy_key=str(r.get("dominant_strategy") or ""),
            score=_num(r.get("opportunity_score"), 2),
            reason=str(r.get("gate_status") or ""),
            tier=2,
        )
    source_status["strategy_pool_snapshot"] = {"status": "READY" if sp_rows else "EMPTY", "count": len(sp_rows)}

    # Source 4: Daily Screener Candidate Pool (st_screener_candidate_pool: midcap_first_board_relay + low_chase_coil_flow + daily_pool)
    dp_rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 4000)}stock_code, stock_name, source, screen_name, score, reason "
        "FROM st_screener_candidate_pool "
        "WHERE as_of_date = :d AND status = 'PUBLISHED' "
        "ORDER BY CASE "
        "WHEN screen_name IN ('midcap_first_board_relay', 'low_chase_coil_flow') "
        "  OR source IN ('midcap_first_board_relay', 'low_chase_coil_flow') THEN 0 ELSE 1 END, "
        "score DESC LIMIT 40",
        {"d": review_date},
    )
    coil_count = 0
    relay_count = 0
    daily_count = 0
    for r in dp_rows:
        src = str(r.get("source") or "").strip()
        sname = str(r.get("screen_name") or "").strip()
        if sname == "midcap_first_board_relay" or src == "midcap_first_board_relay":
            relay_count += 1
            _register(
                r.get("stock_code") or "",
                name=str(r.get("stock_name") or ""),
                source_label="中小盘首板接力(OOS+11.50%)",
                strategy_key="midcap_first_board_relay",
                score=_num(r.get("score"), 3),
                reason=str(r.get("reason") or ""),
                tier=1,
            )
        elif sname == "low_chase_coil_flow" or src == "low_chase_coil_flow":
            coil_count += 1
            _register(
                r.get("stock_code") or "",
                name=str(r.get("stock_name") or ""),
                source_label="低位温和吸筹策略(OOS+1.25%)",
                strategy_key="low_chase_coil_flow",
                score=_num(r.get("score"), 3),
                reason=str(r.get("reason") or ""),
                tier=1,
            )
        else:
            daily_count += 1
            _register(
                r.get("stock_code") or "",
                name=str(r.get("stock_name") or ""),
                source_label="每日策略票池",
                strategy_key=sname or src or "daily_pool",
                score=_num(r.get("score"), 3),
                reason=str(r.get("reason") or ""),
                tier=2,
            )
    source_status["midcap_first_board_relay"] = {"status": "READY" if relay_count else "EMPTY", "count": relay_count}
    source_status["low_chase_coil_flow"] = {"status": "READY" if coil_count else "EMPTY", "count": coil_count}
    source_status["daily_pool"] = {"status": "READY" if daily_count else "EMPTY", "count": daily_count}

    ordered = sorted(
        by_code.values(),
        key=lambda x: (x["source_tier"], -len(x["sources"]), -(x["strategy_score"] or 0.0)),
    )
    return ordered, source_status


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

    total_yi = round(total_amt / 1e8, 1)
    delta_yi = round(amt_delta / 1e8, 1) if amt_delta is not None else None
    shrinking = (delta_yi is not None and delta_yi <= -1000.0) or (amt_delta_pct is not None and amt_delta_pct <= -8.0)
    expanding = (delta_yi is not None and delta_yi >= 1000.0) or (amt_delta_pct is not None and amt_delta_pct >= 8.0)
    up_ratio = up_cnt / max(1, up_cnt + down_cnt)

    if len(ld_rows) >= 25 or (up_ratio < 0.25 and len(meltdown_anchors) >= 8):
        regime_key = "ICE_FREEZE"
        regime_label = "退潮冰点防守期"
        switches = {
            "steady_trend": "关闭（严禁新开仓，仅管老仓止损）",
            "short_elastic": "关闭（核按钮扩散，禁止接力/抱团）",
            "event_repair": "仅观察冰点最先反核锚",
        }
        allocation = {
            "steady_track_pct": "20%–35%",
            "steady_single_cap_pct": 15,
            "short_track_pct": "0%",
            "short_single_cap_pct": 0,
            "cash_floor_pct": 60,
            "summary": "冰点防守：所有新开仓策略开关关闭，只处理持仓减负与止损",
        }
    elif shrinking and len(hugging_active) >= 4 and len(meltdown_anchors) >= 3:
        regime_key = "SHRINK_HUGGING"
        regime_label = "缩量分化 · 容量抱团汰弱留强 + 局部主线轮动"
        switches = {
            "steady_trend": "开启（限分歧回踩低吸，严禁缩量追突破）",
            "short_elastic": "限控开启（只做抱团活口/弱转强，先盯核按钮锚止跌）",
            "event_repair": "开启（只做盘中洗盘+盘后未定价催化，一票否决抢先手）",
        }
        allocation = {
            "steady_track_pct": "45%–60%",
            "steady_single_cap_pct": 25,
            "short_track_pct": "15%–25%",
            "short_single_cap_pct": 10,
            "cash_floor_pct": 20,
            "summary": "稳健主升底仓与短线轻仓并行，严守 ≥20% 机动现金并一票否决抢先手陷阱",
        }
    elif expanding and up_ratio >= 0.55 and len(ld_rows) <= 10:
        regime_key = "EXPAND_TREND"
        regime_label = "放量增量进攻 · 主升与情绪共振"
        switches = {
            "steady_trend": "全开（允许右侧放量突破主升，可给重仓）",
            "short_elastic": "开启（换手高度接力 + 20cm 弹射套利）",
            "event_repair": "开启（新主线首日发酵可顺势参与）",
        }
        allocation = {
            "steady_track_pct": "55%–70%",
            "steady_single_cap_pct": 25,
            "short_track_pct": "15%–25%",
            "short_single_cap_pct": 12,
            "cash_floor_pct": 10,
            "summary": "放量增量期可提高稳健主升重仓比例，辅以短线弹性仓吃加速段",
        }
    elif len(relay_active) >= 5 and len(ld_rows) <= 8:
        regime_key = "RELAY_ACTIVE"
        regime_label = "情绪连板活跃 · 题材高度接力期"
        switches = {
            "steady_trend": "开启（主线中军低吸跟随）",
            "short_elastic": "全开（换手高度龙头晋级 + 断板弱转强）",
            "event_repair": "开启（催化首日快进快出）",
        }
        allocation = {
            "steady_track_pct": "40%–55%",
            "steady_single_cap_pct": 20,
            "short_track_pct": "20%–30%",
            "short_single_cap_pct": 12,
            "cash_floor_pct": 20,
            "summary": "适当提高短线弹性轨权重，同时保留稳健主升底仓平滑波动",
        }
    else:
        regime_key = "STOCK_ROTATION"
        regime_label = "存量结构轮动 · 精选主线分歧与预期差"
        switches = {
            "steady_trend": "开启（仅做低位蓄势分歧低吸，控单票上限）",
            "short_elastic": "限控开启（轻仓快进快出，绝不熬成中线）",
            "event_repair": "开启（严排已抢先手，只做正预期差）",
        }
        allocation = {
            "steady_track_pct": "40%–55%",
            "steady_single_cap_pct": 20,
            "short_track_pct": "15%–20%",
            "short_single_cap_pct": 10,
            "cash_floor_pct": 25,
            "summary": "存量轮动控总仓、留现金，策略信号须过复盘排雷再出手",
        }

    return {
        "regime_key": regime_key,
        "regime_label": regime_label,
        "total_amount_yi": total_yi,
        "amount_delta_yi": delta_yi,
        "amount_delta_pct": amt_delta_pct,
        "up_count": up_cnt,
        "down_count": down_cnt,
        "limit_up_count": len(lu_rows),
        "limit_down_count": len(ld_rows),
        "strategy_switches": switches,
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
        return {
            "count": 0,
            "total_mv_yuan": 0.0,
            "cash_yuan": None,
            "total_equity_yuan": 0.0,
            "holding_ratio_pct": 0.0,
            "cash_source": "empty",
            "industry_weights": {},
            "items": [],
        }

    codes = [str(r["stock_code"]).strip().zfill(6) for r in rows]
    klines = _load_kline_metrics(engine, codes, review_date, calendar_days=190, chunk_size=12, max_exec_ms=15000)
    flows = _load_capital_flows(engine, codes, review_date, days=15)
    finances = _load_finance_profiles(engine, codes, review_date)
    notices = _load_stock_notices(engine, codes, review_date)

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
    holding_ratio_pct = round(total_mv / equity_base * 100.0, 1) if cash_yuan is not None else 100.0
    ind_weights: dict[str, float] = defaultdict(float)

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
        if ind:
            ind_weights[ind] = round(ind_weights[ind] + weight_pct, 1)

        peers = [
            s for s in snapshots if ind and s["industry"] == ind and s["stock_code"] != code and s["amount"] >= 2e8
        ]
        peers.sort(key=lambda x: -(x["change_pct"] or -99.0))
        top_peers = [f"{p['short_name']}({p['change_pct']:+.2f}%)" for p in peers[:3]]

        direct_news = [n for n in news_items if name in n["title"] or code in n["title"]][:2]
        ind_news = _match_news_for_industry(ind, news_items) if ind else []
        post_close_pos = [n for n in ind_news if n["is_post_close"] and not any(w in n["title"] for w in _NEGATIVE_NEWS_WORDS)]
        neg_news = [n for n in [*direct_news, *ind_news] if any(w in n["title"] for w in _NEGATIVE_NEWS_WORDS)]

        ma5 = kl.get("ma5")
        ma20 = kl.get("ma20")
        ma120 = kl.get("ma120")
        ma_state = kl.get("ma_state") or "均线样本不足"
        sum5 = fl.get("sum5_yuan", 0.0)
        today_fl = fl.get("today_yuan", snap.get("main_net_inflow") or 0.0)

        if ma_state == "标准多头" and sum5 > 0 and (not fin or not fin["has_loss_or_severe_drop"]):
            match_grade = "逻辑量价匹配偏强"
            watch_decision = "必跟"
            trade_decision = "解冻控回撤/趋势持有" if t1_locked else "持有看突破/遇阻锁盈"
            track_role = "短线强势多头" if (snap.get("turnover_ratio") or 0) >= 8.0 else "稳健主升持仓"
        elif ma_state == "空头压制" or (pnl_pct <= -12.0 and fin and ("Q3单季失速" in " ".join(fin["flags"]) or "经营现金流连负" in " ".join(fin["flags"]))):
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

        trim_lots = max(1, (shares // 3) // 100) * 100 if shares >= 300 else shares
        t0_lots = max(1, (shares // 3) // 100) * 100 if shares >= 300 else shares
        stop_lots = max(1, (shares // 2) // 100) * 100 if shares >= 200 else shares
        trim_text = f"约 {trim_lots * res1 / 1e4:.2f} 万元（{trim_lots:,} 股）"
        t0_text = f"约 {t0_lots * sup1 / 1e4:.2f} 万元（{t0_lots:,} 股）"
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
                "fade_pct": snap.get("fade_pct") or 0.0,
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
        "holding_ratio_pct": holding_ratio_pct,
        "cash_source": cash_source,
        "industry_weights": dict(ind_weights),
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
        top_liquid = sorted(members, key=lambda x: -(x["amount"] or 0.0))[:6]
        lead_chgs = sorted((m["change_pct"] or 0.0) for m in top_liquid)
        lead_fades = sorted(m["fade_pct"] for m in top_liquid)
        lead_med_chg = lead_chgs[len(lead_chgs) // 2]
        lead_med_fade = lead_fades[len(lead_fades) // 2]
        lus = [m for m in members if m["limit_up"]]
        lds = [m for m in members if m["limit_down"] or (m["change_pct"] or 0.0) <= -6.0]
        ind_news = _match_news_for_industry(ind, news_items)
        post_news = [n for n in ind_news if n["is_post_close"] and not any(w in n["title"] for w in _NEGATIVE_NEWS_WORDS)]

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
    return [payload for _, _, payload in scored[:6]]


def _compute_account_slot_budget(
    regime: Mapping[str, Any],
    holdings: Mapping[str, Any],
) -> dict[str, Any]:
    """Compute hard executable new-buy slot cap from real regime + account holdings/cash."""
    alloc = regime.get("track_allocation") or {}
    regime_key = str(regime.get("regime_key") or "STOCK_ROTATION")
    total_mv = float(holdings.get("total_mv_yuan") or 0.0)
    cash_yuan = holdings.get("cash_yuan")
    total_equity = float(holdings.get("total_equity_yuan") or total_mv or 200_000.0)
    cash_floor_pct = float(alloc.get("cash_floor_pct") or 20.0)
    steady_probe_pct = min(10.0, float(alloc.get("steady_single_cap_pct") or 20.0) * 0.45)
    short_probe_pct = min(10.0, float(alloc.get("short_single_cap_pct") or 10.0))

    if regime_key == "ICE_FREEZE":
        return {
            "max_new_slots": 0,
            "deployable_yuan": 0.0,
            "steady_slot_yuan": 0.0,
            "short_slot_yuan": 0.0,
            "steady_probe_pct": 0.0,
            "short_probe_pct": 0.0,
            "reason": "退潮冰点防守期，强制关闭所有新增开仓名额（0 笔），专注老仓防守与止损。",
        }

    if cash_yuan is not None:
        min_reserve = max(total_equity * (cash_floor_pct / 100.0), cash_yuan * 0.45 if holdings.get("holding_ratio_pct", 0) >= 75 else 0.0)
        deployable = max(0.0, round(cash_yuan - min_reserve, 2))
        if cash_yuan >= 30_000 and deployable < 15_000:
            # Keep at least ~50% cash for T+0/defense, allow 1 small probe (~45-50% of cash) when cash >= 3万.
            deployable = round(cash_yuan * 0.48, 2)
        if deployable < 10_000:
            max_slots = 0
            reason = f"当前可用现金仅 {_fmt_wan(cash_yuan)}，扣除机动底仓后不足 1 万，硬卡 0 个新开仓名额（先由老仓腾出资金）。"
        elif deployable < 40_000 or holdings.get("holding_ratio_pct", 0) >= 75:
            max_slots = 1
            reason = (
                f"当前持仓占比 {holdings.get('holding_ratio_pct', 0):.1f}%、可用现金 {_fmt_wan(cash_yuan)}，"
                f"留足机动/做 T 资金后硬卡最多 **1** 个新开仓名额（单笔上限约 {_fmt_wan(deployable)}）。"
            )
        else:
            max_slots = 2
            reason = f"当前可用现金 {_fmt_wan(cash_yuan)} 较充裕，硬卡最多 **2** 个新开仓名额（稳健主升 + 短线弹性择优）。"
        steady_yuan = min(deployable, total_equity * steady_probe_pct / 100.0) if max_slots >= 1 else 0.0
        short_yuan = min(deployable, total_equity * short_probe_pct / 100.0) if max_slots >= 1 else 0.0
    else:
        # Cash not configured in DB; stay disciplined with hard 2-slot cap (<= 1 steady + <= 1 short).
        max_slots = 2
        steady_yuan = total_equity * steady_probe_pct / 100.0
        short_yuan = total_equity * short_probe_pct / 100.0
        deployable = steady_yuan + short_yuan
        reason = (
            f"账户现金未入库（按持仓市值 {_fmt_wan(total_mv)} 折算），"
            f"严格限制明日最多 **2** 个新开仓名额（单笔试仓 {steady_probe_pct:.0f}%–{short_probe_pct:.0f}%，绝不摊大饼）。"
        )

    return {
        "max_new_slots": max_slots,
        "deployable_yuan": round(deployable, 2),
        "steady_slot_yuan": round(steady_yuan, 2),
        "short_slot_yuan": round(short_yuan, 2),
        "steady_probe_pct": round(steady_probe_pct, 1),
        "short_probe_pct": round(short_probe_pct, 1),
        "reason": reason,
    }


def _vet_formal_strategy_candidates(
    engine: Engine,
    review_date: str,
    formal_candidates: Sequence[dict[str, Any]],
    source_status: Mapping[str, Any],
    snap_by_code: Mapping[str, dict[str, Any]],
    mainline_ladders: Sequence[dict[str, Any]],
    regime: Mapping[str, Any],
    holdings: Mapping[str, Any],
) -> dict[str, Any]:
    """Single tradeable signal gate: vet formal strategy candidates with review rules & hard slot cap."""
    slot_budget = _compute_account_slot_budget(regime, holdings)
    if not formal_candidates:
        return {
            "source_status": dict(source_status),
            "total_input_count": 0,
            "slot_budget": slot_budget,
            "approved_executable": [],
            "watch_only_overflow": [],
            "vetoed_by_review": [],
            "already_held": [],
        }

    holding_codes = {item["stock_code"] for item in holdings.get("items") or []}
    holding_ind_weights = holdings.get("industry_weights") or {}
    ladder_by_ind = {l["industry"]: l for l in mainline_ladders}
    meltdown_codes = {m["stock_code"] for m in regime.get("meltdown_anchors") or []}
    regime_key = str(regime.get("regime_key") or "STOCK_ROTATION")
    alloc = regime.get("track_allocation") or {}

    # Limit deep DB checks to top 16 formal candidates for bounded <3s latency.
    top_cands = list(formal_candidates[:16])
    codes = [c["stock_code"] for c in top_cands if c["stock_code"] not in holding_codes]
    flows = _load_capital_flows(engine, codes, review_date, days=5)
    finances = _load_finance_profiles(engine, codes, review_date)
    notices = _load_stock_notices(engine, codes, review_date)

    # Pre-vet obvious sector/finance/notice rejections BEFORE hitting sm_stock_kline!
    already_held: list[dict[str, Any]] = []
    vetoed: list[dict[str, Any]] = []
    pre_passed: list[tuple[dict[str, Any], dict[str, Any], str]] = []

    for cand in top_cands:
        code = cand["stock_code"]
        snap = snap_by_code.get(code)
        if not snap:
            continue
        name = snap["short_name"] or cand["short_name"] or code
        ind = snap["industry"]
        if code in holding_codes:
            already_held.append({"stock_code": code, "short_name": name, "sources": cand["sources"]})
            continue

        fl = flows.get(code) or {}
        fin = finances.get(code)
        nlist = notices.get(code) or []
        sum5 = fl.get("sum5_yuan", snap.get("main_net_inflow") or 0.0)
        lad = ladder_by_ind.get(ind)
        exp_state = lad["expectation_state"] if lad else ""

        # Classify candidate track from actual tape behavior
        is_short_style = bool(
            (snap.get("change_10d") or 0.0) >= 20.0
            or (snap.get("change_5d") or 0.0) >= 15.0
            or (snap.get("turnover_ratio") or 0.0) >= 12.0
            or snap["limit_up"]
        )
        track = "短线弹性轨" if is_short_style else "稳健主升轨"

        # Review Veto Gates (一票否决)
        veto_reasons: list[str] = []
        if regime_key == "ICE_FREEZE":
            veto_reasons.append("大盘处于退潮冰点防守期，关闭新增开仓")
        if "抢先手" in exp_state:
            veto_reasons.append(f"所属{ind}已被盘中抢先手（盘后催化落地，明早高开易兑现）")
        if "持续失血" in exp_state:
            veto_reasons.append(f"所属{ind}持续失血退潮")
        if code in meltdown_codes:
            veto_reasons.append("属于今日核按钮/剧烈失血源头")
        risk_notices = [n["title"] for n in nlist if any(w in n["title"] for w in _NOTICE_VETO_WORDS)]
        if risk_notices:
            veto_reasons.append(f"当日风险公告：{risk_notices[0][:40]}")
        if not is_short_style and fin and fin["has_loss_or_severe_drop"]:
            veto_reasons.append(f"稳健轨排除业绩硬伤（{'/'.join(fin['flags'][:2])}）")
        if not is_short_style and sum5 <= 0:
            veto_reasons.append(f"近5日主力净流出（{_fmt_yi(sum5, signed=True)}），量价背离")
        if is_short_style and snap["fade_pct"] >= 6.5 and (snap.get("main_net_inflow") or 0.0) < 0:
            veto_reasons.append(f"冲高回落 {snap['fade_pct']:.1f}% 且主力净流出，分歧承接偏弱")

        if veto_reasons:
            vetoed.append(
                {
                    "stock_code": code,
                    "short_name": name,
                    "industry": ind,
                    "track": track,
                    "close": snap["close"],
                    "change_pct": snap["change_pct"],
                    "sources": cand["sources"],
                    "strategy_score": cand["strategy_score"],
                    "veto_reason": "；".join(veto_reasons[:2]),
                    "watch_decision": "降级观察/排雷",
                    "trade_decision": "复盘一票否决（0 仓位）",
                    "position_plan": "0 元（0%）",
                }
            )
            continue
        pre_passed.append((cand, snap, track))

    # Fetch bounded klines ONLY for the pre-passed formal strategy candidates!
    steady_pass_codes = [c["stock_code"] for c, _, t in pre_passed if t == "稳健主升轨"][:8]
    short_pass_codes = [c["stock_code"] for c, _, t in pre_passed if t == "短线弹性轨"][:6]
    klines = _load_kline_metrics(
        engine, steady_pass_codes, review_date, calendar_days=105, chunk_size=12, max_exec_ms=15000
    )
    klines.update(
        _load_kline_metrics(
            engine, [c for c in short_pass_codes if c not in klines], review_date, calendar_days=35, chunk_size=12, max_exec_ms=10000
        )
    )

    # Second-stage kline/MA gate & ranking
    qualified: list[tuple[float, dict[str, Any]]] = []
    meltdown_cnt = len(regime.get("meltdown_anchors") or [])
    for cand, snap, track in pre_passed:
        code = cand["stock_code"]
        name = snap["short_name"] or cand["short_name"] or code
        ind = snap["industry"]
        kl = klines.get(code) or {}
        fl = flows.get(code) or {}
        fin = finances.get(code)
        sum5 = fl.get("sum5_yuan", snap.get("main_net_inflow") or 0.0)
        ma_state = kl.get("ma_state") or "均线样本不足"
        dist60 = kl.get("dist_hi60_pct")
        lad = ladder_by_ind.get(ind)
        exp_state = lad["expectation_state"] if lad else ""

        if track == "稳健主升轨":
            if ma_state in {"空头压制", "反抽临近MA60压制"}:
                vetoed.append(
                    {
                        "stock_code": code,
                        "short_name": name,
                        "industry": ind,
                        "track": track,
                        "close": snap["close"],
                        "change_pct": snap["change_pct"],
                        "sources": cand["sources"],
                        "strategy_score": cand["strategy_score"],
                        "veto_reason": f"均线结构未走顺（{ma_state}），暂不给稳健开仓名额，等站稳 MA60 再右侧看",
                        "watch_decision": "右侧观察",
                        "trade_decision": "暂不开仓（0 仓位）",
                        "position_plan": "0 元（0%）",
                    }
                )
                continue
            if dist60 is not None and dist60 > 18.0:
                vetoed.append(
                    {
                        "stock_code": code,
                        "short_name": name,
                        "industry": ind,
                        "track": track,
                        "close": snap["close"],
                        "change_pct": snap["change_pct"],
                        "sources": cand["sources"],
                        "strategy_score": cand["strategy_score"],
                        "veto_reason": f"距 60 日高点仍差 +{dist60:.1f}%，上方套牢盘偏重",
                        "watch_decision": "观察",
                        "trade_decision": "暂不开仓（0 仓位）",
                        "position_plan": "0 元（0%）",
                    }
                )
                continue

        # Resonance & portfolio correlation scoring
        res_score = (cand["strategy_score"] or 0.5) * 30.0
        resonance_note = ""
        if lad and any(k in exp_state for k in ("主线强化", "真修复", "强分歧")):
            res_score += 20.0
            resonance_note = f"与主线{ind}共振"
        if track == "稳健主升轨" and ma_state in {"标准多头", "均线粘合蓄势"}:
            res_score += 12.0
        if dist60 is not None and dist60 <= 5.0:
            res_score += 8.0
        if sum5 >= 2e8:
            res_score += 10.0

        corr_warn = ""
        if holding_ind_weights.get(ind, 0.0) >= 25.0:
            res_score -= 10.0
            corr_warn = f"（注意：与老仓同属{ind}，仓位宜再压半）"
        else:
            res_score += 4.0  # diversification bonus

        fin_txt = (
            f"{fin['report_type']}净利{_fmt_yi(fin['np_yuan'], signed=True)}"
            f"({fin['np_yoy']:+.0f}%)/负债{fin['debt_ratio']:.0f}%"
            if fin and fin.get("np_yuan") is not None and fin.get("np_yoy") is not None and fin.get("debt_ratio") is not None
            else "财报待核对原文"
        )

        if track == "稳健主升轨":
            low_buy = round(cand.get("strategy_entry_low") or max(kl.get("ma5") or snap["close"] * 0.985, snap["close"] * 0.98), 2)
            hi_buy = round(cand.get("strategy_entry_high") or snap["close"] * 0.995, 2)
            brk = round((kl.get("hi60") or kl.get("hi20") or snap["close"] * 1.03) * 1.002, 2)
            stop_p = round(cand.get("strategy_stop_loss") or min(kl.get("ma20") or snap["close"] * 0.955, snap["close"] * 0.96), 2)
            match_txt = (
                f"策略+复盘共振：{ma_state}，5日主力{_fmt_yi(sum5, signed=True)}（今{_fmt_yi(snap['main_net_inflow'], signed=True)}），{fin_txt}"
                + (f"，距60日高+{dist60:.1f}%" if dist60 is not None else "")
                + (f"，{resonance_note}" if resonance_note else "")
            )
            trigger_txt = f"缩量回踩 {low_buy:.2f}–{hi_buy:.2f} 低吸（不追高开），或放量站稳 {brk:.2f} 确认主升"
            invalid_txt = f"跌破 {stop_p:.2f} 止损"
            slot_yuan = slot_budget["steady_slot_yuan"]
            pct_lbl = f"试仓 {slot_budget['steady_probe_pct']:.0f}% / 主升上限 {alloc.get('steady_single_cap_pct', 20)}%"
            pos_txt = (
                f"{_lot_plan_text(slot_yuan, low_buy, pct_label=pct_lbl)}{corr_warn}"
                if slot_yuan > 0
                else "当前现金名额不足，暂只看不买"
            )
        else:
            ma5 = kl.get("ma5") or round(snap["close"] * 0.95, 2)
            gate_note = "（须核按钮锚止跌后再动手）" if meltdown_cnt >= 3 else ""
            match_txt = (
                f"短线策略命中：成交 {snap['amount']/1e8:.1f}亿、换手 {snap['turnover_ratio'] or 0:.1f}%、"
                f"5日主力{_fmt_yi(sum5, signed=True)}、10日 {snap['change_10d'] or 0:+.1f}%"
                + (f"，{resonance_note}" if resonance_note else "")
            )
            is_midcap_relay = (
                cand.get("strategy_key") == "midcap_first_board_relay"
                or any("midcap_first_board_relay" in str(s) for s in (cand.get("sources") or ()))
            )
            if is_midcap_relay:
                lo_open = round(snap["close"] * 1.005, 2)
                hi_open = round(snap["close"] * 1.055, 2)
                stop_10 = round(snap["close"] * 0.90, 2)
                trigger_txt = f"仅在次日 09:31–10:15 温和竞价区间 {lo_open:.2f}–{hi_open:.2f}（+0.5%~+5.5%）接力，低开或高开超+5.5%放弃{gate_note}"
                invalid_txt = f"收盘硬止损 -10%({stop_10:.2f})；非连板持有满3日尾盘退出，连板续持至开板"
            else:
                trigger_txt = f"绝不追早盘高开加速，仅等分时承接/回踩 MA5({ma5:.2f}) 企稳或开盘弱转强{gate_note}"
                invalid_txt = f"跌破 MA5({ma5:.2f}) 或盘中回撤超 -5%/次日不强即止损"
            slot_yuan = slot_budget["short_slot_yuan"]
            pct_lbl = f"短线轻仓 {slot_budget['short_probe_pct']:.0f}%"
            pos_txt = (
                f"{_lot_plan_text(slot_yuan, snap['close'], pct_label=pct_lbl)}{corr_warn}"
                if slot_yuan > 0
                else "当前现金名额不足，暂只看不买"
            )

        qualified.append(
            (
                res_score,
                {
                    "stock_code": code,
                    "short_name": name,
                    "industry": ind,
                    "track": track,
                    "close": snap["close"],
                    "change_pct": snap["change_pct"],
                    "amount_yi": round(snap["amount"] / 1e8, 1),
                    "sum5_yi": round(sum5 / 1e8, 2),
                    "ma_state": ma_state,
                    "dist_hi60_pct": dist60,
                    "sources": cand["sources"],
                    "strategy_score": cand["strategy_score"],
                    "logic_price_match": match_txt,
                    "watch_decision": "重点跟踪",
                    "trade_decision": "允许执行（通过复盘审查）",
                    "trigger_condition": trigger_txt,
                    "invalidation_condition": invalid_txt,
                    "position_plan": pos_txt,
                },
            )
        )

    qualified.sort(key=lambda x: x[0], reverse=True)
    max_slots = int(slot_budget["max_new_slots"])
    approved: list[dict[str, Any]] = []
    overflow: list[dict[str, Any]] = []

    # When max_slots == 2, prefer 1 steady + 1 short-term (if both exist) so dual-track shines cleanly!
    if max_slots >= 2:
        steady_q = [item for _, item in qualified if item["track"] == "稳健主升轨"]
        short_q = [item for _, item in qualified if item["track"] == "短线弹性轨"]
        picked_codes: set[str] = set()
        if steady_q:
            approved.append(steady_q[0])
            picked_codes.add(steady_q[0]["stock_code"])
        if short_q and len(approved) < max_slots:
            approved.append(short_q[0])
            picked_codes.add(short_q[0]["stock_code"])
        for _, item in qualified:
            if item["stock_code"] in picked_codes:
                continue
            if len(approved) < max_slots:
                approved.append(item)
                picked_codes.add(item["stock_code"])
            else:
                overflow.append({**item, "trade_decision": "名额溢出 · 暂只看不买（老仓腾资再递补）", "position_plan": "0 元（0%，替补队列）"})
    else:
        for idx, (_, item) in enumerate(qualified):
            if idx < max_slots:
                approved.append(item)
            else:
                overflow.append({**item, "trade_decision": "名额溢出 · 暂只看不买（老仓腾资再递补）", "position_plan": "0 元（0%，替补队列）"})

    return {
        "source_status": dict(source_status),
        "total_input_count": len(formal_candidates),
        "slot_budget": slot_budget,
        "approved_executable": approved,
        "watch_only_overflow": overflow[:5],
        "vetoed_by_review": vetoed[:6],
        "already_held": already_held,
    }


def _load_backtest_watch_candidates(
    engine: Engine,
    review_date: str,
    snap_by_code: Mapping[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Read OOS-failed short-term strategy hits quarantined under ``status='BACKTEST_WATCH'``."""
    from server.engine.short_term_strategies import BACKTEST_AUDITS_2026, SHORT_TERM_STRATEGY_SPECS

    rows = _safe_rows(
        engine,
        f"SELECT {_hint(engine, 4000)}stock_code, stock_name, source, screen_name, score, reason, payload_json "
        "FROM st_screener_candidate_pool "
        "WHERE as_of_date = :d AND status = 'BACKTEST_WATCH' "
        "ORDER BY source ASC, score DESC LIMIT 12",
        {"d": review_date},
    )
    items: list[dict[str, Any]] = []
    for r in rows:
        code = str(r.get("stock_code") or "").strip().zfill(6)
        if not code:
            continue
        skey = str(r.get("screen_name") or r.get("source") or "").strip()
        spec = SHORT_TERM_STRATEGY_SPECS.get(skey)
        raw_p = r.get("payload_json")
        payload = {}
        if isinstance(raw_p, str) and raw_p.strip():
            try:
                payload = json.loads(raw_p)
            except Exception:
                payload = {}
        elif isinstance(raw_p, Mapping):
            payload = dict(raw_p)
        audit = payload.get("backtest_audit") or BACKTEST_AUDITS_2026.get(skey) or {}
        snap = snap_by_code.get(code) or {}
        items.append(
            {
                "strategy_key": skey,
                "strategy_name": spec.name if spec else skey,
                "stock_code": code,
                "short_name": str(snap.get("short_name") or r.get("stock_name") or code),
                "close": snap.get("close") or _num(payload.get("close_price"), 2),
                "change_pct": snap.get("change_pct") if snap.get("change_pct") is not None else _num(payload.get("change_pct"), 2),
                "amount_yi": round((snap.get("amount") or _num(payload.get("amount")) or 0.0) / 1e8, 1),
                "score": _num(r.get("score"), 3),
                "reason": str(r.get("reason") or "")[:140],
                "oos_net_return_pct": audit.get("oos_net_return_pct"),
                "oos_profit_factor": audit.get("oos_profit_factor"),
                "oos_max_drawdown_pct": audit.get("oos_max_drawdown_pct"),
                "audit_note": str(audit.get("note") or "样本外回测未通过，禁止授予正式开仓名额"),
                "authority": "回测未通过·已拦截（0 正式开仓授权）",
            }
        )
    return items


def _build_ecology_scouting(
    snapshots: Sequence[dict[str, Any]],
    formal_codes: set[str],
    holding_codes: set[str],
    mainline_ladders: Sequence[dict[str, Any]],
    *,
    backtest_failed_watch: Sequence[dict[str, Any]] = (),
) -> dict[str, list[dict[str, Any]]]:
    """Watch-only non-strategy tape scouting for emotion tracking & future strategy incubation (0 buy authority)."""
    excluded = formal_codes | holding_codes
    preempted_inds = {l["industry"] for l in mainline_ladders if "抢先手" in l["expectation_state"]}

    hugging = [
        s
        for s in snapshots
        if s["stock_code"] not in excluded
        and not _is_bse(s["stock_code"])
        and s["amount"] >= 20e8
        and ((s["change_10d"] or 0.0) >= 12.0 or (s["change_5d"] or 0.0) >= 15.0)
        and (s["change_pct"] or 0.0) >= 3.0
        and (s["main_net_inflow"] or 0.0) >= 8e7
    ]
    hugging.sort(key=lambda x: -(x["main_net_inflow"] or 0.0) - x["amount"] * 0.1)

    relay = [
        s
        for s in snapshots
        if s["stock_code"] not in excluded
        and s["limit_up"]
        and s["board_style"] != "一字"
        and s["amount"] >= 8e8
        and (s["change_5d"] or 0.0) >= 18.0
        and (s["main_net_inflow"] or 0.0) >= 1.5e8
    ]
    relay.sort(key=lambda x: (-(x["main_net_inflow"] or 0.0), -(x["change_5d"] or 0.0)))

    missed_coil = [
        s
        for s in snapshots
        if s["stock_code"] not in excluded
        and s["industry"] not in preempted_inds
        and not _is_bse(s["stock_code"])
        and not s["limit_up"]
        and s["amount"] >= 8e8
        and 1.0 <= (s["change_pct"] or 0.0) <= 6.5
        and -2.0 <= (s["change_5d"] or 0.0) <= 8.5
        and (s["turnover_ratio"] or 99.0) <= 6.5
        and (s["main_net_inflow"] or 0.0) >= 1.0e8
        and s["fade_pct"] <= 3.0
    ]
    missed_coil.sort(key=lambda x: -(x["main_net_inflow"] or 0.0))

    def _pack(s: dict[str, Any], tag: str) -> dict[str, Any]:
        return {
            "stock_code": s["stock_code"],
            "short_name": s["short_name"],
            "industry": s["industry"],
            "tag": tag,
            "close": s["close"],
            "change_pct": s["change_pct"],
            "change_5d": s["change_5d"],
            "change_10d": s["change_10d"],
            "amount_yi": round(s["amount"] / 1e8, 1),
            "turnover_ratio": s["turnover_ratio"],
            "main_yi": round((s["main_net_inflow"] or 0.0) / 1e8, 2),
            "authority": "仅观察 / 策略孵化样本（0 正式开仓授权）",
        }

    return {
        "backtest_failed_watch": list(backtest_failed_watch),
        "hugging_leaders": [_pack(s, "容量抱团活口") for s in hugging[:3]],
        "relay_anchors": [_pack(s, "高度换手情绪锚") for s in relay[:2]],
        "uncovered_steady_samples": [_pack(s, "策略未覆盖·主升蓄势样本") for s in missed_coil[:3]],
    }


def build_tactical_review(
    engine: Engine,
    review_date: str,
    *,
    digest: Mapping[str, Any] | None = None,
    context: Mapping[str, Any] | None = None,
    mainline_radar: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build single-source vetted tactical review strictly bounded to ``review_date``."""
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

    formal_candidates, source_status = _load_formal_strategy_candidates(engine, review_date)
    vetting = _vet_formal_strategy_candidates(
        engine,
        review_date,
        formal_candidates,
        source_status,
        snap_by_code,
        ladders,
        regime,
        holdings,
    )
    holding_codes = {item["stock_code"] for item in holdings.get("items") or []}
    formal_codes = {c["stock_code"] for c in formal_candidates}
    bt_watch = _load_backtest_watch_candidates(engine, review_date, snap_by_code)
    scouting = _build_ecology_scouting(
        snapshots,
        formal_codes,
        holding_codes,
        ladders,
        backtest_failed_watch=bt_watch,
    )

    payload: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "review_date": review_date,
        "status": "READY",
        "market_regime": regime,
        "holdings_review": holdings,
        "mainline_ladders": ladders,
        "strategy_vetting": vetting,
        "ecology_scouting": scouting,
        "compliance_note": COMPLIANCE_NOTE,
    }
    payload["markdown"] = render_tactical_review_markdown(payload)
    return payload


def render_tactical_review_markdown(tactical: Mapping[str, Any]) -> str:
    """Render 3-layer vetted tactical review into crisp trader-ready Markdown."""
    if not isinstance(tactical, Mapping) or tactical.get("status") != "READY":
        return ""

    r_date = str(tactical.get("review_date") or "")
    regime = tactical.get("market_regime") or {}
    alloc = regime.get("track_allocation") or {}
    switches = regime.get("strategy_switches") or {}
    holdings = tactical.get("holdings_review") or {}
    ladders = tactical.get("mainline_ladders") or []
    vetting = tactical.get("strategy_vetting") or {}
    scouting = tactical.get("ecology_scouting") or {}

    lines: list[str] = [f"## 🎯 盘后实战总控台：策略审查 · 持仓管家 · 生态侦察（{r_date}）", ""]

    # 1. Market Ecology & Strategy Switches
    delta_txt = (
        f"（较前日 {regime['amount_delta_yi']:+.0f} 亿 / {regime['amount_delta_pct']:+.1f}%）"
        if regime.get("amount_delta_yi") is not None and regime.get("amount_delta_pct") is not None
        else ""
    )
    lines.append(f"### 1. 天气定性与策略总开关：**{regime.get('regime_label', '结构分化')}**")
    lines.append(
        f"- **盘面体温**：两市成交 **{regime.get('total_amount_yi', 0):.0f} 亿**{delta_txt}｜"
        f"涨跌 **{regime.get('up_count', 0)} / {regime.get('down_count', 0)}**｜"
        f"涨停 **{regime.get('limit_up_count', 0)}** / 跌停 **{regime.get('limit_down_count', 0)}**"
    )
    lines.append(
        f"- **策略闸门**：稳健主升策略 `{switches.get('steady_trend', '—')}`｜"
        f"短线弹性策略 `{switches.get('short_elastic', '—')}`｜"
        f"事件修复 `{switches.get('event_repair', '—')}`"
    )
    lines.append(
        f"- **双轨目标配比**：稳健主升轨 **{alloc.get('steady_track_pct', '45%–60%')}**（单票上限 `{alloc.get('steady_single_cap_pct', 20)}%`）＋ "
        f"短线弹性轨 **{alloc.get('short_track_pct', '15%–25%')}**（单票上限 `{alloc.get('short_single_cap_pct', 10)}%`）｜"
        f"机动现金底线 **`{alloc.get('cash_floor_pct', 20)}%`**"
    )
    meltdowns = regime.get("meltdown_anchors") or []
    if meltdowns:
        m_txt = "、".join(
            f"{m['short_name']}({m['change_pct']:+.1f}%, {m['amount_yi']:.0f}亿, 主力{m['main_yi']:+.1f}亿)"
            for m in meltdowns[:4]
        )
        lines.append(f"- **亏钱效应温度计（明日先看是否止跌）**：{m_txt}")

    # 2. Holdings 5D管家
    h_items = holdings.get("items") or []
    lines.extend(["", "### 2. 实盘持仓逐股五维管家（先管老仓，再动新仓）"])
    if not h_items:
        lines.append("- 当前 `st_user_portfolio` 无在持仓位。")
    else:
        cash_note = (
            f"可用现金 `{_fmt_wan(holdings.get('cash_yuan'))}`，总资产 `{_fmt_wan(holdings.get('total_equity_yuan'))}`（仓位 `{holdings.get('holding_ratio_pct', 0):.1f}%`）"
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

    # 4. Single Tradeable Source: Formal Strategy Pool Vetting + Account Hard Slot Cap
    slot_budget = vetting.get("slot_budget") or {}
    approved = vetting.get("approved_executable") or []
    overflow = vetting.get("watch_only_overflow") or []
    vetoed = vetting.get("vetoed_by_review") or []
    src_st = vetting.get("source_status") or {}
    src_summary = " / ".join(
        f"{lbl}:{src_st.get(k, {}).get('status', '—')}({src_st.get(k, {}).get('count', 0)})"
        for k, lbl in (
            ("qmt_strategy", "QMT策略"),
            ("strategy_center", "策略中心"),
            ("midcap_first_board_relay", "首板进攻策略"),
            ("low_chase_coil_flow", "低位吸筹策略"),
            ("daily_pool", "每日票池"),
        )
    )
    lines.extend(["", "### 4. 正式策略信号复盘审查与账户硬卡名额（唯一允许新开仓源）"])
    lines.append(f"- **策略源状态**：{src_summary}｜当日汇总正式候选 **{vetting.get('total_input_count', 0)}** 只")
    lines.append(f"- **账户名额硬约束**：{slot_budget.get('reason', '最多 2 个名额')}")

    if not vetting.get("total_input_count"):
        lines.append("- 今日正式策略池暂无有效信号，**新开仓名额 = 0**；明日仅执行第 2 节持仓管理，并参考第 5 节侦察区观察盘面。")
    else:
        lines.append("")
        lines.append("| 审查结论 / 轨道 | 标的（策略来源） | 逻辑×量价匹配 / 否决依据 | 触发条件与硬止损 | 建议仓位（金额在前、数量在后） |")
        lines.append("| :--- | :--- | :--- | :--- | :--- |")
        if approved:
            for row in approved:
                src_txt = "、".join(row.get("sources") or [])
                lines.append(
                    f"| **✅ 通过 · {row['track']}** | **{row['stock_code']} {row['short_name']}**（{row['close']:.2f}, {row['change_pct']:+.1f}%｜{src_txt}） | "
                    f"{row['logic_price_match']} | 触发：{row['trigger_condition']}｜止损：{row['invalidation_condition']} | **{row['position_plan']}** |"
                )
        else:
            lines.append("| **⏸ 0 可执行单** | — | 今日策略候选未通过审查或受冰点/现金硬卡 | 专注老仓管理 | **0 元（0%）** |")
        for row in overflow:
            src_txt = "、".join(row.get("sources") or [])
            lines.append(
                f"| **🕒 替补 · {row['track']}** | {row['stock_code']} {row['short_name']}（{row['close']:.2f}, {row['change_pct']:+.1f}%｜{src_txt}） | "
                f"{row['logic_price_match']} | 触发：{row['trigger_condition']} | {row['position_plan']} |"
            )
        for row in vetoed:
            src_txt = "、".join(row.get("sources") or [])
            lines.append(
                f"| **🚫 否决 · {row['track']}** | {row['stock_code']} {row['short_name']}（{row['close']:.2f}, {row['change_pct']:+.1f}%｜{src_txt}） | "
                f"{row['veto_reason']} | — | **{row['position_plan']}** |"
            )

    # 5. Watch-Only Non-Strategy Ecology Scouting / Strategy Incubation Zone
    bt_watch_s = scouting.get("backtest_failed_watch") or []
    hug_s = scouting.get("hugging_leaders") or []
    rel_s = scouting.get("relay_anchors") or []
    coil_s = scouting.get("uncovered_steady_samples") or []
    if bt_watch_s or hug_s or rel_s or coil_s:
        lines.extend(["", "### 5. 非策略盘面生态侦察与回测拦截观察区（⚠️ 仅看不买 · 0 正式开仓授权）"])
        lines.append("> 以下标的未进入正式可执行策略池（或所属短线规则2026样本外实测为负已被硬拦截），仅用于观察盘面温度，**不占开仓名额、禁止当作开仓信号**。")
        if bt_watch_s:
            grouped_bt: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for x in bt_watch_s:
                grouped_bt[x.get("strategy_key") or "unknown"].append(x)
            for _skey, glist in grouped_bt.items():
                first = glist[0]
                oos_ret = first.get("oos_net_return_pct")
                oos_pf = first.get("oos_profit_factor")
                oos_tag = (
                    f"2026样本外实测 {float(oos_ret):+.2f}% / PF {float(oos_pf):.2f}，已拦截禁买"
                    if oos_ret is not None and oos_pf is not None
                    else "样本外回测未通过，已拦截禁买"
                )
                picks_txt = "；".join(
                    f"{x['stock_code']} {x['short_name']}({(x.get('change_pct') or 0):+.1f}%, {x.get('amount_yi', 0):.0f}亿)"
                    for x in glist[:3]
                )
                lines.append(f"- **🚫 回测拦截·{first.get('strategy_name', _skey)}（{oos_tag}）**：{picks_txt}")
        if hug_s:
            lines.append(
                "- **容量抱团活口（情绪温度）**："
                + "；".join(f"{x['stock_code']} {x['short_name']}({x['change_pct']:+.1f}%, {x['amount_yi']:.0f}亿, 主力{x['main_yi']:+.1f}亿, 10日{x['change_10d'] or 0:+.0f}%)" for x in hug_s)
            )
        if rel_s:
            lines.append(
                "- **高度换手情绪锚**："
                + "；".join(f"{x['stock_code']} {x['short_name']}({x['change_pct']:+.1f}%, {x['amount_yi']:.0f}亿, 主力{x['main_yi']:+.1f}亿, 5日{x['change_5d'] or 0:+.0f}%)" for x in rel_s)
            )
        if coil_s:
            lines.append(
                "- **策略未覆盖·低位主升样本（可入回测孵化）**："
                + "；".join(f"{x['stock_code']} {x['short_name']}({x['industry']}, {x['change_pct']:+.1f}%, {x['amount_yi']:.0f}亿, 主力{x['main_yi']:+.1f}亿)" for x in coil_s)
            )

    lines.extend(["", f"> {tactical.get('compliance_note') or COMPLIANCE_NOTE}"])
    return "\n".join(lines)
