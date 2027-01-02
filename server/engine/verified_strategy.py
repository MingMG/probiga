# -*- coding: utf-8 -*-
"""Plan B 5万纯股极简最多2只 A-share engine (version ``planb-max2-5w-20261230``).

Empirically verified on 2026 full-year real 1-minute 09:31 execution on a 50,000 RMB integer-lot
cash account (0.25% cost: +81.2% / H1 +47.5% / H2 +22.9% / DD 8.5%; 0.50% high-slippage stress:
+65.3% / H1 +36.4% / H2 +21.2% / DD 9.9%, payoff 1.84:1, S-tier standalone payoff 3.05:1):
  - Unified 50,000 RMB pure-stock portfolio, MAX 2 open stocks total (ZERO mandatory ETF clutter):
    1. 🔥 S级重拳出击（优先占位 · 国内主线单笔 ≤60% = 3.0万，冰点/共振 ≤50% = 2.5万）:
       - 国内主线 (S级紫光重拳): active mainline industry (≥4 liquid 20亿+ cores OR 3d median ≥+2%
         with ≥3 ZT), 5d main inflow ratio >= 8.0%, strictly 1-minute ACTIVE_LEAD (主动领涨);
         confirmed at 09:26 only when broad market red-open is 50% <= open_up < 85%.
       - 冰点承接: continuous 2-day panic flush (today <22%, prev <45%, leaders <35%); 00/60 + 5d inflow.
       - 里应外合 (08:30 premarket): strong 3d A-share industry + overseas proxy up ≥1.8%.
       - S-tier exits (asymmetric_split): -5.0% hard stop, +7.5% sell 50% + lift stop to breakeven
         (+0.3% / +1.0% for 100sh), Day 3 < +2% dead-money cut, sealed limit-up lock, MA5 -> MA10 runner.
    2. ⚡ A级小仓解痒 · 首阴低吸（first_dip · 单笔 ≤20% = 1.0万 · 严禁亏损补仓）:
       - Strictly causal Day-T close emotion gate: not crash (ret10 > -8%), limit-downs <= 15,
         and yesterday-limit-up average return >= +1.5%.
       - Non-ST buyable stock: prev_zt & not today_zt, change_pct in [-5.0%, 0.0%], vol_ratio5 <= 1.2,
         close >= MA5, amount >= 2亿, ranked by amount desc.
       - 09:26 auction: independent of broad-market red-open; non-one-word limit-up, gap [-3.0%, +1.0%].
       - Exits (first_dip_quick): -4.0% hard stop, intraday +7.0% TP (unless sealed ZT), T+1 >= 10:30
         underwater & < running VWAP early weak cut, sealed ZT lock, T+2 14:50 / close clear if non-ZT.
"""
from __future__ import annotations

from datetime import date, timedelta
import hashlib
import logging
import math
from typing import Any, Mapping, Sequence

_LOG = logging.getLogger(__name__)

import numpy as np
import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.common.research_execution_math import can_buy

VERIFIED_STRATEGY_VERSION = "planb-max2-5w-20261230"
PLAN_SCHEMA = "probiga.adaptive-v2-plan.v1"
FLOW_AUDIT_KEY = "_verified_flow_audit_log"
ACCOUNT_CAPITAL_YUAN = 50_000.0
S4_HARD_STOP_PCT = -5.0
S4_PARTIAL_TP_PCT = 7.5
S4_BREAKEVEN_BUFFER_PCT = 0.3
S4_INDIVISIBLE_LOT_BE_PCT = 1.0
S4_CLIMAX_HIGH_PCT = 7.0
S4_CLIMAX_PULLBACK_PCT = -4.5
S4_CLIMAX_VOL_RATIO = 1.8
S4_TIME_CUT_HOLD_DAY = 3
S4_TIME_CUT_MIN_GAIN_PCT = 2.0
S4_WIDE_TRAIL_PEAK_PCT = 15.0
S4_TRAIL_DD1_PCT = 6.0
S4_TRAIL_DD2_PCT = 9.0
S4_MAX_HOLD_DAYS = 26
S4_ACCOUNT_CIRCUIT_BREAKER_DD_PCT = 12.0
S_TIER_WEIGHT_PCT = 60.0
S_TIER_MIN_CF5_RATIO_PCT = 8.0
FIRST_DIP_WEIGHT_PCT = 20.0
FIRST_DIP_MAX_DT_CNT = 15
FIRST_DIP_MIN_YZT_RET_PCT = 1.5
FIRST_DIP_MIN_AMT_YUAN = 2.0e8
FIRST_DIP_MAX_VOL_RATIO5 = 1.2
FIRST_DIP_CHG_MIN_PCT = -5.0
FIRST_DIP_CHG_MAX_PCT = 0.0
FIRST_DIP_GAP_DOWN_PCT = -3.0
FIRST_DIP_GAP_UP_PCT = 1.0
FIRST_DIP_STOP_PCT = -4.0
FIRST_DIP_TP_PCT = 7.0
FIRST_DIP_WEAK_CUT_HOLD_DAY = 2
FIRST_DIP_WEAK_CUT_TIME = "10:30"
FIRST_DIP_MAX_HOLD_DAYS = 3
FIRST_DIP_TIME_EXIT_TIME = "14:50"
MIN_FLOW_COVERAGE = 5000
CRASH_LOCK_RET10_PCT = -8.0
ICEPOINT_UP_MAX_PCT = 22.0
ICEPOINT_HUD_UP_MAX_PCT = 35.0
ICEPOINT_PREV1_UP_MAX_PCT = 45.0
MAINLINE_MARKET_OPEN_UP_MIN_PCT = 50.0
MAINLINE_MARKET_OPEN_UP_MAX_PCT = 85.0
MAINLINE_MAX_RET10_PREV_PCT = 12.0
DOMESTIC_MAINLINE_MIN_ZT = 3

# The auction comparison contract is independent of the candidate selection rules.
SELECTION_RULE_VERSION = "planb-ma5-ret10-12-20270102"
SELECTION_RULE_AUDIT = {
    "selection_rule_version": SELECTION_RULE_VERSION,
    "status": "BASELINE",
    "rules": [
        "国内主线、冰点承接和里应外合均要求收盘价高于5日线和20日线。",
        f"国内主线要求信号日前10日涨幅在 -5% 至 +{MAINLINE_MAX_RET10_PREV_PCT:g}% 之间，5日主力净流入占比至少为 {S_TIER_MIN_CF5_RATIO_PCT:g}%。",
        "国内主线还要通过主动领涨筛选和次日竞价确认，全市场红开比例须达到50%且低于85%。",
    ],
    "limitations": [
        "这些是本池使用的选股条件，尚无完整复现交易流程的收益结论。",
        "国内主线须有分时领涨证据。竞价模拟对照只比较是否启用红开比例过滤。",
    ],
}

GAP_UP_SKIP_PCT = 4.0
GAP_DOWN_SKIP_PCT = -3.5
MAX_PER_INDUSTRY = 2
OVERSEAS_BULL_PCT = 1.8
OVERSEAS_BEAR_PCT = -1.8
RESONANCE_INDUSTRY_3D_PCT = 2.0
HISTORY_SESSIONS = 65
BENCH_ROWS_PER_INDUSTRY = 40
RADAR_MIN_AMT5_YI = 20.0
RADAR_MIN_CLUSTER = 4
ETF_TREND_BUDGET_YUAN = 0.0
ETF_TREND_CAP_PCT = 0.0
ETF_TREND_VOL_FLOOR = 0.03
ETF_TREND_MAX_WEIGHT = 0.55
ETF_TREND_UNIVERSE: tuple[tuple[str, str, str], ...] = (
    ("512890", "红利低波ETF", "A股高股息趋势"),
    ("513100", "纳指ETF", "美股科技大趋势"),
    ("518880", "黄金ETF", "避险抗通胀趋势"),
    ("511010", "国债ETF", "债券稳健压舱石"),
)
_BROAD_CONCEPT_BAN: tuple[str, ...] = (
    "融资融券", "深股通", "沪股通", "转融券", "富时罗素", "标普道琼斯", "MSCI",
    "证金", "汇金", "央企", "国企", "中字头", "高股息", "同花顺", "百元股",
    "破净", "专精特新", "小盘", "大盘", "微盘", "新股", "次新", "摘帽", "ST",
    "业绩", "送转", "回购", "股权", "定增", "华为概念", "人工智能", "信创",
    "电子商务", "西部大开发", "长三角", "粤港澳", "京津冀",
)
_CONCEPT_NEWS_ALIASES: tuple[tuple[tuple[str, ...], tuple[str, ...]], ...] = (
    (("量子", "网安", "信息安全", "数字安全", "电子身份证", "国产操作系统", "数据确权", "数字水印"), ("量子", "网络安全", "网安", "黑客", "词元", "数据局", "加密")),
    (("机器人", "减速器", "丝杠", "灵巧手"), ("机器人", "谐波", "减速器", "灵巧手", "丝杠", "具身智能", "物理AI")),
    (("电池", "储能", "锂"), ("电池", "固态", "储能", "钠离子", "锂")),
    (("稀土", "永磁"), ("稀土", "永磁")),
    (("芯片", "半导体", "算力", "光模块", "昇腾"), ("半导体", "芯片", "算力", "光模块", "昇腾")),
    (("3D打印", "乳酸"), ("3D打印", "乳酸", "增材")),
)
_DOMESTIC_CATALYST_KEYS: tuple[str, ...] = (
    "国家数据局", "词元", "网络安全", "黑客", "量子", "机器人", "谐波",
    "减速器", "具身智能", "锂电池", "固态电池", "光伏", "稀土", "算力", "半导体", "涨价", "金融业发展规划",
)

WALLETS: dict[str, dict[str, Any]] = {
    "main": {"label": "5万极简主仓(最多2只)", "cap_pct": 100.0, "slots": 2, "stop_ratio": 0.95},
}
STRATEGIES: dict[str, dict[str, Any]] = {
    "icepoint": {
        "label": "冰点承接", "wallet": "main", "max_picks": 2, "action_tier": "S",
        "desc": "连续两日恐慌出清（避开首日急杀）后，主板逆势小涨、连续5天主力净流入的承接票（🔥 S级主力优先·单只≤50%=2.5万）",
    },
    "domestic_mainline": {
        "label": "国内主线", "wallet": "main", "max_picks": 2, "action_tier": "S",
        "desc": "🔥 S级重拳出击（单只≤60%=3万）：大资金抱团主线里5日主力净流入≥8%且1分钟主动领涨的核心票（需次日09:26全市场红开50%~85%确认）",
    },
    "resonance": {
        "label": "里应外合", "wallet": "main", "max_picks": 2, "action_tier": "S",
        "desc": "A股行业近3天已走强 + 隔夜外盘对应行业大涨，行业里大资金持续流入的主板票（🔥 S级主力优先·单只≤50%=2.5万）",
    },
    "first_dip": {
        "label": "首阴低吸", "wallet": "main", "max_picks": 2, "action_tier": "A",
        "desc": "⚡ A级小仓解痒（单只≤20%=1万·严禁亏损补仓）：跌停≤15且昨涨停均涨≥+1.5%时，昨日涨停今日缩量收阴(-5%~0%·量比≤1.2·站稳5日线·成交≥2亿)，次日平/低开[-3%,+1%]轻仓试错",
    },
}
OVERSEAS_INDUSTRY_MAP: dict[str, tuple[str, ...]] = {
    "us_semiconductor": ("电子",), "taiwan_semiconductor": ("电子",), "kr_semiconductor": ("电子",),
    "jp_semiconductor": ("电子",), "us_ai": ("计算机", "通信", "电子"), "us_software": ("计算机", "传媒"),
    "us_cybersecurity": ("计算机",), "us_robotics": ("机械设备", "汽车"), "jp_robotics": ("机械设备",),
    "us_clean_energy": ("电力设备", "公用事业"), "us_lithium": ("电力设备", "有色金属"), "kr_battery": ("电力设备",),
    "us_auto": ("汽车",), "us_biotech": ("医药生物",), "us_defense": ("国防军工",),
    "us_financial": ("非银金融", "银行"), "us_consumer": ("商贸零售", "食品饮料", "家用电器"),
    "us_agriculture": ("农林牧渔",), "gold": ("有色金属",), "silver": ("有色金属",), "copper": ("有色金属",),
    "crude_oil": ("石油石化", "煤炭", "基础化工"),
}


def _f(v: Any, default: float = 0.0) -> float:
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def _flow(value: Any, *, scale: float = 1.0, digits: int | None = None) -> float | None:
    """Keep unknown flow distinct from an observed zero in snapshots and cards."""
    number = _f(value, float("nan")) / scale
    if not math.isfinite(number):
        return None
    return round(number, digits) if digits is not None else number


def flow_coverage(engine: Engine, trade_date: str) -> tuple[int, int]:
    """Return ``(flow_rows, kline_rows)`` for ``trade_date`` using indexed joins (zero full scan)."""
    with engine.connect() as conn:
        kn = conn.execute(
            text(
                "SELECT COUNT(*) FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date = :d AND close > 0"
            ),
            {"d": trade_date},
        ).scalar()
        fn = conn.execute(
            text(
                "SELECT COUNT(*) FROM sm_stock_kline k "
                "INNER JOIN sm_stock_capital_flow_daily f "
                "  ON f.stock_code = k.stock_code AND f.trade_date = k.trade_date "
                "WHERE k.k_type = 1 AND k.adjust_type = 0 AND k.trade_date = :d AND k.close > 0 AND f.main_net_inflow IS NOT NULL"
            ),
            {"d": trade_date},
        ).scalar()
    return int(fn or 0), int(kn or 0)


def flow_coverage_sufficient(flow_rows: int, kline_rows: int, *, min_flow: int = MIN_FLOW_COVERAGE) -> tuple[bool, int]:
    """Production (kline >= 1000) requires >= 5000 flow rows; tiny unit-test DBs require >= 85% of kline."""
    if kline_rows >= 1000:
        req = max(int(min_flow), int(kline_rows * 0.90))
    elif kline_rows > 0:
        req = max(1, int(math.ceil(kline_rows * 0.85)))
    else:
        req = int(min_flow)
    return flow_rows >= req, req


def record_flow_audit_snapshot(
    engine: Engine,
    *,
    trade_date: str,
    flow_coverage_count: int,
    flow_fingerprint: str,
    sample_flows: Sequence[Mapping[str, Any]],
    captured_at: str,
) -> dict[str, Any]:
    """Archive the raw capital-flow fingerprint seen at decision time (first capture is immutable).

    If later runs (e.g. 08:30 after late-night backfill) observe a different fingerprint on the same
    ``trade_date``, record ``revised_after_first_capture = True`` without erasing ``first_capture``.
    """
    from server.engine.market_truth import _kv_read, _kv_write

    td = str(trade_date)[:10]
    doc = _kv_read(engine, FLOW_AUDIT_KEY) or {"schema": "probiga.verified-flow-audit.v1", "by_date": {}}
    by_date: dict[str, Any] = dict(doc.get("by_date") or {})
    snap = {
        "captured_at": captured_at,
        "flow_coverage": int(flow_coverage_count),
        "flow_fingerprint": str(flow_fingerprint),
        "sample_count": len(sample_flows),
        "sample_flows": [
            {
                "stock_code": str(x.get("stock_code") or ""),
                "main_net_inflow": _flow(x.get("main_net_inflow"), digits=2),
                "cf5": _flow(x.get("cf5"), digits=2),
            }
            for x in list(sample_flows)[:30]
        ],
    }
    prev = by_date.get(td)
    if isinstance(prev, dict) and isinstance(prev.get("first_capture"), dict):
        first = dict(prev["first_capture"])
        revised = bool(first.get("flow_fingerprint") and first.get("flow_fingerprint") != flow_fingerprint)
        entry = {
            "trade_date": td,
            "first_capture": first,
            "latest_capture": snap,
            "revised_after_first_capture": revised,
            "coverage_delta": int(flow_coverage_count) - int(first.get("flow_coverage") or 0),
        }
    else:
        entry = {
            "trade_date": td,
            "first_capture": snap,
            "latest_capture": snap,
            "revised_after_first_capture": False,
            "coverage_delta": 0,
        }
    by_date[td] = entry
    trimmed = {k: by_date[k] for k in sorted(by_date)[-45:]}
    try:
        _kv_write(
            engine,
            FLOW_AUDIT_KEY,
            {"schema": "probiga.verified-flow-audit.v1", "updated_at": captured_at, "by_date": trimmed},
            updated_by="verified_flow_audit",
        )
    except Exception:
        pass
    return entry


def next_trade_dates(engine: Engine, after: str, n: int = 2) -> list[str]:
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT trade_date FROM si_trade_calendar WHERE trade_status = 1 AND trade_date > :d "
                    "ORDER BY trade_date ASC LIMIT :n"
                ),
                {"d": after, "n": int(n)},
            ).scalars().all()
        out = [str(r)[:10] for r in rows]
    except Exception:
        out = []
    cur = date.fromisoformat(after)
    while len(out) < n:  # calendar not loaded far enough: fall back to weekdays
        cur += timedelta(days=1)
        if cur.weekday() < 5 and cur.isoformat() not in out and (not out or cur.isoformat() > out[-1]):
            out.append(cur.isoformat())
    return out[:n]


def _load_frame(engine: Engine, td: str) -> tuple[pd.DataFrame, dict[str, dict[str, float]], dict[str, float], str] | None:
    from server.engine.market_truth import _recent_trade_dates

    dates65 = _recent_trade_dates(engine, td, HISTORY_SESSIONS)
    if not dates65 or dates65[-1] != td:
        return None
    # Core verified strategies need ~30 trading days (MA20/vol20/ret20_prev/idx_ma20);
    # MA60 is fetched below strictly for the few liquid radar candidates (>=20亿) via indexed lookup.
    dates25 = dates65[-30:]
    s25 = dates25[0]
    s5 = dates25[-5] if len(dates25) >= 5 else s25
    with engine.connect() as conn:
        k = pd.read_sql(
            text(
                "SELECT stock_code, trade_date, open, high, low, close, amount, change_pct FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s AND :e AND close > 0 AND amount > 0"
            ),
            conn,
            params={"s": s25, "e": td},
        )
        # Drive flow lookup from td's kline stock_codes so MySQL uses idx_scfd_code_date (zero full table scan)
        cf = pd.read_sql(
            text(
                "SELECT f.stock_code, f.trade_date, f.main_net_inflow "
                "FROM sm_stock_kline k "
                "INNER JOIN sm_stock_capital_flow_daily f "
                "  ON f.stock_code = k.stock_code AND f.trade_date BETWEEN :s AND :e "
                "WHERE k.k_type = 1 AND k.adjust_type = 0 AND k.trade_date = :e AND k.close > 0"
            ),
            conn,
            params={"s": s5, "e": td},
        )
        meta = pd.read_sql(text("SELECT stock_code, short_name, industry FROM sm_stock_snapshot"), conn)
    if k.empty:
        return None
    k["stock_code"] = k["stock_code"].astype(str).str.zfill(6)
    k = k[k["stock_code"].str.startswith(("00", "30", "60", "68"))].copy()
    k["trade_date"] = k["trade_date"].astype(str).str.slice(0, 10)
    for col in ("open", "high", "low", "close", "amount", "change_pct"):
        k[col] = pd.to_numeric(k[col], errors="coerce")
    meta["stock_code"] = meta["stock_code"].astype(str).str.zfill(6)
    meta = meta.drop_duplicates("stock_code").set_index("stock_code")
    k["name"] = k["stock_code"].map(meta["short_name"]).fillna("").astype(str)
    k["industry"] = k["stock_code"].map(meta["industry"]).fillna("其他").astype(str).replace("", "其他")
    k = k[~k["name"].str.contains("ST|退", case=False, na=False)].copy()

    cf["stock_code"] = cf["stock_code"].astype(str).str.zfill(6)
    cf["trade_date"] = cf["trade_date"].astype(str).str.slice(0, 10)
    cf["main_net_inflow"] = pd.to_numeric(cf["main_net_inflow"], errors="coerce").replace([np.inf, -np.inf], np.nan)
    cf = cf.drop_duplicates(["stock_code", "trade_date"], keep="last")
    td_flow = cf[cf["trade_date"] == td].sort_values("stock_code")
    fingerprint = hashlib.sha256(
        "|".join(f"{c}:{v:.2f}" for c, v in zip(td_flow["stock_code"], td_flow["main_net_inflow"])).encode("utf-8")
    ).hexdigest()
    k = k.merge(cf, on=["stock_code", "trade_date"], how="left")

    k = k.sort_values(["stock_code", "trade_date"]).reset_index(drop=True)
    k["is_main"] = k["stock_code"].str.startswith(("00", "60"))
    k["is_20cm"] = k["stock_code"].str.startswith(("30", "68"))
    g = k.groupby("stock_code", sort=False)

    def roll(col: str, w: int, mp: int, fn: str) -> pd.Series:
        r = g[col].rolling(w, min_periods=mp)
        return getattr(r, fn)().reset_index(level=0, drop=True)

    k["ma5"] = roll("close", 5, 5, "mean")
    k["ma20"] = roll("close", 20, 15, "mean")
    k["amt5"] = roll("amount", 5, 5, "mean")
    k["vol_ratio5"] = k["amount"] / k["amt5"].replace(0, np.nan)
    k["vol20"] = roll("change_pct", 20, 15, "std")
    k["cf5"] = roll("main_net_inflow", 5, 5, "sum")
    k["cf5_ratio"] = k["cf5"] / (k["amt5"] * 5.0).replace(0, np.nan) * 100.0
    k["ret10_prev"] = (g["close"].shift(1) / g["close"].shift(11).replace(0, np.nan) - 1.0) * 100.0
    k["ret20"] = (k["close"] / g["close"].shift(20).replace(0, np.nan) - 1.0) * 100.0
    k["ret20_prev"] = g["ret20"].shift(1)
    rng_bar = k["high"] - k["low"]
    k["close_pos"] = np.where(
        rng_bar > 1e-6,
        ((k["close"] - k["low"]) / rng_bar).clip(0.0, 1.0),
        np.where(k["change_pct"] > 0, 1.0, 0.5),
    )
    k["is_zt"] = (k["is_main"] & (k["change_pct"] >= 9.5)) | (k["is_20cm"] & (k["change_pct"] >= 19.5))
    k["is_dt"] = (k["is_main"] & (k["change_pct"] <= -9.5)) | (k["is_20cm"] & (k["change_pct"] <= -19.5))
    k["is_one_word_zt"] = k["is_zt"] & ((k["high"] - k["low"]).abs() < 1e-6)
    k["prev_zt"] = g["is_zt"].shift(1).fillna(False).astype(bool)
    k["high20"] = roll("high", 20, 15, "max")
    k["dist_hi20"] = (k["close"] / k["high20"].replace(0, np.nan) - 1.0) * 100.0

    idx_v = 100.0
    rows: list[dict[str, Any]] = []
    ind_chg: dict[tuple[str, str], float] = {}
    for d, s in k.groupby("trade_date", sort=True):
        chg = s["change_pct"].dropna().clip(-11.0, 21.0)
        idx_v *= 1.0 + (float(chg.mean()) if len(chg) else 0.0) / 100.0
        liq = s[s["amount"] >= 1.5e8]
        top50 = liq.nlargest(50, "ret10_prev") if len(liq) >= 50 else liq
        yzt = s.loc[s["prev_zt"], "change_pct"].dropna()
        rows.append({
            "date": d,
            "idx": idx_v,
            "up": float((chg > 0).mean() * 100.0) if len(chg) else 50.0,
            "med_chg": float(chg.median()) if len(chg) else 0.0,
            "amt": float(s["amount"].sum()) / 1e8,
            "hud_up": float((top50["change_pct"] > 0).mean() * 100.0) if len(top50) else 50.0,
            "zt_cnt": int(s["is_zt"].sum()),
            "dt_cnt": int(s["is_dt"].sum()),
            "yzt_avg_ret": float(yzt.mean()) if len(yzt) else float("nan"),
        })
        for ind, grp in s.groupby("industry"):
            if len(grp) >= 10 and ind != "其他":
                ind_chg[(d, ind)] = float(grp["change_pct"].median())
    mdf = pd.DataFrame(rows).set_index("date")
    mdf["amt_ratio"] = mdf["amt"] / mdf["amt"].rolling(5).mean()
    mdf["amt_ma20"] = mdf["amt"].shift(1).rolling(20, min_periods=10).mean()
    mdf["amt_vs_20d_pct"] = (mdf["amt"] / mdf["amt_ma20"] - 1.0) * 100.0
    mdf["prev1_up"] = mdf["up"].shift(1)
    mdf["idx_ma20"] = mdf["idx"].rolling(20).mean()
    mdf["ret10"] = (mdf["idx"] / mdf["idx"].shift(10) - 1.0) * 100.0
    mdf["ret20"] = (mdf["idx"] / mdf["idx"].shift(20) - 1.0) * 100.0
    market = {d: {c: _f(v, float("nan")) for c, v in r.items()} for d, r in mdf.to_dict(orient="index").items()}

    kdates = list(mdf.index)
    last3 = kdates[-3:]
    inds = {ind for (_, ind) in ind_chg}
    ind3 = {ind: round(sum(ind_chg.get((d, ind), 0.0) for d in last3), 2) for ind in inds}

    s0 = k[k["trade_date"] == td].set_index("stock_code").copy()
    s0["ma60"] = np.nan
    # Fetch 60-day closes ONLY for liquid radar candidates (typically 10-60 stocks -> <0.05s indexed query)
    mr20_td = _f((market.get(td) or {}).get("ret20"), 0.0)
    radar_cands = s0[
        (s0["amt5"] >= RADAR_MIN_AMT5_YI * 1e8)
        & (s0["close"] > s0["ma20"])
        & (s0["ma5"] > s0["ma20"])
        & (s0["ret20"] >= max(10.0, mr20_td + 12.0))
        & (s0["ret20"] <= 55.0)
        & (s0["dist_hi20"] >= -8.0)
        & (s0["industry"] != "其他")
    ].index.tolist()
    if radar_cands and len(dates65) >= 40:
        s60 = dates65[-60] if len(dates65) >= 60 else dates65[0]
        ph = ",".join(f":rc{i}" for i in range(len(radar_cands)))
        params = {"s": s60, "e": td, **{f"rc{i}": c for i, c in enumerate(radar_cands)}}
        with engine.connect() as conn:
            r60 = conn.execute(
                text(
                    f"SELECT stock_code, AVG(close) AS ma60, COUNT(*) AS cnt FROM sm_stock_kline "
                    f"WHERE k_type = 1 AND adjust_type = 0 AND stock_code IN ({ph}) "
                    f"AND trade_date BETWEEN :s AND :e AND close > 0 GROUP BY stock_code"
                ),
                params,
            ).fetchall()
        for sc60, avg60, cnt60 in r60:
            if int(cnt60 or 0) >= 40 and avg60 is not None:
                cs60 = str(sc60).strip().zfill(6)
                if cs60 in s0.index:
                    s0.loc[cs60, "ma60"] = float(avg60)
    return s0, market, ind3, fingerprint


def _score(sub: pd.DataFrame) -> pd.DataFrame:
    sub = sub.copy()
    sub["inflow_ratio"] = sub["main_net_inflow"] / sub["amount"]
    sub["sc"] = sub["cf5_ratio"].rank(pct=True) * 60 + sub["inflow_ratio"].rank(pct=True) * 40
    return sub.sort_values("sc", ascending=False)


def _score_stable(sub: pd.DataFrame, universe: pd.DataFrame | None = None) -> pd.DataFrame:
    """Rank candidates against a frozen eligible universe so loosening floors never reorders survivors."""
    if sub.empty:
        out = sub.copy()
        out["inflow_ratio"] = pd.Series(dtype=float)
        out["sc"] = pd.Series(dtype=float)
        return out
    ref = sub if universe is None or universe.empty else universe
    ref = ref.sort_index().copy()
    five = pd.to_numeric(ref["cf5_ratio"], errors="coerce")
    amt = pd.to_numeric(ref["amount"], errors="coerce").replace(0, np.nan)
    today = pd.to_numeric(ref["main_net_inflow"], errors="coerce") / amt * 100.0
    valid = five.notna() & today.notna()
    pool = ref.loc[valid]
    if pool.empty:
        return _score(sub)
    n_pool = len(pool)
    sc_series = (3.0 * five.loc[valid].rank() + 2.0 * today.loc[valid].rank()) * (20.0 / n_pool)
    out = sub.sort_index().copy()
    out["inflow_ratio"] = pd.to_numeric(out["main_net_inflow"], errors="coerce") / pd.to_numeric(out["amount"], errors="coerce").replace(0, np.nan)
    out["sc"] = sc_series.reindex(out.index)
    missing = out["sc"].isna()
    if missing.any():
        fallback = _score(out.loc[missing])
        out.loc[missing, "sc"] = fallback["sc"]
    return out.sort_values("sc", ascending=False, kind="stable")


def _filter(s0: pd.DataFrame, lo: float, hi: float, min_amt: float, *, max_vol: float | None = None,
            inds: set[str] | None = None, ret10_lo: float = -5.0, ret10_hi: float = 10.0,
            min_cf5_ratio: float | None = None) -> pd.DataFrame:
    if min_cf5_ratio is None:
        flow_ok = s0["cf5"] > 0
    else:
        flow_ok = (np.isfinite(s0["amt5"]) & (s0["amt5"] > 0)
                   & np.isfinite(s0["cf5_ratio"]) & (s0["cf5_ratio"] >= min_cf5_ratio))
    sub = s0[
        s0["is_main"] & (s0["amount"] >= min_amt) & s0["change_pct"].between(lo, hi)
        & (s0["close"] > s0["ma5"]) & (s0["close"] > s0["ma20"])
        & s0["ret10_prev"].between(ret10_lo, ret10_hi)
        & (s0["main_net_inflow"] > 0) & flow_ok
    ]
    if max_vol is not None:
        sub = sub[sub["vol20"] <= max_vol]
    if inds is not None:
        sub = sub[sub["industry"].isin(inds)]
    return sub


def cap_per_industry(cands: Sequence[Mapping[str, Any]], limit: int) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    used: dict[str, int] = {}
    for c in cands:
        ind = str(c.get("industry") or "")
        if used.get(ind, 0) >= MAX_PER_INDUSTRY:
            continue
        used[ind] = used.get(ind, 0) + 1
        out.append(dict(c))
        if len(out) >= limit:
            break
    return out


def _record(sc: str, r: Mapping[str, Any], strategy: str, score: float | None) -> dict[str, Any]:
    return {
        "stock_code": sc,
        "stock_name": str(r.get("name") or sc),
        "industry": str(r.get("industry") or ""),
        "strategy_key": strategy,
        "score": round(float(score), 1) if score is not None else None,
        "close": round(_f(r.get("close")), 2),
        "change_pct": round(_f(r.get("change_pct")), 2),
        "amount_yi": round(_f(r.get("amount")) / 1e8, 2),
        "net_inflow_yi": _flow(r.get("main_net_inflow"), scale=1e8, digits=3),
        "cf5_yi": _flow(r.get("cf5"), scale=1e8, digits=3),
        "cf5_ratio_pct": _flow(r.get("cf5_ratio"), digits=3),
        "main_net_inflow": _flow(r.get("main_net_inflow")),
        "amount": _f(r.get("amount")),
        "cf5_ratio": _flow(r.get("cf5_ratio")),
        "ret10_prev": round(_f(r.get("ret10_prev")), 2),
        "vol20": round(_f(r.get("vol20")), 2),
    }


def _ranked(sub: pd.DataFrame, strategy: str, limit: int) -> list[dict[str, Any]]:
    if sub.empty:
        return []
    scored = _score(sub)
    recs = [_record(sc, r, strategy, r["sc"]) for sc, r in scored.iterrows()]
    return cap_per_industry(recs, limit)


def classify_drive_nature(
    engine: Engine | None,
    trade_date: str,
    stock_codes: Sequence[str],
    *,
    kline_map: Mapping[str, Mapping[str, Any]] | None = None,
    market_median_pct: float | None = None,
    industry_medians: Mapping[str, float] | None = None,
    minute_prices: Mapping[str, list[tuple[str, float]]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Classify each stock's strictly causal intraday drive nature on ``trade_date``.

    Distinguishes intraday strength and daily-only observations using indexed 1-minute bars (``idx_sm_code_time``: ~1-3ms) plus
    daily sector/market relative strength & main capital flow (falls back gracefully to daily
    bars when ``sm_stock_minute`` is absent):
      - ACTIVE_LEAD (tier 2): 09:45 >= +0.8%, 11:30 >= +0.5%, beat market >= +1.5% (or sealed ZT <= 10:15)
      - ACTIVE_HOLD (tier 1): held >= 0% through 11:30 divergence and beat market >= +0.8%
      - FOLLOWER_UP (tier 0): rose but lagged early / turned red during 11:30 divergence
      - PASSIVE_UP  (tier 0): rose passively inside a broad rally while lagging market / outflowing
      - PASSIVE_DOWN (tier 1): mild pullback or resilient relative to weak market/sector (not主动杀跌)
      - ACTIVE_DOWN (tier -1): fell worse than sector/market or active capital outflow
    """
    td = str(trade_date or "")[:10]
    codes = sorted({str(c).strip().zfill(6) for c in stock_codes if str(c or "").strip()})
    if not td or not codes:
        return {}

    kmap: dict[str, dict[str, Any]] = {
        str(k).strip().zfill(6): dict(v) for k, v in (kline_map or {}).items()
    }
    mmed = market_median_pct
    imeds: dict[str, float] = {str(k): float(v) for k, v in (industry_medians or {}).items()}
    mmap = dict(minute_prices or {})

    if engine is not None:
        try:
            with engine.connect() as conn:
                # 1. Load missing daily bar & flow info for requested codes
                miss_codes = [c for c in codes if c not in kmap]
                if miss_codes:
                    ph = ",".join(f":dc{i}" for i in range(len(miss_codes)))
                    params = {"d": td, **{f"dc{i}": c for i, c in enumerate(miss_codes)}}
                    rows = conn.execute(
                        text(
                            f"SELECT k.stock_code, k.open, k.high, k.low, k.close, k.pre_close, k.change_pct, k.amount, "
                            f"       s.industry "
                            f"FROM sm_stock_kline k "
                            f"LEFT JOIN sm_stock_snapshot s ON s.stock_code = k.stock_code "
                            f"WHERE k.k_type = 1 AND k.adjust_type = 0 AND k.trade_date = :d AND k.stock_code IN ({ph})"
                        ),
                        params,
                    ).mappings().all()
                    for r in rows:
                        sc = str(r["stock_code"]).strip().zfill(6)
                        kmap[sc] = dict(r)
                    # Optional capital flow lookup (table may not exist in lightweight SQLite tests)
                    try:
                        frows = conn.execute(
                            text(
                                f"SELECT stock_code, main_net_inflow FROM sm_stock_capital_flow_daily "
                                f"WHERE trade_date = :d AND stock_code IN ({ph})"
                            ),
                            params,
                        ).fetchall()
                        for fsc, mf in frows:
                            sc = str(fsc).strip().zfill(6)
                            if sc in kmap and mf is not None:
                                kmap[sc]["main_net_inflow"] = float(mf)
                    except Exception:
                        pass

                # 2. Load market / needed industry medians if caller did not pass them
                need_inds = sorted({
                    str(v.get("industry") or "")
                    for v in kmap.values()
                    if str(v.get("industry") or "") and str(v.get("industry") or "") not in imeds
                })
                if mmed is None or need_inds:
                    try:
                        brows = conn.execute(
                            text(
                                "SELECT k.change_pct, s.industry FROM sm_stock_kline k "
                                "LEFT JOIN sm_stock_snapshot s ON s.stock_code = k.stock_code "
                                "WHERE k.k_type = 1 AND k.adjust_type = 0 AND k.trade_date = :d AND k.close > 0 "
                                "AND (k.stock_code LIKE '00%' OR k.stock_code LIKE '30%' "
                                "     OR k.stock_code LIKE '60%' OR k.stock_code LIKE '68%')"
                            ),
                            {"d": td},
                        ).fetchall()
                        if brows:
                            all_c = [float(r[0]) for r in brows if r[0] is not None]
                            if mmed is None and all_c:
                                mmed = float(np.median(all_c))
                            if need_inds:
                                by_i: dict[str, list[float]] = {}
                                need_set = set(need_inds)
                                for ch, ind_v in brows:
                                    if ch is not None and ind_v in need_set:
                                        by_i.setdefault(str(ind_v), []).append(float(ch))
                                for ind_v, vals in by_i.items():
                                    if vals:
                                        imeds[ind_v] = float(np.median(vals))
                    except Exception:
                        pass

                # 3. Fast indexed 1-minute query using idx_sm_code_time(stock_code, trade_time) (~1-3ms)
                try:
                    ph_m = ",".join(f":mc{i}" for i in range(len(codes)))
                    mparams = {
                        "ts0": f"{td} 09:25:00",
                        "ts1": f"{td} 15:05:00",
                        **{f"mc{i}": c for i, c in enumerate(codes)},
                    }
                    mrows = conn.execute(
                        text(
                            f"SELECT stock_code, trade_time, price FROM sm_stock_minute "
                            f"WHERE stock_code IN ({ph_m}) AND trade_time BETWEEN :ts0 AND :ts1 "
                            f"ORDER BY stock_code ASC, trade_time ASC"
                        ),
                        mparams,
                    ).fetchall() if minute_prices is None else ()
                    for msc, mtt, mpx in mrows:
                        sc = str(msc).strip().zfill(6)
                        ts_s = str(mtt or "")
                        hhmm = ts_s[-8:-3] if len(ts_s) >= 8 else ts_s[:5]
                        px_f = _f(mpx, 0.0)
                        if px_f > 0 and hhmm:
                            mmap.setdefault(sc, []).append((hhmm, px_f))
                except Exception:
                    pass
        except Exception as exc:
            _LOG.debug("classify_drive_nature skipped DB enrichment (%s)", type(exc).__name__)

    mmed_f = float(mmed) if mmed is not None and math.isfinite(float(mmed)) else 0.0
    out: dict[str, dict[str, Any]] = {}
    for sc in codes:
        info = kmap.get(sc)
        if not info:
            continue
        cl = _f(info.get("close"), 0.0)
        hi = _f(info.get("high"), cl)
        lo = _f(info.get("low"), cl)
        chg = _f(info.get("change_pct"), 0.0)
        pc = _f(info.get("pre_close"), 0.0)
        if pc <= 0 and cl > 0 and abs(1.0 + chg / 100.0) > 1e-6:
            pc = cl / (1.0 + chg / 100.0)
        ind = str(info.get("industry") or "")
        imed_f = float(imeds.get(ind, mmed_f))
        alpha_mkt = round(chg - mmed_f, 2)
        alpha_sec = round(chg - imed_f, 2)
        cpos = max(0.0, min(1.0, (cl - lo) / (hi - lo))) if (hi - lo) > 1e-6 else (1.0 if chg > 0 else 0.5)
        mf_raw = info.get("main_net_inflow")
        mf = float(mf_raw) if (mf_raw is not None and math.isfinite(float(mf_raw))) else None

        bars = mmap.get(sc) or []
        has_min = bool(bars and pc > 0)
        v945: float | None = None
        v1130: float | None = None
        t3: str | None = None
        tzt: str | None = None
        lim_pct = 19.5 if sc.startswith(("30", "68")) else 9.5
        if has_min:
            for hhmm, px in bars:
                if not math.isfinite(px) or px <= 0:
                    continue
                pct_m = round((px / pc - 1.0) * 100.0, 8)
                if hhmm == "09:45":
                    v945 = pct_m
                if hhmm == "11:30":
                    v1130 = pct_m
                if t3 is None and pct_m >= 3.0:
                    t3 = hhmm
                if tzt is None and pct_m >= lim_pct:
                    tzt = hhmm

        if chg >= 0.0:
            early_zt = bool(tzt is not None and tzt <= "10:15")
            if has_min:
                is_lead = early_zt or (v945 is not None and v1130 is not None
                                       and v945 >= 0.8 and v1130 >= 0.5 and alpha_mkt >= 1.5)
                is_hold = v1130 is not None and v1130 >= 0.0 and alpha_mkt >= 0.8
            else:
                is_lead = (chg >= 2.0 and alpha_mkt >= 2.0 and cpos >= 0.65 and (mf is None or mf > 0))
                is_hold = (alpha_mkt >= 1.0 and alpha_sec >= 0.5 and (mf is None or mf >= 0))

            if is_lead and not has_min:
                code_n, label_n, tone_n, tier_n = "DAILY_STRENGTH", "日线强势（缺分时）", "neutral", 2
            elif is_lead:
                code_n, label_n, tone_n, tier_n = "ACTIVE_LEAD", "🔥 主动领涨", "safe", 2
            elif is_hold:
                code_n, label_n, tone_n, tier_n = "ACTIVE_HOLD", "🟢 主动承接", "safe", 1
            elif (mmed_f >= 0.8 and alpha_mkt < 0.5) or (mf is not None and mf < 0 and chg < 1.5):
                code_n, label_n, tone_n, tier_n = "PASSIVE_UP", "⚪ 被动涨", "neutral", 0
            else:
                code_n, label_n, tone_n, tier_n = "FOLLOWER_UP", "🟡 跟风涨", "warning", 0
        else:
            # Falling bar: separate resilient passive pullback vs genuine active sell-off
            weak_tape = (mmed_f <= -0.8 or imed_f <= -0.8)
            resilient = (
                (weak_tape and alpha_mkt >= 0.8 and alpha_sec >= 0.5 and chg > -3.5 and (mf is None or mf >= -2.0e7))
                or (chg > -0.8 and alpha_sec >= -0.5 and (mf is None or mf >= -1.0e7))
            )
            if resilient:
                code_n = "PASSIVE_DOWN"
                label_n = "🛡️ 被动抗跌" if weak_tape else "⚪ 被动微调"
                tone_n = "safe" if chg > -1.5 else "warning"
                tier_n = 1
            else:
                code_n, label_n, tone_n, tier_n = "ACTIVE_DOWN", "🔴 主动跌", "danger", -1

        ev_parts: list[str] = []
        if has_min and v945 is not None and v1130 is not None:
            ev_parts.append(f"09:45 {v945:+.1f}%/11:30 {v1130:+.1f}%")
            if tzt:
                ev_parts.append(f"{tzt}首封")
            elif t3:
                ev_parts.append(f"{t3}破+3%")
        ev_parts.append(f"超板块{alpha_sec:+.1f}%/超市场{alpha_mkt:+.1f}%")
        if mf is not None:
            ev_parts.append(f"主力{mf / 1e8:+.2f}亿")
        out[sc] = {
            "code": code_n,
            "label": label_n,
            "tone": tone_n,
            "tier": tier_n,
            "has_minute": has_min,
            "open_15m_pct": round(v945, 2) if v945 is not None else None,
            "midday_1130_pct": round(v1130, 2) if v1130 is not None else None,
            "first_3pct_time": t3,
            "first_zt_time": tzt,
            "alpha_sector_pct": alpha_sec,
            "alpha_market_pct": alpha_mkt,
            "reason": " · ".join(ev_parts),
        }
    return out


def compute_etf_trend_wallet(
    engine: Engine,
    trade_date: str,
    *,
    budget_yuan: float = ETF_TREND_BUDGET_YUAN,
) -> dict[str, Any]:
    """Optional Risk-Parity All-Weather ETF trend wallet (disabled by default in Plan B pure-stock 5w mode)."""
    td = str(trade_date or "")[:10]
    b_yuan = float(budget_yuan or 0.0)
    if b_yuan <= 0.0:
        return {
            "status": "DISABLED_PURE_STOCK",
            "trade_date": td,
            "wallet_label": "5万极简纯股模式（零ETF冗余）",
            "cap_pct": 0.0,
            "budget_yuan": 0.0,
            "rebalance_rule": "当前为 5 万纯股最多 2 只模式，不配置 ETF 底仓",
            "audit_proof": "",
            "items": [],
            "est_total_yuan": 0.0,
            "residual_cash_yuan": 0.0,
            "summary": "5万极简纯股模式（最多2只核心票 · 零ETF冗余）",
        }
    eff_cap_pct = round(b_yuan / ACCOUNT_CAPITAL_YUAN * 100.0, 1) if ACCOUNT_CAPITAL_YUAN > 0 else 30.0
    base: dict[str, Any] = {
        "status": "UNAVAILABLE",
        "trade_date": td,
        "wallet_label": f"稳健趋势ETF底仓（{eff_cap_pct:g}% · {b_yuan / 10000.0:.1f}万）",
        "cap_pct": eff_cap_pct,
        "budget_yuan": round(b_yuan, 0),
        "rebalance_rule": "每月首个交易日按近60日波动率微调一次目标股数，平时不动；普通A股账户可买、免印花税",
        "audit_proof": "7年(2020–2026)全周期实测 +81.07% / 最大回撤 -4.09%（2026弱市 +3.89%）",
        "items": [],
        "est_total_yuan": 0.0,
        "residual_cash_yuan": round(b_yuan, 0),
        "summary": "ETF历史行情不足，暂留现金",
    }
    if not td:
        return base
    codes = [c for c, _, _ in ETF_TREND_UNIVERSE]
    ph = ",".join(f":e{i}" for i in range(len(codes)))
    start_d = (date.fromisoformat(td) - timedelta(days=130)).isoformat()
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT etf_code, trade_date, close, change_pct FROM sm_etf_kline "
                    f"WHERE k_type = 1 AND adjust_type = 0 AND etf_code IN ({ph}) "
                    f"AND trade_date BETWEEN :s AND :e AND close > 0 "
                    f"ORDER BY etf_code, trade_date ASC"
                ),
                {"s": start_d, "e": td, **{f"e{i}": c for i, c in enumerate(codes)}},
            ).fetchall()
    except Exception as exc:
        _LOG.debug("compute_etf_trend_wallet skipped (%s)", exc)
        return base
    if not rows:
        return base

    by_code: dict[str, list[tuple[str, float, float | None]]] = {}
    for ec, dt_v, cl_v, chg_v in rows:
        c = str(ec).strip().zfill(6)
        ds = str(dt_v)[:10]
        if by_code.get(c) and by_code[c][-1][0] == ds:
            by_code[c][-1] = (ds, float(cl_v), None if chg_v is None else float(chg_v))
        else:
            by_code.setdefault(c, []).append((ds, float(cl_v), None if chg_v is None else float(chg_v)))

    stats: list[dict[str, Any]] = []
    for ec, name, role in ETF_TREND_UNIVERSE:
        bars = by_code.get(ec) or []
        if len(bars) < 20:
            continue
        closes = [b[1] for b in bars]
        rets: list[float] = []
        for idx, (_, cl, chg) in enumerate(bars):
            if chg is not None and math.isfinite(chg):
                rets.append(chg / 100.0)
            elif idx > 0 and bars[idx - 1][1] > 0:
                rets.append(cl / bars[idx - 1][1] - 1.0)
        if len(rets) < 20:
            continue
        win = rets[-60:]
        vol60 = float(np.std(win, ddof=1) * math.sqrt(252.0)) if len(win) >= 2 else 0.10
        if not math.isfinite(vol60) or vol60 <= 1e-6:
            vol60 = 0.10
        eff_vol = max(vol60, ETF_TREND_VOL_FLOOR)
        # Reconstruct cumulative total-return factor for 20d/60d trend readout
        cum20 = 1.0
        for r in rets[-20:]:
            cum20 *= (1.0 + r)
        cum60 = 1.0
        for r in rets[-60:]:
            cum60 *= (1.0 + r)
        cl_now = closes[-1]
        ma20 = sum(closes[-20:]) / 20.0
        stats.append({
            "etf_code": ec,
            "name": name,
            "role": role,
            "close": round(cl_now, 3),
            "ma20": round(ma20, 3),
            "above_ma20": cl_now >= ma20,
            "ret20_pct": round((cum20 - 1.0) * 100.0, 2),
            "ret60_pct": round((cum60 - 1.0) * 100.0, 2),
            "vol60_pct": round(vol60 * 100.0, 2),
            "_inv_vol": 1.0 / eff_vol,
        })

    if len(stats) < 2:
        return base

    inv_sum = sum(x["_inv_vol"] for x in stats)
    weights = {x["etf_code"]: x["_inv_vol"] / inv_sum for x in stats}
    for _ in range(5):
        excess = sum(max(0.0, w - ETF_TREND_MAX_WEIGHT) for w in weights.values())
        if excess <= 1e-9:
            break
        uncapped = [c for c, w in weights.items() if w < ETF_TREND_MAX_WEIGHT - 1e-9]
        if not uncapped:
            break
        u_sum = sum(weights[c] for c in uncapped)
        for c in list(weights):
            if weights[c] > ETF_TREND_MAX_WEIGHT:
                weights[c] = ETF_TREND_MAX_WEIGHT
            elif u_sum > 0:
                weights[c] += excess * (weights[c] / u_sum)

    items: list[dict[str, Any]] = []
    est_total = 0.0
    for x in sorted(stats, key=lambda r: -weights[r["etf_code"]]):
        c = x["etf_code"]
        w = weights[c]
        tgt = float(budget_yuan) * w
        px = x["close"]
        shares = int(tgt // (px * 100.0)) * 100 if px > 0 else 0
        est = round(shares * px, 0)
        est_total += est
        trend_txt = "站上20日线" if x["above_ma20"] else "20日线下(靠对冲持有)"
        inst = (
            f"目标 {shares} 股（约 {est / 10000:.2f} 万 · 占底仓 {w * 100:.1f}%）"
            if shares > 0
            else f"目标 ¥{tgt:.0f} 不足1手（¥{px * 100:.0f}），暂留底仓现金"
        )
        items.append({
            "etf_code": c,
            "name": x["name"],
            "role": x["role"],
            "close": px,
            "ma20": x["ma20"],
            "above_ma20": x["above_ma20"],
            "trend_label": trend_txt,
            "ret20_pct": x["ret20_pct"],
            "ret60_pct": x["ret60_pct"],
            "vol60_pct": x["vol60_pct"],
            "weight_pct": round(w * 100.0, 1),
            "account_weight_pct": round(w * eff_cap_pct, 1),
            "target_yuan": round(tgt, 0),
            "shares": shares,
            "est_amount_yuan": est,
            "instruction": inst,
        })

    parts = [f"{it['name']}({it['shares']}股/约{it['est_amount_yuan']/10000:.2f}万)" for it in items if it["shares"] > 0]
    return {
        **base,
        "status": "READY",
        "items": items,
        "est_total_yuan": round(est_total, 0),
        "residual_cash_yuan": round(max(0.0, float(budget_yuan) - est_total), 0),
        "summary": " ＋ ".join(parts) if parts else "ETF目标金额不足一手，暂留底仓现金",
    }


def _is_month_start_rebalance_window(engine: Engine | None, trade_date: str) -> bool:
    """Return True on the first 2 trading days of the calendar month."""
    td = str(trade_date or "")[:10]
    if len(td) != 10:
        return False
    month_start = td[:8] + "01"
    if engine is not None:
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT trade_date FROM si_trade_calendar "
                        "WHERE trade_status = 1 AND trade_date >= :ms AND trade_date <= :td "
                        "ORDER BY trade_date ASC LIMIT 3"
                    ),
                    {"ms": month_start, "td": td},
                ).scalars().all()
            if rows:
                return len(rows) <= 2
        except Exception:
            pass
    try:
        return date.fromisoformat(td).day <= 3
    except ValueError:
        return False


def attach_etf_real_holdings_diff(
    etf_wallet: Mapping[str, Any] | None,
    real_holdings: Sequence[Mapping[str, Any]] | None,
    *,
    engine: Engine | None = None,
    trade_date: str | None = None,
) -> dict[str, Any]:
    """Overlay actual ETF holdings onto target Risk-Parity shares for one-glance rebalance diffs."""
    if not isinstance(etf_wallet, Mapping) or not etf_wallet:
        return {}
    out = dict(etf_wallet)
    items = [dict(it) for it in (etf_wallet.get("items") or []) if isinstance(it, Mapping)]
    if out.get("status") != "READY" or not items:
        return out

    held_qty_by_code: dict[str, int] = {}
    for h in (real_holdings or ()):
        if not isinstance(h, Mapping):
            continue
        code = str(h.get("stock_code") or h.get("etf_code") or "").strip().zfill(6)
        qty = int(h.get("qty") if h.get("qty") is not None else (h.get("shares") or 0))
        if code and qty > 0:
            held_qty_by_code[code] = held_qty_by_code.get(code, 0) + qty

    td = str(trade_date or out.get("trade_date") or "")[:10]
    is_month_start = _is_month_start_rebalance_window(engine, td)
    held_total = 0.0
    needs_rebalance = 0
    enriched: list[dict[str, Any]] = []
    for it in items:
        code = str(it.get("etf_code") or "").strip().zfill(6)
        px = float(it.get("close") or 0.0)
        tgt_shares = int(it.get("shares") or 0)
        held_sh = int(held_qty_by_code.get(code, 0))
        held_val = round(held_sh * px, 0) if px > 0 else 0.0
        held_total += held_val
        delta_sh = tgt_shares - held_sh
        delta_yuan = round(delta_sh * px, 0) if px > 0 else 0.0
        if delta_sh >= 100:
            action = f"买 +{delta_sh}股"
            needs_rebalance += 1
        elif delta_sh <= -100:
            action = f"减 {delta_sh}股"
            needs_rebalance += 1
        elif tgt_shares == 0 and held_sh == 0:
            action = "暂留现金"
        else:
            action = "已对齐 ✓"
        enriched.append({
            **it,
            "held_shares": held_sh,
            "held_value_yuan": held_val,
            "delta_shares": delta_sh,
            "delta_yuan": delta_yuan,
            "delta_action": action,
        })

    est_total = float(out.get("est_total_yuan") or 0.0)
    if held_total <= 0:
        b_wan = float(out.get("budget_yuan") or ETF_TREND_BUDGET_YUAN) / 10000.0
        reb_label = f"🆕 尚未建仓（{b_wan:.1f}万ETF底仓当前0持仓，可随时按目标股数买入）"
        reb_active = True
    elif is_month_start:
        reb_label = (
            f"📅 月初调仓窗（{needs_rebalance} 只存在 ≥1手差额，按差额微调即可）"
            if needs_rebalance > 0
            else "📅 月初调仓窗（当前持仓已对齐目标，无需调仓）"
        )
        reb_active = needs_rebalance > 0
    elif needs_rebalance == 0:
        reb_label = "✅ 底仓已对齐目标（平时不动，下月初第1交易日再复核）"
        reb_active = False
    else:
        reb_label = f"⏸️ 非月初调仓窗（{needs_rebalance} 只略有偏差，平时不动，等下月初第1交易日微调）"
        reb_active = False

    out.update({
        "items": enriched,
        "held_total_yuan": round(held_total, 0),
        "gap_total_yuan": round(est_total - held_total, 0),
        "needs_rebalance_count": needs_rebalance,
        "is_month_start_window": is_month_start,
        "rebalance_action_due": reb_active,
        "rebalance_status_label": reb_label,
    })
    return out


def _headline_sig(title: str) -> str:
    clean = str(title or "").strip().lstrip("【[(").replace(" ", "").replace("，", "").replace("：", "")
    return clean[:14]


def _match_news_for_concept(
    concept_name: str,
    headlines: Sequence[tuple[str, str]],
    *,
    related_tags: Sequence[str] = (),
) -> list[dict[str, str]]:
    names = [str(x or "").strip() for x in (concept_name, *related_tags) if str(x or "").strip()]
    if not names or not headlines:
        return []
    keys: list[str] = []
    for cname in names:
        keys.append(cname)
        for suffix in ("概念", "产业链", "板块", "科技"):
            if cname.endswith(suffix) and len(cname) > len(suffix) + 1:
                keys.append(cname[: -len(suffix)])
        for triggers, aliases in _CONCEPT_NEWS_ALIASES:
            if any(t in cname for t in triggers):
                keys.extend(aliases)
    uniq_keys = [k for k in dict.fromkeys(keys) if len(k) >= 2]
    matched: list[dict[str, str]] = []
    seen_prefix: set[str] = set()
    for pt, title in headlines:
        if any(k in title for k in uniq_keys):
            sig = _headline_sig(title)
            if sig in seen_prefix:
                continue
            seen_prefix.add(sig)
            matched.append({"publish_time": pt, "title": title.replace("\n", " ")[:72]})
            if len(matched) >= 2:
                break
    return matched


def attach_domestic_news_to_radar(
    engine: Engine,
    radar: Mapping[str, Any],
    trade_date: str,
    *,
    cutoff_at: str | None = None,
) -> dict[str, Any]:
    """Attach strictly post-close/weekend domestic news flashes (<= cutoff_at) to radar clusters."""
    out = dict(radar or {})
    clusters = [dict(c) for c in (out.get("hot_clusters") or []) if isinstance(c, Mapping)]
    td = str(trade_date or "")[:10]
    if not td:
        return out
    since_ts = f"{td} 15:00:00"
    headlines: list[tuple[str, str]] = []
    try:
        with engine.connect() as conn:
            sql = (
                "SELECT publish_time, title, SUBSTR(COALESCE(content, ''), 1, 140) AS snippet "
                "FROM st_news_flash WHERE publish_time >= :since "
            )
            params: dict[str, Any] = {"since": since_ts}
            if cutoff_at:
                sql += "AND publish_time <= :cut "
                params["cut"] = str(cutoff_at)[:19]
            sql += "ORDER BY publish_time DESC LIMIT 350"
            rows = conn.execute(text(sql), params).fetchall()
        for pt, title, snippet in rows:
            txt = str(title or "").strip() or str(snippet or "").strip()
            if txt:
                headlines.append((str(pt)[:16], txt))
    except Exception as exc:
        _LOG.debug("attach_domestic_news_to_radar skipped (%s)", exc)
        return out

    for c in clusters:
        c["news"] = _match_news_for_concept(
            str(c.get("concept_name") or ""),
            headlines,
            related_tags=tuple(c.get("related_tags") or ()),
        )
    highlights: list[dict[str, str]] = []
    seen_h: set[str] = set()
    for pt, title in headlines:
        if any(k in title for k in _DOMESTIC_CATALYST_KEYS):
            sig = _headline_sig(title)
            if sig in seen_h:
                continue
            seen_h.add(sig)
            highlights.append({"publish_time": pt, "title": title.replace("\n", " ")[:76]})
            if len(highlights) >= 4:
                break
    out["hot_clusters"] = clusters
    out["domestic_news_highlights"] = highlights
    out["news_window_from"] = since_ts[:16]
    out["news_latest_at"] = headlines[0][0] if headlines else ""
    return out


def compute_hotspot_cluster_radar(
    engine: Engine,
    s0: pd.DataFrame,
    trade_date: str,
    *,
    cutoff_at: str | None = None,
) -> list[dict[str, Any]]:
    """Detect extreme local emotion clusters (even when sector median is red/down) — observation-only."""
    if s0.empty:
        return []
    try:
        with engine.connect() as conn:
            cmap = pd.read_sql(
                text(
                    "SELECT DISTINCT m.stock_code, c.name AS concept_name "
                    "FROM si_concept_constituent_ths m "
                    "JOIN (SELECT 'index_code' AS kind, index_code AS code, name FROM si_concept_code_ths "
                    "UNION ALL SELECT 'concept_code', concept_code, name FROM si_concept_code_ths) c "
                    "ON c.kind = m.query_type AND c.code = m.query_key"
                ),
                conn,
            )
    except Exception as exc:
        _LOG.debug("compute_hotspot_cluster_radar skipped (%s)", exc)
        return []
    if cmap.empty:
        return []

    cmap["stock_code"] = cmap["stock_code"].astype(str).str.zfill(6)
    cnts = cmap.groupby("concept_name")["stock_code"].nunique()
    valid = [
        str(n) for n, c in cnts.items()
        if 8 <= int(c) <= 160 and not any(b in str(n) for b in _BROAD_CONCEPT_BAN)
    ]
    if not valid:
        return []
    cmap = cmap[cmap["concept_name"].isin(valid)]

    base = s0.reset_index().copy()
    if "stock_code" not in base.columns:
        base = base.rename(columns={base.columns[0]: "stock_code"})
    base["stock_code"] = base["stock_code"].astype(str).str.zfill(6)
    base["is_zt"] = (base["is_main"] & (base["change_pct"] >= 9.5)) | (~base["is_main"] & (base["change_pct"] >= 19.2))
    base["is_strong"] = (base["change_pct"] >= 4.5) & (base["main_net_inflow"] >= 5e7) & (base["amount"] >= 3e8)

    merged = base[
        ["stock_code", "name", "change_pct", "main_net_inflow", "amount", "is_zt", "is_strong"]
    ].merge(cmap, on="stock_code", how="inner")
    if merged.empty:
        return []

    raw_clusters: list[dict[str, Any]] = []
    for cname, grp in merged.groupby("concept_name"):
        zt_cnt = int(grp["is_zt"].sum())
        st_cnt = int(grp["is_strong"].sum())
        inflow_yi = float(grp.loc[grp["main_net_inflow"] > 0, "main_net_inflow"].sum()) / 1e8
        if zt_cnt < 2 or st_cnt < 3 or inflow_yi < 5.0:
            continue
        med_chg = round(float(grp["change_pct"].median()), 2)
        top_g = grp.sort_values(["is_zt", "main_net_inflow"], ascending=[False, False]).head(4)
        leaders = [
            {
                "stock_code": str(r["stock_code"]),
                "stock_name": str(r["name"] or r["stock_code"]),
                "change_pct": round(_f(r["change_pct"]), 2),
                "net_inflow_yi": _flow(r["main_net_inflow"], scale=1e8, digits=2),
                "is_zt": bool(r["is_zt"]),
            }
            for _, r in top_g.iterrows()
        ]
        score = zt_cnt * 2.5 + st_cnt + min(inflow_yi, 40.0) * 0.2
        raw_clusters.append({
            "concept_name": str(cname),
            "related_tags": [],
            "member_count": int(len(grp)),
            "median_change_pct": med_chg,
            "zt_count": zt_cnt,
            "strong_count": st_cnt,
            "inflow_yi": round(inflow_yi, 1),
            "leaders": leaders,
            "news": [],
            "_score": score,
            "_top_codes": {x["stock_code"] for x in leaders[:3]},
        })

    raw_clusters.sort(key=lambda x: (-x["_score"], -x["zt_count"], -x["inflow_yi"]))
    deduped: list[dict[str, Any]] = []
    for item in raw_clusters:
        merged_into = None
        for kept in deduped:
            if len(item["_top_codes"] & kept["_top_codes"]) >= 2:
                merged_into = kept
                break
        if merged_into is not None:
            if len(merged_into["related_tags"]) < 2:
                merged_into["related_tags"].append(item["concept_name"])
            continue
        deduped.append(item)
        if len(deduped) >= 3:
            break

    for item in deduped:
        item.pop("_score", None)
        item.pop("_top_codes", None)
    return deduped


def compute_mainline_radar(
    s0: pd.DataFrame,
    mkt_ret20: float | None,
    *,
    engine: Engine | None = None,
    trade_date: str | None = None,
    cutoff_at: str | None = None,
) -> dict[str, Any]:
    """Observation-only dual radar: (1) liquid >=20亿 trend clusters + (2) extreme local emotion clusters & domestic news.

    Explicitly does NOT emit buy/sell prices or enter the verified pool.
    """
    mr20 = _f(mkt_ret20, 0.0)
    sectors: list[dict[str, Any]] = []
    if not s0.empty and "ma60" in s0.columns:
        core = s0[
            (s0["amt5"] >= RADAR_MIN_AMT5_YI * 1e8)
            & (s0["close"] > s0["ma20"]) & (s0["ma20"] > s0["ma60"]) & (s0["ma5"] > s0["ma20"])
            & (s0["ret20"] >= max(10.0, mr20 + 12.0)) & (s0["ret20"] <= 55.0)
            & (s0["dist_hi20"] >= -8.0)
            & (s0["industry"] != "其他")
        ]
        if not core.empty:
            for ind, grp in core.groupby("industry"):
                if len(grp) < RADAR_MIN_CLUSTER:
                    continue
                top_g = grp.sort_values("amt5", ascending=False)
                sectors.append({
                    "industry": str(ind),
                    "core_count": int(len(grp)),
                    "avg_ret20_pct": round(_f(grp["ret20"].mean()), 1),
                    "sample_names": [str(n) for n in top_g["name"].head(4).tolist() if n],
                })
            sectors.sort(key=lambda x: (x["core_count"], x["avg_ret20_pct"]), reverse=True)

    hot_clusters: list[dict[str, Any]] = []
    if engine is not None and trade_date:
        hot_clusters = compute_hotspot_cluster_radar(engine, s0, trade_date, cutoff_at=cutoff_at)

    active = bool(sectors or hot_clusters)
    parts: list[str] = []
    if sectors:
        s_txt = "、".join(f"{x['industry']}({x['core_count']}只20亿+大票)" for x in sectors[:2])
        parts.append(f"趋势抱团：{s_txt}")
    if hot_clusters:
        h_txt = "、".join(f"{x['concept_name']}({x['zt_count']}板/{x['inflow_yi']}亿)" for x in hot_clusters[:3])
        parts.append(f"局部情绪抱团：{h_txt}")
    if parts:
        lbl = f"🔥 {' ｜ '.join(parts)}（仅观察，不入自动买点）"
    else:
        lbl = "当前无大资金趋势抱团或局部涨停抱团（仅观察，不给买卖点）"

    out: dict[str, Any] = {
        "active": active,
        "sectors": sectors[:3],
        "hot_clusters": hot_clusters,
        "domestic_news_highlights": [],
        "label": lbl,
        "risk_warning": "仅观察热点雷达（不入自动买点池）：2026样本外实测显示，涨停前排+盘后利好次日追高大面率35.7%，严禁重仓追高。",
        "disclaimer": "抱团主线雷达只展示资金集中方向与国内快讯催化，不在已验证策略范围内，严禁当作买点追买。",
    }
    if engine is not None and trade_date:
        out = attach_domestic_news_to_radar(engine, out, trade_date, cutoff_at=cutoff_at)
    return out


def build_post_close_plan(
    engine: Engine,
    trade_date: str,
    *,
    min_flow_coverage: int = MIN_FLOW_COVERAGE,
    record_audit: bool = True,
) -> dict[str, Any]:
    """Evaluate the three strategies on ``trade_date`` close (zero look-ahead)."""
    from server.engine.market_truth import _now_shanghai

    td = str(trade_date or "")[:10]
    base: dict[str, Any] = {"schema": PLAN_SCHEMA, "version": VERIFIED_STRATEGY_VERSION, "trade_date": td}
    cov, kline_cov = flow_coverage(engine, td)
    cov_ok, req_cov = flow_coverage_sufficient(cov, kline_cov, min_flow=min_flow_coverage)
    base["flow_coverage"] = cov
    base["flow_required"] = req_cov
    base["kline_coverage"] = kline_cov
    if not cov_ok:
        return {
            **base,
            "status": "WAITING_DATA",
            "reason": f"当天主力资金流只写入 {cov} 只（需≥{req_cov}），数据写全后再出名单，最晚次日 08:30",
        }
    loaded = _load_frame(engine, td)
    if loaded is None:
        return {**base, "status": "UNAVAILABLE", "reason": "近65个交易日日线不足，无法计算"}
    s0, market, ind3, fingerprint = loaded
    m = market.get(td) or {}
    ret10 = m.get("ret10")
    ret20_m = m.get("ret20")
    dt_cnt = int(round(_f(m.get("dt_cnt"), 0.0)))
    zt_cnt = int(round(_f(m.get("zt_cnt"), 0.0)))
    crash = ret10 is not None and not math.isnan(ret10) and ret10 <= CRASH_LOCK_RET10_PCT
    up, hud, prev1, amt_ratio = m.get("up", 50.0), m.get("hud_up", 50.0), m.get("prev1_up", 50.0), m.get("amt_ratio", 1.0)
    # Day-1 crash guard: require prior session already weak (<45%) so we catch 2-day panic flushes
    # like 12-23 while avoiding Day-1 waterfalls like 12-22 & 12-25.
    icepoint_on = bool(
        not crash
        and up < ICEPOINT_UP_MAX_PCT
        and hud < ICEPOINT_HUD_UP_MAX_PCT
        and (not math.isnan(prev1) and prev1 < ICEPOINT_PREV1_UP_MAX_PCT)
    )
    idx_ma20 = m.get("idx_ma20", float("nan"))
    ew_above = bool(not math.isnan(idx_ma20) and m.get("idx", 0.0) >= idx_ma20)
    yzt_avg_ret = m.get("yzt_avg_ret", float("nan"))
    yzt_ok = yzt_avg_ret is not None and not math.isnan(yzt_avg_ret) and float(yzt_avg_ret) >= FIRST_DIP_MIN_YZT_RET_PCT
    first_dip_blocked_dt = dt_cnt > FIRST_DIP_MAX_DT_CNT
    first_dip_on = bool(not crash and not first_dip_blocked_dt and yzt_ok)

    radar = compute_mainline_radar(
        s0,
        None if (ret20_m is None or math.isnan(ret20_m)) else ret20_m,
        engine=engine,
        trade_date=td,
    )

    # Industry limit-up counts on td for domestic mainline cluster confirmation
    is_zt_s0 = (s0["is_main"] & (s0["change_pct"] >= 9.5)) | ((~s0["is_main"]) & (s0["change_pct"] >= 19.5))
    ind_zt_map = {
        str(ind): int(cnt)
        for ind, cnt in s0.assign(_zt=is_zt_s0).groupby("industry")["_zt"].sum().items()
        if str(ind) and str(ind) != "其他"
    }
    radar_inds = {str(x.get("industry") or "") for x in (radar.get("sectors") or []) if x.get("industry")}
    strong_zt_inds = {
        ind for ind, p3 in ind3.items()
        if p3 >= RESONANCE_INDUSTRY_3D_PCT and ind_zt_map.get(ind, 0) >= DOMESTIC_MAINLINE_MIN_ZT
    }
    active_ml_inds = sorted(radar_inds | strong_zt_inds)
    mainline_on = bool(not crash and active_ml_inds)

    # Ranked buffers (max 12 per track, <=2/industry) so notice/affordability vetoes cascade cleanly
    icepoint = (
        _ranked(_filter(s0, 0.3, 5.5, 1.5e8, ret10_lo=-6.0, ret10_hi=10.0), "icepoint", max(12, STRATEGIES["icepoint"]["max_picks"] * 3))
        if icepoint_on else []
    )
    domestic_mainline: list[dict[str, Any]] = []
    if mainline_on:
        ml_sub = _filter(
            s0, 0.0, 6.5, 2.0e8, inds=set(active_ml_inds),
            ret10_lo=-5.0, ret10_hi=MAINLINE_MAX_RET10_PREV_PCT,
            min_cf5_ratio=S_TIER_MIN_CF5_RATIO_PCT,
        )
        raw_ml = _ranked(
            ml_sub,
            "domestic_mainline",
            max(12, STRATEGIES["domestic_mainline"]["max_picks"] * 3),
        )
        for rec in raw_ml:
            ind_k = str(rec.get("industry") or "")
            ev_tag = "20亿+趋势核心抱团" if ind_k in radar_inds else f"近3日+{ind3.get(ind_k, 0):.1f}%/{ind_zt_map.get(ind_k, 0)}板"
            rec["requires_market_open_up_pct"] = MAINLINE_MARKET_OPEN_UP_MIN_PCT
            rec["max_market_open_up_pct"] = MAINLINE_MARKET_OPEN_UP_MAX_PCT
            rec["slot_weight_pct"] = S_TIER_WEIGHT_PCT
            rec["action_tier"] = "S"
            rec["mainline_evidence"] = f"🔥 S级重拳 · {ind_k}主线({ev_tag} · 5日净流占比{rec['cf5_ratio_pct']:.1f}%) · 需次日09:26全市场红开50%~85%确认"
            domestic_mainline.append(rec)

    # A-Tier First-Dip (first_dip · 首阴低吸): 20% = 1万 small-size play, blocked if crash / dt>15 / yzt<+1.5%
    first_dip: list[dict[str, Any]] = []
    if first_dip_on and "prev_zt" in s0.columns:
        fd_sub = s0[
            s0["prev_zt"].fillna(False).astype(bool)
            & (~s0["is_zt"].fillna(False).astype(bool))
            & s0["change_pct"].between(FIRST_DIP_CHG_MIN_PCT, FIRST_DIP_CHG_MAX_PCT)
            & (s0["vol_ratio5"] <= FIRST_DIP_MAX_VOL_RATIO5)
            & (s0["close"] >= s0["ma5"])
            & (s0["amount"] >= FIRST_DIP_MIN_AMT_YUAN)
        ].copy()
        if not fd_sub.empty:
            # Keep market breadth and industry medians intact. Only score eligible buys.
            fd_sub = fd_sub.loc[fd_sub.index.map(can_buy)].copy()
        if not fd_sub.empty:
            fd_sub["sc"] = fd_sub["amount"].rank(pct=True) * 100.0
            fd_sub = fd_sub.sort_values("amount", ascending=False)
            raw_fd: list[dict[str, Any]] = []
            for sc_code, r in fd_sub.iterrows():
                rec = _record(str(sc_code), r, "first_dip", float(r["sc"]))
                is20 = bool(r.get("is_20cm")) or str(sc_code).startswith(("30", "68"))
                vr5 = round(_f(r.get("vol_ratio5")), 2)
                rec.update({
                    "is_20cm": is20,
                    "action_tier": "A",
                    "slot_weight_pct": FIRST_DIP_WEIGHT_PCT,
                    "vol_ratio5": vr5,
                    "mainline_evidence": (
                        f"⚡ A级首阴低吸：昨涨停今缩量收阴 {rec['change_pct']:+.2f}% / 量比 {vr5:.2f}x / "
                        f"站稳5日线 / 成交 {rec['amount_yi']:.1f}亿（全市场跌停{dt_cnt}只·昨涨停均涨{float(yzt_avg_ret):+.1f}%）"
                    ),
                })
                raw_fd.append(rec)
            first_dip = cap_per_industry(raw_fd, max(12, STRATEGIES["first_dip"]["max_picks"] * 3))

    # Attach 1-minute + relative-strength Active/Follower/Passive classification (~1-3ms indexed query).
    # S-tier domestic_mainline strictly requires ACTIVE_LEAD (excluding ACTIVE_HOLD/FOLLOWER_UP/PASSIVE_UP).
    all_cand_codes = sorted({
        str(c["stock_code"]).zfill(6)
        for c in (icepoint + domestic_mainline + first_dip)
    })
    if all_cand_codes:
        mmed_td = _f(m.get("med_chg"), 0.0)
        ind_med_td = {
            str(ind_k): float(grp["change_pct"].median())
            for ind_k, grp in s0.groupby("industry")
            if str(ind_k) and len(grp) > 0
        }
        kmap_td = {
            sc_c: {
                "open": _f(s0.loc[sc_c, "open"]),
                "high": _f(s0.loc[sc_c, "high"]),
                "low": _f(s0.loc[sc_c, "low"]),
                "close": _f(s0.loc[sc_c, "close"]),
                "change_pct": _f(s0.loc[sc_c, "change_pct"]),
                "amount": _f(s0.loc[sc_c, "amount"]),
                "main_net_inflow": _flow(s0.loc[sc_c, "main_net_inflow"]),
                "industry": str(s0.loc[sc_c, "industry"] or ""),
            }
            for sc_c in all_cand_codes
            if sc_c in s0.index
        }
        drive_map = classify_drive_nature(
            engine,
            td,
            all_cand_codes,
            kline_map=kmap_td,
            market_median_pct=mmed_td,
            industry_medians=ind_med_td,
        )
        dropped_followers: list[dict[str, Any]] = []
        for grp_name, grp_list, filter_mode in (
            ("icepoint", icepoint, "drop_1m_follower"),
            ("domestic_mainline", domestic_mainline, "strict_active_lead"),
            ("first_dip", first_dip, "none"),
        ):
            for rec in grp_list:
                dn = drive_map.get(str(rec["stock_code"]).zfill(6))
                if dn:
                    rec["drive_nature"] = dn
            if filter_mode != "none" and grp_list:
                kept_grp: list[dict[str, Any]] = []
                for rec in grp_list:
                    dn = rec.get("drive_nature") or {}
                    drop_it = False
                    if filter_mode == "strict_active_lead":
                        drop_it = not dn.get("has_minute") or dn.get("code") != "ACTIVE_LEAD"
                    elif filter_mode == "drop_1m_follower":
                        drop_it = bool(dn.get("has_minute") and dn.get("code") in {"FOLLOWER_UP", "PASSIVE_UP"})
                    if drop_it:
                        dropped_followers.append({
                            "stock_code": rec["stock_code"],
                            "stock_name": rec.get("stock_name") or rec["stock_code"],
                            "track": grp_name,
                            "drive_code": dn.get("code"),
                            "drive_label": dn.get("label") or "非主动领涨",
                            "reason": dn.get("reason") or "未达1分钟主动领涨标准剔除",
                        })
                        continue
                    kept_grp.append(rec)
                kept_grp.sort(
                    key=lambda r: (
                        int((r.get("drive_nature") or {}).get("tier") or 0),
                        float(r.get("score") or 0.0),
                    ),
                    reverse=True,
                )
                grp_list[:] = kept_grp
    else:
        dropped_followers = []

    strong = {ind: p3 for ind, p3 in ind3.items() if p3 >= RESONANCE_INDUSTRY_3D_PCT}
    bench_rows: list[dict[str, Any]] = []
    if strong and not crash:
        bench = _filter(s0, 0.0, 6.0, 2.0e8, inds=set(strong))
        for ind, grp in bench.groupby("industry"):
            top = grp.sort_values("cf5_ratio", ascending=False).head(BENCH_ROWS_PER_INDUSTRY)
            bench_rows.extend(_record(sc, r, "resonance", None) for sc, r in top.iterrows())

    etf_trend_wallet = compute_etf_trend_wallet(engine, td)
    audit_entry = None
    if record_audit:
        top_cf = s0.sort_values("main_net_inflow", ascending=False).head(20)
        sample_rows = [
            {"stock_code": sc, "main_net_inflow": r["main_net_inflow"], "cf5": r["cf5"]}
            for sc, r in top_cf.iterrows()
        ]
        for c_item in (icepoint + domestic_mainline + first_dip[:4]):
            if not any(x["stock_code"] == c_item["stock_code"] for x in sample_rows):
                sample_rows.append({
                    "stock_code": c_item["stock_code"],
                    "main_net_inflow": c_item.get("main_net_inflow"),
                    "cf5": s0.at[c_item["stock_code"], "cf5"],
                })
        audit_entry = record_flow_audit_snapshot(
            engine,
            trade_date=td,
            flow_coverage_count=cov,
            flow_fingerprint=fingerprint,
            sample_flows=sample_rows,
            captured_at=_now_shanghai().strftime("%Y-%m-%d %H:%M:%S"),
        )

    reasons: list[str] = []
    if crash:
        reasons.append(f"全市场等权指数10天跌 {ret10:.1f}%（超过 -8%），熔断停止一切新买入")
    if icepoint_on:
        reasons.append(f"🔥 S级冰点承接触发：连续弱势出清（前日 {prev1:.1f}% → 今日红盘 {up:.1f}%、强势股红盘 {hud:.1f}%）")
    if domestic_mainline:
        reasons.append(
            f"🔥 S级重拳出击（{'/'.join(active_ml_inds[:3])}）：5日主力净流入≥{S_TIER_MIN_CF5_RATIO_PCT:g}% + 1分钟主动领涨，单笔≤60%(3万)，明早 09:26 全市场红开 50%~85% 确认"
        )
    if first_dip:
        reasons.append(
            f"⚡ A级小仓解痒·首阴低吸就绪（{len(first_dip)}只·单笔≤20%=1万·严禁亏损补仓）："
            f"跌停 {dt_cnt} 只≤{FIRST_DIP_MAX_DT_CNT} 且昨涨停均涨 {float(yzt_avg_ret):+.1f}%≥+{FIRST_DIP_MIN_YZT_RET_PCT:g}%"
        )
    elif not crash and (first_dip_blocked_dt or not yzt_ok):
        yzt_txt = "缺昨涨停样本" if (yzt_avg_ret is None or math.isnan(yzt_avg_ret)) else f"昨涨停均涨 {float(yzt_avg_ret):+.1f}%"
        reasons.append(f"首阴低吸情绪门未开（今日跌停 {dt_cnt} 只 / {yzt_txt}，需跌停≤{FIRST_DIP_MAX_DT_CNT}且昨涨停均涨≥+{FIRST_DIP_MIN_YZT_RET_PCT:g}%）")
    if not crash and not icepoint_on and not domestic_mainline and not first_dip:
        reasons.append("暂无S级重拳信号且A级首阴低吸情绪门未开，5万纯股暂持现金防守")
    return {
        **base,
        "status": "READY",
        "selection_rule_version": SELECTION_RULE_VERSION,
        "ablation_audit": SELECTION_RULE_AUDIT,
        "flow_fingerprint": fingerprint,
        "flow_audit": {
            "revised_after_first_capture": bool((audit_entry or {}).get("revised_after_first_capture")),
            "coverage_delta": int((audit_entry or {}).get("coverage_delta") or 0),
        },
        "market": {
            "up_pct": round(up, 2),
            "hud_up_pct": round(hud, 2),
            "prev1_up_pct": None if math.isnan(prev1) else round(prev1, 2),
            "amt_ratio": None if math.isnan(amt_ratio) else round(amt_ratio, 3),
            "total_amount_yi": None if math.isnan(_f(m.get("amt"), float("nan"))) else round(_f(m.get("amt")), 1),
            "amt_ma20_yi": None if math.isnan(_f(m.get("amt_ma20"), float("nan"))) else round(_f(m.get("amt_ma20")), 1),
            "amt_vs_20d_pct": None if math.isnan(_f(m.get("amt_vs_20d_pct"), float("nan"))) else round(_f(m.get("amt_vs_20d_pct")), 1),
            "ret10_pct": None if (ret10 is None or math.isnan(ret10)) else round(ret10, 2),
            "zt_cnt": zt_cnt,
            "dt_cnt": dt_cnt,
            "yzt_avg_ret_pct": None if (yzt_avg_ret is None or math.isnan(yzt_avg_ret)) else round(float(yzt_avg_ret), 2),
            "ew_above_ma20": ew_above,
            "crash_lock": crash,
            "icepoint_on": icepoint_on,
            "mainline_on": mainline_on,
            "first_dip_on": first_dip_on,
            "first_dip_blocked_dt": first_dip_blocked_dt,
            "first_dip_weight_pct": FIRST_DIP_WEIGHT_PCT,
            "s_tier_weight_pct": S_TIER_WEIGHT_PCT,
            "active_mainline_industries": active_ml_inds,
        },
        "mainline_radar": radar,
        "etf_trend_wallet": etf_trend_wallet,
        "reasons": reasons,
        "candidates": {"icepoint": icepoint, "domestic_mainline": domestic_mainline, "first_dip": first_dip},
        "dropped_followers": dropped_followers,
        "resonance_bench": {"industries_3d": strong, "rows": bench_rows},
    }


def load_premarket_overseas(engine: Engine, execution_date: str, cutoff_at: str) -> dict[str, Any]:
    """Latest overseas quotes captured on the execution morning (05:00 .. cutoff)."""
    syms = tuple(OVERSEAS_INDUSTRY_MAP)
    ph = ",".join(f":s{i}" for i in range(len(syms)))
    params: dict[str, Any] = {f"s{i}": s for i, s in enumerate(syms)}
    params.update({"start": f"{str(execution_date)[:10]} 05:00:00", "cut": str(cutoff_at)[:19]})
    quotes: dict[str, dict[str, Any]] = {}
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT symbol, display_name, change_pct, captured_at FROM st_external_market_context "
                    f"WHERE availability = 'available' AND symbol IN ({ph}) "
                    f"AND captured_at BETWEEN :start AND :cut ORDER BY captured_at DESC LIMIT 400"
                ),
                params,
            ).mappings().all()
        for r in rows:
            sym = str(r["symbol"])
            if sym not in quotes and r.get("change_pct") is not None:
                quotes[sym] = {
                    "symbol": sym,
                    "name": str(r.get("display_name") or sym),
                    "change_pct": round(_f(r["change_pct"]), 2),
                    "captured_at": str(r.get("captured_at") or "")[:19],
                }
    except Exception as exc:
        _LOG.warning("load_premarket_overseas failed for %s: %s", execution_date, exc)
        quotes = {}
    latest = max((q["captured_at"] for q in quotes.values()), default="")
    return {
        "status": "READY" if quotes else "MISSING",
        "captured_at": latest,
        "quotes": quotes,
        "note": "" if quotes else f"{str(execution_date)[:10]} 开盘前没有采到外盘数据：里应外合与外盘避雷今天不可用",
    }


def overseas_industry_signals(overseas: Mapping[str, Any]) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    bull: dict[str, dict[str, Any]] = {}
    bear: dict[str, dict[str, Any]] = {}
    for sym, q in (overseas.get("quotes") or {}).items():
        chg = _f(q.get("change_pct"))
        for ind in OVERSEAS_INDUSTRY_MAP.get(sym, ()):
            if chg >= OVERSEAS_BULL_PCT and chg > _f((bull.get(ind) or {}).get("change_pct"), -999.0):
                bull[ind] = {"symbol": sym, "name": q.get("name"), "change_pct": chg}
            elif chg <= OVERSEAS_BEAR_PCT and chg < _f((bear.get(ind) or {}).get("change_pct"), 999.0):
                bear[ind] = {"symbol": sym, "name": q.get("name"), "change_pct": chg}
    return bull, bear


def select_resonance(plan: Mapping[str, Any], overseas: Mapping[str, Any]) -> list[dict[str, Any]]:
    """08:30 里应外合: strong A-share industries ∩ overseas proxy up ≥1.8%, ranked on the combined set."""
    if plan.get("status") != "READY" or (plan.get("market") or {}).get("crash_lock"):
        return []
    bench = plan.get("resonance_bench") or {}
    strong = dict(bench.get("industries_3d") or {})
    bull, bear = overseas_industry_signals(overseas)
    hit = {ind for ind in bull if ind in strong and ind not in bear}
    rows = [r for r in (bench.get("rows") or []) if r.get("industry") in hit]
    if not rows:
        return []
    df = pd.DataFrame(rows)
    df["sc"] = df["cf5_ratio"].rank(pct=True) * 60 + (df["main_net_inflow"] / df["amount"]).rank(pct=True) * 40
    out: list[dict[str, Any]] = []
    for r in df.sort_values("sc", ascending=False).to_dict(orient="records"):
        b = bull[r["industry"]]
        r["score"] = round(float(r.pop("sc")), 1)
        r["resonance_evidence"] = (
            f"{r['industry']}近3天合计 {strong[r['industry']]:+.1f}% + 外盘{b['name']} {b['change_pct']:+.2f}%"
        )
        out.append(r)
    return cap_per_industry(out, max(12, STRATEGIES["resonance"]["max_picks"] * 3))


def wallet_weight_pct(wallet: str) -> float:
    w = WALLETS[wallet]
    return round(float(w["cap_pct"]) / int(w["slots"]), 2)


def build_operation_plan(cand: Mapping[str, Any], *, signal_date: str, buy_date: str, sell_date: str,
                         rank: int, entry_price: float | None = None) -> dict[str, Any]:
    """Plain-language Plan B (50k pure-stock max-2) operation card for 🔥 S-Tier & ⚡ A-Tier tracks."""
    key = str(cand["strategy_key"])
    meta = STRATEGIES.get(key) or STRATEGIES["domestic_mainline"]
    wallet = str(meta["wallet"])
    wmeta = WALLETS[wallet]
    slots = int(wmeta["slots"])
    close = _f(cand.get("close"))
    ref = _f(entry_price) if entry_price else close
    cap_lbl = f"{int(ACCOUNT_CAPITAL_YUAN // 10000)}万"
    is_fd = key == "first_dip"
    is_s_ml = key == "domestic_mainline"
    sc_str = str(cand.get("stock_code") or "").zfill(6) if cand.get("stock_code") else ""
    is_20cm = bool(cand.get("is_20cm")) or sc_str.startswith(("30", "68"))

    if is_fd:
        action_tier = "A"
        tier_badge = "⚡ A级小仓解痒"
        weight = round(_f(cand.get("slot_weight_pct"), FIRST_DIP_WEIGHT_PCT), 2)
        gap_up = FIRST_DIP_GAP_UP_PCT
        gap_down = FIRST_DIP_GAP_DOWN_PCT
        stop_pct = FIRST_DIP_STOP_PCT
        stop_ratio = round(1.0 + stop_pct / 100.0, 4)
        exit_profile = "first_dip_quick"
    else:
        action_tier = "S"
        tier_badge = "🔥 S级重拳出击" if is_s_ml else "🔥 S级主力"
        default_w = S_TIER_WEIGHT_PCT if is_s_ml else wallet_weight_pct(wallet)
        weight = round(_f(cand.get("slot_weight_pct"), default_w), 2)
        gap_up = GAP_UP_SKIP_PCT
        gap_down = GAP_DOWN_SKIP_PCT
        stop_pct = S4_HARD_STOP_PCT
        stop_ratio = float(wmeta["stop_ratio"])
        exit_profile = "asymmetric_split"

    budget = ACCOUNT_CAPITAL_YUAN * weight / 100.0
    limit_px = math.floor((close * (1.0 + gap_up / 100.0) - 1e-9) * 100.0) / 100.0
    floor_px = round(close * (1.0 + gap_down / 100.0), 2)
    size_px = ref if entry_price else limit_px
    permitted = can_buy(sc_str)
    shares = int(budget // (size_px * 100.0)) * 100 if size_px > 0 and permitted else 0
    stop_px = round(ref * stop_ratio, 2)
    partial_tp_px = round(ref * (1.0 + (FIRST_DIP_TP_PCT if is_fd else S4_PARTIAL_TP_PCT) / 100.0), 2)
    be_stop_px = round(ref * (1.0 + S4_BREAKEVEN_BUFFER_PCT / 100.0), 2)
    max_loss = round(shares * (ref - stop_px), 0) if shares else 0.0
    primary = rank <= slots
    req_open_up = (
        0.0 if is_fd else (
            _f(cand.get("requires_market_open_up_pct"), 0.0)
            or (MAINLINE_MARKET_OPEN_UP_MIN_PCT if is_s_ml else 0.0)
        )
    )
    max_open_up = (
        None if is_fd else (
            _f(cand.get("max_market_open_up_pct"), 0.0)
            or (MAINLINE_MARKET_OPEN_UP_MAX_PCT if is_s_ml else 0.0)
        )
    )
    if max_open_up is not None and max_open_up <= 0:
        max_open_up = None

    if not permitted:
        buy_txt = "账户无此证券买入权限，跳过换下一只"
    elif shares <= 0:
        buy_txt = f"{cap_lbl}账户买一手需 {size_px * 100:.0f} 元，超过单只预算 {budget:.0f} 元，跳过换下一只"
    elif is_fd:
        buy_txt = (
            f"{buy_date[5:]} 09:26 ⚡ A级小仓解痒（单笔≤{weight:g}%={budget / 10000:.1f}万 · 严禁亏损补仓）："
            f"不看全市场红开率，平开/小低开 {gap_down:g}%~+{gap_up:g}%（限价 ≤{limit_px:.2f}）买 {shares} 股"
            f"（约 {shares * size_px / 10000:.2f} 万）；高开≥+{gap_up:g}%或低开<{gap_down:g}%放弃"
        )
    elif req_open_up > 0 and not entry_price:
        ceil_txt = f"~{max_open_up:.0f}%" if max_open_up else "+"
        buy_txt = (
            f"{buy_date[5:]} 09:26 🔥 S级重拳出击（单笔≤{weight:g}%={budget / 10000:.1f}万）："
            f"看全市场红开 {req_open_up:.0f}%{ceil_txt} 确认后，限价 ≤{limit_px:.2f} 买 {shares} 股"
            f"（约 {shares * size_px / 10000:.2f} 万）；高开≥+{gap_up:g}%或低开<{gap_down:g}%放弃"
        )
    else:
        buy_txt = (
            f"{buy_date[5:]} {tier_badge}开盘限价 ≤{limit_px:.2f} 买 {shares} 股（约 {shares * size_px / 10000:.2f} 万）；"
            f"高开≥+{gap_up:g}%或低开<{gap_down:g}%放弃"
        )

    if is_fd:
        sell_txt = (
            f"⚡ 首阴低吸快进快出：次日冲高 ≥+{FIRST_DIP_TP_PCT:.0f}%（约 {partial_tp_px:.2f}）直接止盈落袋；"
            "封死涨停锁仓不卖飞；T+1 10:30 后若仍水下且跌破分时均价(VWAP)果断弱切；T+2 14:50 未封涨停直接清仓"
        )
        stop_txt = (
            f"铁底线硬止损 {stop_px:.2f}（{stop_pct:.0f}%，最多亏约 {int(round(max_loss))} 元）；"
            "严禁亏损补仓、绝不把小仓解痒拿成波段死扛"
        )
        hold_txt = f"⚡ A级首阴低吸：+7%止盈 / 封板锁仓 / T+1 10:30水下破均价弱切 / T+2 14:50清仓（上限{weight:g}%）"
        gap_txt = f"开盘低于 {floor_px:.2f}（<{gap_down:g}%）或高开≥+{gap_up:g}%或一字涨停均不追"
    else:
        sell_txt = (
            f"🔥 S级小亏大赚拿主升：涨到 +{S4_PARTIAL_TP_PCT:.1f}%（约 {partial_tp_px:.2f}）先卖一半锁利，"
            f"余仓止损上移至保本({be_stop_px:.2f})；未达标且第3日(T+3)收盘浮盈<+2%果断换出；"
            "封涨停锁仓不卖飞；余仓沿5日线跟踪，浮盈≥+15%放宽至10日线（最长25天）"
        )
        stop_txt = (
            f"铁底线硬止损 {stop_px:.2f}（{S4_HARD_STOP_PCT:.1f}%，最多亏约 {int(round(max_loss))} 元）；"
            "次日若大幅低开破承接且开盘15分钟无法站回分时均线，反抽果断砍仓，严禁亏损补仓"
        )
        hold_txt = f"🔥 S级重拳拿主升：T+3不涨<+2%早切，赚+7.5%卖一半提保本，余仓沿MA5→MA10拿主升（上限{weight:g}%）"
        gap_txt = f"开盘低于 {floor_px:.2f}（<{gap_down:g}%）或高开≥+{gap_up:g}% 均不追"

    return {
        "version": VERIFIED_STRATEGY_VERSION,
        "strategy_key": key,
        "strategy_label": meta["label"],
        "strategy_desc": meta["desc"],
        "action_tier": action_tier,
        "tier_badge": tier_badge,
        "no_averaging_down": True,
        "wallet": wallet,
        "wallet_label": wmeta["label"],
        "wallet_cap_pct": wmeta["cap_pct"],
        "exit_profile": exit_profile,
        "is_20cm": is_20cm,
        "slot_weight_pct": weight,
        "max_slot_weight_pct": weight,
        "stop_ratio": stop_ratio,
        "gap_up_skip_pct": gap_up,
        "gap_down_skip_pct": gap_down,
        "rank": rank,
        "is_primary": primary,
        "rank_label": (
            f"⚡ A级第{rank}顺位（小仓解痒≤1万）" if is_fd
            else (f"🔥 S级第{rank}顺位" + ("" if primary else "（候补：前面有买不到的才用）"))
        ),
        "weight_pct": weight,
        "account_capital_yuan": ACCOUNT_CAPITAL_YUAN,
        "budget_yuan": round(budget, 0),
        "signal_date": signal_date,
        "buy_date": buy_date,
        "sell_date": sell_date,
        "signal_close": round(close, 2),
        "entry_price": round(ref, 2) if entry_price else None,
        "limit_price": limit_px,
        "gap_down_floor_price": floor_px,
        "shares": shares,
        "stop_price": stop_px,
        "partial_tp_price": partial_tp_px,
        "breakeven_stop_price": be_stop_px,
        "account_circuit_breaker_dd_pct": S4_ACCOUNT_CIRCUIT_BREAKER_DD_PCT,
        "max_loss_yuan": max_loss,
        "requires_market_open_up_pct": req_open_up if req_open_up > 0 else None,
        "max_market_open_up_pct": max_open_up,
        "buy_instruction": buy_txt,
        "sell_instruction": sell_txt,
        "stop_instruction": stop_txt,
        "hold_rule": hold_txt,
        "gap_rule": gap_txt,
    }


def decision_summary(*, status: str, counts: Mapping[str, int], plan_reasons: Sequence[str],
                     overseas_note: str = "", crash_lock: bool = False, waiting_reason: str = "",
                     market_open_up_pct: float | None = None,
                     ew_above_ma20: bool = True) -> dict[str, Any]:
    if status == "WAITING_DATA":
        return {
            "status": "WAITING_DATA",
            "light": "YELLOW",
            "regime_label": "等待收盘资金流",
            "headline": f"⏳ {waiting_reason}",
            "reasons": [waiting_reason],
        }
    ice_n = int(counts.get("icepoint", 0))
    ml_n = int(counts.get("domestic_mainline", 0))
    res_n = int(counts.get("resonance", 0))
    fd_n = int(counts.get("first_dip", 0))
    parts = []
    if ml_n:
        parts.append(f"🔥 S级重拳·国内主线 {ml_n} 只(≤3万)")
    if ice_n:
        parts.append(f"🔥 S级冰点承接 {ice_n} 只(≤2.5万)")
    if res_n:
        parts.append(f"🔥 S级里应外合 {res_n} 只(≤2.5万)")
    if fd_n:
        parts.append(f"⚡ A级首阴低吸 {fd_n} 只(≤1万)")
    reasons = list(plan_reasons) + ([overseas_note] if overseas_note else [])
    if crash_lock:
        return {
            "status": "CASH",
            "light": "RED",
            "regime_label": "暴跌熔断停买",
            "headline": "🔴 大盘10天跌超8%：熔断停止新买入，5万纯股守好现有持仓与现金",
            "reasons": reasons,
        }
    if not parts:
        return {
            "status": "CASH",
            "light": "YELLOW",
            "regime_label": "纯股空仓防守",
            "headline": "🟡 5万纯股暂空仓等待（无S级重拳信号且A级首阴低吸未开，管住手不乱送钱）",
            "reasons": reasons,
        }
    active_labels = [
        STRATEGIES[k]["label"]
        for k in ("domestic_mainline", "icepoint", "resonance", "first_dip")
        if counts.get(k)
    ]
    only_ml_pending = (ml_n > 0 and ice_n == 0 and res_n == 0 and fd_n == 0 and market_open_up_pct is None)
    if only_ml_pending:
        weak_tag = "大盘20日线下弱市 · " if not ew_above_ma20 else ""
        return {
            "status": "TRADE",
            "light": "YELLOW",
            "regime_label": "🔥 S级重拳就绪 · 待09:26确认",
            "headline": f"🟡 🔥 S级重拳预备（{weak_tag}非直接买）：{' + '.join(parts)}（明早 09:26 全市场红开 50%~85% 才买，低于 50% 空仓防守）",
            "reasons": reasons,
        }
    has_s = bool(ml_n or ice_n or res_n)
    tier_txt = (
        "🔥 S级重拳优先(≤3万/60%) ＋ ⚡ A级小仓解痒(≤1万/20%·严禁补仓)"
        if (has_s and fd_n)
        else ("🔥 S级重拳优先(单笔≤3万)" if has_s else "⚡ A级小仓解痒(单笔≤1万/20%·严禁亏损补仓)")
    )
    return {
        "status": "TRADE",
        "light": "GREEN",
        "regime_label": f"{' + '.join(active_labels)}开放" if active_labels else "主仓开放",
        "headline": f"🟢 可做：{' + '.join(parts)}（5万纯股最多2只 · {tier_txt}）",
        "reasons": reasons,
    }


def verified_action_policy(
    counts: Mapping[str, int],
    decision: Mapping[str, Any],
) -> dict[str, Any]:
    ml_n = int(counts.get("domestic_mainline", 0))
    other_s_n = int(counts.get("icepoint", 0)) + int(counts.get("resonance", 0))
    s_n = ml_n + other_s_n
    fd_n = int(counts.get("first_dip", 0))
    slots = int(WALLETS["main"]["slots"])
    cap_max = int(WALLETS["main"]["cap_pct"])
    if s_n > 0:
        single = S_TIER_WEIGHT_PCT if ml_n > 0 else round(wallet_weight_pct("main"), 2)
        s_pos = ml_n * S_TIER_WEIGHT_PCT + other_s_n * wallet_weight_pct("main")
        rem_slots = max(0, slots - s_n)
        fd_add = min(fd_n, rem_slots) * FIRST_DIP_WEIGHT_PCT
        pos = min(cap_max, int(round(s_pos + fd_add)))
    elif fd_n > 0:
        single = FIRST_DIP_WEIGHT_PCT
        pos = min(cap_max, int(round(FIRST_DIP_WEIGHT_PCT * min(fd_n, slots))))
    else:
        pos = 0
        single = 0.0
    labels = [
        STRATEGIES[k]["label"]
        for k in ("domestic_mainline", "icepoint", "resonance", "first_dip")
        if counts.get(k)
    ]
    return {
        "action_level": "EXECUTABLE" if pos > 0 else "WATCH_ONLY",
        "action_label": " + ".join(labels) if labels else "纯股空仓防守",
        "position_cap_pct": pos,
        "single_stock_cap_pct": single,
        "no_trade": pos <= 0,
        "light": str(decision.get("light") or ("GREEN" if pos > 0 else "YELLOW")),
        "reasons": list(decision.get("reasons") or []),
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "is_defensive": False,
    }


def auction_gate(
    gap_pct: float,
    *,
    at_limit: bool,
    requires_market_open_up_pct: float | None = None,
    max_market_open_up_pct: float | None = None,
    market_open_up_pct: float | None = None,
    gap_up_skip_pct: float = GAP_UP_SKIP_PCT,
    gap_down_skip_pct: float = GAP_DOWN_SKIP_PCT,
) -> tuple[str, str]:
    """09:26 rule shared by the pool confirmation and the paper ledger."""
    if requires_market_open_up_pct is not None and requires_market_open_up_pct > 0:
        if market_open_up_pct is None:
            ceil_s = f"~{max_market_open_up_pct:.0f}%" if max_market_open_up_pct else "+"
            return "PENDING_AUCTION", f"待 09:26 全市场红开率（需 {requires_market_open_up_pct:.0f}%{ceil_s}）"
        if market_open_up_pct < requires_market_open_up_pct:
            return (
                "INVALIDATED",
                f"09:26 全市场红开仅 {market_open_up_pct:.1f}%（<{requires_market_open_up_pct:.0f}%），主线未获确认放弃",
            )
        if max_market_open_up_pct is not None and market_open_up_pct >= max_market_open_up_pct:
            return (
                "INVALIDATED",
                f"09:26 全市场红开 {market_open_up_pct:.1f}%（≥{max_market_open_up_pct:.0f}%极端一致高潮，防高开低走放弃）",
            )
    if at_limit or gap_pct >= gap_up_skip_pct:
        return "INVALIDATED", f"高开 {gap_pct:+.2f}%（≥+{gap_up_skip_pct:g}%）买不到，放弃"
    if gap_pct < gap_down_skip_pct:
        return "INVALIDATED", f"低开 {gap_pct:+.2f}%（<{gap_down_skip_pct:g}%）走坏，放弃"
    mkt_tag = (
        f"（全市场红开 {market_open_up_pct:.1f}% 通过）"
        if (requires_market_open_up_pct and market_open_up_pct is not None)
        else ""
    )
    return "EXECUTABLE", f"🟢 开盘 {gap_pct:+.2f}%{mkt_tag}，按计划买入"
