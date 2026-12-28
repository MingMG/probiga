# -*- coding: utf-8 -*-
"""Standalone Strategy & Review Engine: 竹筐盲选趋势漏斗 (Zhukuang Blind Trend Funnel).

Strictly independent from the 4-lane strategy engine and general 18:15 review.
Implements the 7-step quantitative pipeline from ``docs/unified_market_truth_design.md`` §5:
  1. Weekly Cold Pool (~800 recognizable, liquid, clean A-shares)
  2. Daily Reset (zero carry-over anchor bias from yesterday's focus/backup)
  3. Reverse-Sort Review (broad rally -> pullback losers; broad selloff -> resilient gainers)
  4. Daily -> Weekly -> Monthly 3-stage quantitative blind filter (-> 10-20 Backup)
  5. Horizontal (sector clustering >=3) + Vertical (5d/10d repeat hits) resonance
  6. 4-Dimension Selection (turnover-cap fit / sector trend / old-actor memory / MA5 -> 3-5 Focus)
  7. Next-day execution rules (buy triggers, unfillable veto, -6%/MA10 hard stop, 45%/20%/0% caps)

All indicators (adjusted prices, float market cap, weekly/monthly bars, rolling highs/lows,
sector momentum, cold pool, and market gate) are strictly causal / point-in-time (zero look-ahead).
Persisted zero-DDL in ``st_strategy_center_config`` under keys:
  - ``_zhukuang_cold_pool``
  - ``_zhukuang_funnel_daily``
  - ``_zhukuang_scorecard``
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
import json
import math
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

import numpy as np
from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.engine.market_truth import _kv_read, _kv_write, classify_sentiment_cycle

SCHEMA = "probiga.zhukuang-funnel.v1"
COLD_POOL_KEY = "_zhukuang_cold_pool"
FUNNEL_DAILY_KEY = "_zhukuang_funnel_daily"
SCORECARD_KEY = "_zhukuang_scorecard"
MAX_DAILY_HISTORY = 90
SHANGHAI = ZoneInfo("Asia/Shanghai")

COLD_POOL_TARGET_SIZE = 800
BACKUP_MAX_SIZE = 20
FOCUS_MAX_SIZE = 5
FOCUS_MIN_SCORE = 55.0

RISK_NOTICE_KEYWORDS: tuple[str, ...] = (
    "立案",
    "调查",
    "违规",
    "处罚",
    "警示函",
    "责令改正",
    "减持",
    "退市",
    "风险警示",
    "冻结",
    "违约",
    "问询函",
)

GENERIC_CONCEPT_EXCLUDES: tuple[str, ...] = (
    "融资融券",
    "转融券",
    "富时罗素",
    "标普",
    "MSCI",
    "证金",
    "汇金",
    "深股通",
    "沪股通",
    "预盈",
    "预增",
    "预亏",
    "增持",
    "回购",
    "股权转让",
    "员工持股",
    "机构重仓",
    "基金重仓",
    "QFII",
    "社保",
    "昨日涨停",
    "昨日连板",
    "昨日触板",
    "昨日打",
    "昨日首",
    "昨日二",
    "昨日三",
    "百元股",
    "高价股",
    "低价股",
    "ST股",
    "次新股",
    "参股",
    "地方国资",
    "央企国资",
    "国企改革",
    "中字头",
    "沪企",
    "深企",
    "京津冀",
    "长三角",
    "粤港澳",
    "西部大开发",
    "一带一路",
    "振兴东北",
    "破净",
    "高股息",
    "举牌",
    "定增",
    "分拆",
    "送转",
    "年报",
    "半年报",
    "季报",
    "业绩",
    "HS300",
    "上证",
    "深证",
    "创业板",
    "科创板",
    "中证",
    "AB股",
    "AH股",
    "B股",
    "壳资源",
    "举牌",
    "股权激励",
    "送转填权",
    "创投",
)


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _is_valid_ashare(code: str) -> bool:
    c = str(code or "").strip().split(".")[0]
    return len(c) == 6 and c.isdigit() and c.startswith(("00", "30", "60", "68"))


def _is_20cm(code: str) -> bool:
    c = str(code or "").strip().split(".")[0]
    return c.startswith(("30", "68"))


def _is_clean_concept(name: str) -> bool:
    s = str(name or "").strip()
    if not s or len(s) < 2:
        return False
    return not any(tok in s for tok in GENERIC_CONCEPT_EXCLUDES)


def _round2(val: float | None) -> float | None:
    if val is None or not math.isfinite(float(val)):
        return None
    return round(float(val), 2)


def _round4(val: float | None) -> float | None:
    if val is None or not math.isfinite(float(val)):
        return None
    return round(float(val), 4)


# ---------------------------------------------------------------------------
# Strictly Causal Market History Panel (Zero Look-Ahead)
# ---------------------------------------------------------------------------

@dataclass
class MarketHistoryPanel:
    """Columnar daily market panel with strictly causal adjusted OHLC and metadata."""

    dates: list[str]
    codes: list[str]
    code_to_idx: dict[str, int]
    is_20cm: np.ndarray  # (N,) bool
    raw_open: np.ndarray  # (T, N) float64
    raw_high: np.ndarray
    raw_low: np.ndarray
    raw_close: np.ndarray
    pre_close: np.ndarray
    change_pct: np.ndarray
    volume: np.ndarray
    amount: np.ndarray
    turnover_pct: np.ndarray  # normalized to percent (e.g. 1.5 means 1.5%)
    adj_open: np.ndarray  # forward-chained causal split/ex-div adjusted prices
    adj_high: np.ndarray
    adj_low: np.ndarray
    adj_close: np.ndarray
    is_st: np.ndarray  # (T, N) bool strictly from daily short_name
    traded: np.ndarray  # (T, N) bool
    float_cap_yi: np.ndarray  # (T, N) float64 point-in-time float cap in 亿元
    flow_net: np.ndarray  # (T, N) float64 main net inflow in 元 (NaN if unavailable)
    names_by_code: dict[str, str]
    daily_names: dict[tuple[int, int], str] = field(default_factory=dict)
    risk_notice_dates: dict[str, list[str]] = field(default_factory=dict)
    stock_sectors: dict[str, list[str]] = field(default_factory=dict)
    stock_industry: dict[str, str] = field(default_factory=dict)
    sector_members: dict[str, list[int]] = field(default_factory=dict)

    # Causal precomputed rolling features (computed on demand or at build time)
    listed_days: np.ndarray | None = None
    is_limit_up: np.ndarray | None = None
    is_limit_down: np.ndarray | None = None
    ma5: np.ndarray | None = None
    ma10: np.ndarray | None = None
    ma20: np.ndarray | None = None
    amt_ma20: np.ndarray | None = None
    vol_ratio_5d: np.ndarray | None = None
    atr20_pct: np.ndarray | None = None
    ret_3d: np.ndarray | None = None
    ret_5d: np.ndarray | None = None
    ret_20d: np.ndarray | None = None
    # Causal weekly/monthly indicators per (T, N)
    wma10: np.ndarray | None = None
    wma10_prev: np.ndarray | None = None
    wma20: np.ndarray | None = None
    wma60: np.ndarray | None = None
    week_count: np.ndarray | None = None
    month_pos_3y: np.ndarray | None = None
    ret_3m: np.ndarray | None = None
    # Daily market totals & causal equal-weight market NAV / MA20
    market_turnover_wan_yi: np.ndarray | None = None
    market_ew_nav: np.ndarray | None = None
    market_ew_ma20: np.ndarray | None = None

    def get_name(self, t_idx: int, s_idx: int) -> str:
        return self.daily_names.get((t_idx, s_idx)) or self.names_by_code.get(self.codes[s_idx], self.codes[s_idx])

    def has_recent_risk_notice(self, code: str, as_of_date: str, lookback_days: int = 30) -> bool:
        dates = self.risk_notice_dates.get(code)
        if not dates:
            return False
        d_obj = date.fromisoformat(as_of_date)
        start_s = (d_obj - timedelta(days=lookback_days)).isoformat()
        lo = bisect_left(dates, start_s)
        hi = bisect_right(dates, as_of_date)
        return hi > lo


def _normalize_turnover_matrix(turnover_raw: np.ndarray, traded: np.ndarray) -> np.ndarray:
    """Normalize turnover_ratio per day to percentage units (strictly causal per day).

    Historical 2022-2025 rows store turnover as fraction (e.g. 0.015 = 1.5%), whereas
    2026 rows store percentage (e.g. 1.50 = 1.5%). Checking each day's cross-sectional
    median (>0) cleanly distinguishes the two conventions with zero look-ahead.
    """
    out = turnover_raw.copy()
    t_len = out.shape[0]
    for t in range(t_len):
        row = out[t]
        valid = traded[t] & np.isfinite(row) & (row > 0)
        if not np.any(valid):
            continue
        med = float(np.median(row[valid]))
        if med < 0.15:
            out[t, valid] = row[valid] * 100.0
    return out


def _compute_causal_adjusted_prices(
    raw_open: np.ndarray,
    raw_high: np.ndarray,
    raw_low: np.ndarray,
    raw_close: np.ndarray,
    pre_close: np.ndarray,
    traded: np.ndarray,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Forward-chain cumulative adjustment factor strictly from past bars.

    Whenever a stock trades on day t with ``pre_close[t] != last_raw_close``, an
    ex-dividend or split occurred between the prior close and today's open. Multiplying
    the cumulative factor by ``last_raw_close / pre_close[t]`` preserves continuous
    price ratios (MA, weekly/monthly range, multi-day returns) with ZERO future data.
    """
    t_len, n_len = raw_close.shape
    adj_o = np.full((t_len, n_len), np.nan, dtype=np.float64)
    adj_h = np.full((t_len, n_len), np.nan, dtype=np.float64)
    adj_l = np.full((t_len, n_len), np.nan, dtype=np.float64)
    adj_c = np.full((t_len, n_len), np.nan, dtype=np.float64)

    factor = np.ones(n_len, dtype=np.float64)
    last_raw_c = np.full(n_len, np.nan, dtype=np.float64)

    for t in range(t_len):
        tr = traded[t]
        if not np.any(tr):
            continue
        pc = pre_close[t]
        has_prev = tr & np.isfinite(last_raw_c) & (last_raw_c > 0) & np.isfinite(pc) & (pc > 0)
        if np.any(has_prev):
            ratio = np.ones(n_len, dtype=np.float64)
            diff_rel = np.abs(pc[has_prev] - last_raw_c[has_prev]) / last_raw_c[has_prev]
            changed = diff_rel > 1e-4
            if np.any(changed):
                idx_prev = np.flatnonzero(has_prev)[changed]
                r = last_raw_c[idx_prev] / pc[idx_prev]
                # Guard against corrupt extreme single-day ratio
                valid_r = (r > 0.1) & (r < 10.0)
                idx_ok = idx_prev[valid_r]
                factor[idx_ok] *= r[valid_r]

        adj_o[t, tr] = raw_open[t, tr] * factor[tr]
        adj_h[t, tr] = raw_high[t, tr] * factor[tr]
        adj_l[t, tr] = raw_low[t, tr] * factor[tr]
        adj_c[t, tr] = raw_close[t, tr] * factor[tr]
        last_raw_c[tr] = raw_close[t, tr]

    return adj_o, adj_h, adj_l, adj_c


def compute_causal_indicators(panel: MarketHistoryPanel) -> MarketHistoryPanel:
    """Populate all strictly causal daily, weekly, and monthly indicators in-place."""
    t_len, n_len = panel.raw_close.shape
    tr = panel.traded

    # 1. Listed trading days & limit-up / limit-down flags
    panel.listed_days = np.cumsum(tr.astype(np.int32), axis=0)
    limit_thresh = np.where(panel.is_20cm, 19.5, 9.5)[None, :]
    panel.is_limit_up = tr & np.isfinite(panel.change_pct) & (panel.change_pct >= limit_thresh)
    panel.is_limit_down = tr & np.isfinite(panel.change_pct) & (panel.change_pct <= -limit_thresh)

    # Daily market turnover (in 万亿) & strictly causal equal-weight A-share NAV / MA20
    amt_clean = np.where(tr & np.isfinite(panel.amount) & (panel.amount > 0), panel.amount, 0.0)
    panel.market_turnover_wan_yi = np.sum(amt_clean, axis=1) / 1e12

    ew_nav = np.ones(t_len, dtype=np.float64)
    for t in range(1, t_len):
        ok_m = tr[t] & (~panel.is_st[t]) & np.isfinite(panel.change_pct[t])
        if np.any(ok_m):
            r_day = float(np.mean(np.clip(panel.change_pct[t, ok_m], -22.0, 22.0))) / 100.0
            ew_nav[t] = ew_nav[t - 1] * (1.0 + r_day)
        else:
            ew_nav[t] = ew_nav[t - 1]
    ew_ma20 = np.full(t_len, np.nan, dtype=np.float64)
    if t_len >= 20:
        cs_ew = np.concatenate(([0.0], np.cumsum(ew_nav)))
        ew_ma20[19:] = (cs_ew[20:] - cs_ew[:-20]) / 20.0
    panel.market_ew_nav = ew_nav
    panel.market_ew_ma20 = ew_ma20

    # 2. Strictly-traded-bar rolling daily indicators (skipping suspended days per stock)
    ma5 = np.full((t_len, n_len), np.nan, dtype=np.float64)
    ma10 = np.full((t_len, n_len), np.nan, dtype=np.float64)
    ma20 = np.full((t_len, n_len), np.nan, dtype=np.float64)
    amt_ma20 = np.full((t_len, n_len), np.nan, dtype=np.float64)
    vol_ratio_5d = np.full((t_len, n_len), np.nan, dtype=np.float64)
    atr20_pct = np.full((t_len, n_len), np.nan, dtype=np.float64)
    ret_3d = np.full((t_len, n_len), np.nan, dtype=np.float64)
    ret_5d = np.full((t_len, n_len), np.nan, dtype=np.float64)
    ret_20d = np.full((t_len, n_len), np.nan, dtype=np.float64)

    wma10 = np.full((t_len, n_len), np.nan, dtype=np.float64)
    wma10_prev = np.full((t_len, n_len), np.nan, dtype=np.float64)
    wma20 = np.full((t_len, n_len), np.nan, dtype=np.float64)
    wma60 = np.full((t_len, n_len), np.nan, dtype=np.float64)
    week_count = np.zeros((t_len, n_len), dtype=np.int16)
    month_pos_3y = np.full((t_len, n_len), np.nan, dtype=np.float64)
    ret_3m = np.full((t_len, n_len), np.nan, dtype=np.float64)

    # Pre-parse ISO week and YYYY-MM keys for each date
    iso_weeks = []
    ym_keys = []
    for ds in panel.dates:
        d = date.fromisoformat(ds)
        iso = d.isocalendar()
        iso_weeks.append(iso.year * 100 + iso.week)
        ym_keys.append(d.year * 100 + d.month)
    iso_weeks_arr = np.asarray(iso_weeks, dtype=np.int32)
    ym_keys_arr = np.asarray(ym_keys, dtype=np.int32)

    for s in range(n_len):
        idx = np.flatnonzero(tr[:, s])
        m = len(idx)
        if m == 0:
            continue
        c = panel.adj_close[idx, s]
        h = panel.adj_high[idx, s]
        l = panel.adj_low[idx, s]
        v = panel.volume[idx, s]
        a = panel.amount[idx, s]

        # Cumulative sums for O(m) moving averages over active trading bars
        cs_c = np.concatenate(([0.0], np.cumsum(c)))
        if m >= 5:
            ma5[idx[4:], s] = (cs_c[5:] - cs_c[:-5]) / 5.0
        if m >= 10:
            ma10[idx[9:], s] = (cs_c[10:] - cs_c[:-10]) / 10.0
        if m >= 20:
            ma20[idx[19:], s] = (cs_c[20:] - cs_c[:-20]) / 20.0
            cs_a = np.concatenate(([0.0], np.cumsum(np.where(np.isfinite(a), a, 0.0))))
            amt_ma20[idx[19:], s] = (cs_a[20:] - cs_a[:-20]) / 20.0

        # Volume ratio: today's volume / mean of PRIOR 5 traded bars (strictly excludes today)
        if m >= 6:
            cs_v = np.concatenate(([0.0], np.cumsum(np.where(np.isfinite(v), v, 0.0))))
            prev5_v = (cs_v[5:-1] - cs_v[:-6]) / 5.0
            valid_v = prev5_v > 0
            vr = np.full(m - 5, np.nan, dtype=np.float64)
            vr[valid_v] = v[5:][valid_v] / prev5_v[valid_v]
            vol_ratio_5d[idx[5:], s] = vr

        # True range % -> ATR20 %
        prev_c = np.empty_like(c)
        prev_c[0] = c[0]
        prev_c[1:] = c[:-1]
        tr_abs = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
        tr_pct = np.where(prev_c > 0, tr_abs / prev_c, np.nan)
        if m >= 20:
            tr_clean = np.where(np.isfinite(tr_pct), tr_pct, 0.0)
            cs_tr = np.concatenate(([0.0], np.cumsum(tr_clean)))
            atr20_pct[idx[19:], s] = (cs_tr[20:] - cs_tr[:-20]) / 20.0

        # 3d / 5d / 20d cumulative returns (split-adjusted)
        if m >= 4:
            ret_3d[idx[3:], s] = (c[3:] / c[:-3] - 1.0) * 100.0
        if m >= 6:
            ret_5d[idx[5:], s] = (c[5:] / c[:-5] - 1.0) * 100.0
        if m >= 21:
            ret_20d[idx[20:], s] = (c[20:] / c[:-20] - 1.0) * 100.0

        # Strictly causal weekly & monthly state machine (one forward pass over m bars)
        w_closes: deque[float] = deque(maxlen=60)
        cur_w = -1
        cur_w_close = np.nan

        m_bars: deque[tuple[float, float, float]] = deque(maxlen=36)  # (high, low, close)
        cur_m = -1
        cur_m_h = -np.inf
        cur_m_l = np.inf
        cur_m_c = np.nan

        for k in range(m):
            t_i = int(idx[k])
            wk = int(iso_weeks_arr[t_i])
            mk = int(ym_keys_arr[t_i])
            ck = float(c[k])
            hk = float(h[k]) if math.isfinite(float(h[k])) else ck
            lk = float(l[k]) if math.isfinite(float(l[k])) else ck

            # Weekly update
            if wk != cur_w:
                if cur_w != -1 and math.isfinite(cur_w_close):
                    w_closes.append(cur_w_close)
                cur_w = wk
            cur_w_close = ck

            nw_done = len(w_closes)
            nw_tot = nw_done + 1
            week_count[t_i, s] = nw_tot
            if nw_tot >= 10:
                # Last 9 completed + current partial week
                w_list = list(w_closes)
                wma10[t_i, s] = (sum(w_list[-9:]) + ck) / 10.0
                if nw_done >= 10:
                    wma10_prev[t_i, s] = sum(w_list[-10:]) / 10.0
                if nw_tot >= 20:
                    wma20[t_i, s] = (sum(w_list[-19:]) + ck) / 20.0
                if nw_tot >= 60:
                    wma60[t_i, s] = (sum(w_list[-59:]) + ck) / 60.0

            # Monthly update (recent 36 months)
            if mk != cur_m:
                if cur_m != -1 and math.isfinite(cur_m_c):
                    m_bars.append((cur_m_h, cur_m_l, cur_m_c))
                cur_m = mk
                cur_m_h = hk
                cur_m_l = lk
                cur_m_c = ck
            else:
                if hk > cur_m_h:
                    cur_m_h = hk
                if lk < cur_m_l:
                    cur_m_l = lk
                cur_m_c = ck

            # 3-year monthly range position (completed up to 35 prior months + current partial month)
            hi_3y = cur_m_h
            lo_3y = cur_m_l
            for mh, ml, _mc in list(m_bars)[-35:]:
                if mh > hi_3y:
                    hi_3y = mh
                if ml < lo_3y:
                    lo_3y = ml
            span = hi_3y - lo_3y
            if span > 1e-9:
                month_pos_3y[t_i, s] = (ck - lo_3y) / span
            else:
                month_pos_3y[t_i, s] = 0.5

            if len(m_bars) >= 3:
                base_3m = m_bars[-3][2]
                if base_3m > 0:
                    ret_3m[t_i, s] = (ck / base_3m - 1.0) * 100.0

    panel.ma5 = ma5
    panel.ma10 = ma10
    panel.ma20 = ma20
    panel.amt_ma20 = amt_ma20
    panel.vol_ratio_5d = vol_ratio_5d
    panel.atr20_pct = atr20_pct
    panel.ret_3d = ret_3d
    panel.ret_5d = ret_5d
    panel.ret_20d = ret_20d
    panel.wma10 = wma10
    panel.wma10_prev = wma10_prev
    panel.wma20 = wma20
    panel.wma60 = wma60
    panel.week_count = week_count
    panel.month_pos_3y = month_pos_3y
    panel.ret_3m = ret_3m
    return panel


# ---------------------------------------------------------------------------
# Causal Sector Tracker (Sector Daily/Weekly MA20, 5d Return & 120d "老演员" Memory)
# ---------------------------------------------------------------------------

class SectorCausalTracker:
    """Computes equal-weight sector indices strictly up to day t (zero look-ahead)."""

    def __init__(self, panel: MarketHistoryPanel) -> None:
        self.panel = panel
        self.sectors: list[str] = sorted(panel.sector_members.keys())
        self.sec_to_idx: dict[str, int] = {name: i for i, name in enumerate(self.sectors)}
        t_len = len(panel.dates)
        k_len = len(self.sectors)

        # Build causal equal-weight sector daily return, index level, MA20, 5d return,
        # and 120d Top-15% "老演员" active frequency.
        sec_ret = np.zeros((t_len, k_len), dtype=np.float64)
        sec_amt = np.zeros((t_len, k_len), dtype=np.float64)
        sec_flow = np.full((t_len, k_len), np.nan, dtype=np.float64)
        sec_valid = np.zeros((t_len, k_len), dtype=bool)

        pct_clean = np.where(panel.traded & np.isfinite(panel.change_pct), panel.change_pct, np.nan)
        amt_clean = np.where(panel.traded & np.isfinite(panel.amount), panel.amount, 0.0)

        for j, name in enumerate(self.sectors):
            members = panel.sector_members[name]
            if not members:
                continue
            m_arr = np.asarray(members, dtype=np.int32)
            sub_pct = pct_clean[:, m_arr]
            cnt = np.sum(np.isfinite(sub_pct), axis=1)
            ok = cnt >= 3
            sec_valid[:, j] = ok
            if np.any(ok):
                sec_ret[ok, j] = np.nanmean(sub_pct[ok], axis=1)
                sec_amt[ok, j] = np.sum(amt_clean[ok][:, m_arr], axis=1)
                sub_flow = panel.flow_net[ok][:, m_arr]
                f_cnt = np.sum(np.isfinite(sub_flow), axis=1)
                has_f = f_cnt >= 3
                if np.any(has_f):
                    ok_idx = np.flatnonzero(ok)[has_f]
                    sec_flow[ok_idx, j] = np.nansum(sub_flow[has_f], axis=1)

        # Cumulative index level per sector (starts at 100.0)
        sec_nav = np.ones((t_len, k_len), dtype=np.float64) * 100.0
        for t in range(1, t_len):
            sec_nav[t] = sec_nav[t - 1] * (1.0 + np.clip(sec_ret[t], -12.0, 12.0) / 100.0)

        # Sector MA20, 3d/5d return
        cs_nav = np.vstack([np.zeros((1, k_len)), np.cumsum(sec_nav, axis=0)])
        sec_ma20 = np.full((t_len, k_len), np.nan, dtype=np.float64)
        if t_len >= 20:
            sec_ma20[19:] = (cs_nav[20:] - cs_nav[:-20]) / 20.0
        sec_ret_3d = np.full((t_len, k_len), np.nan, dtype=np.float64)
        sec_ret_5d = np.full((t_len, k_len), np.nan, dtype=np.float64)
        if t_len >= 4:
            sec_ret_3d[3:] = (sec_nav[3:] / sec_nav[:-3] - 1.0) * 100.0
        if t_len >= 6:
            sec_ret_5d[5:] = (sec_nav[5:] / sec_nav[:-5] - 1.0) * 100.0

        # Daily Top-15% active/gaining hit matrix -> rolling 120d "老演员" memory count
        top15_hit = np.zeros((t_len, k_len), dtype=np.int16)
        for t in range(t_len):
            valid_idx = np.flatnonzero(sec_valid[t])
            if len(valid_idx) < 5:
                continue
            cut = max(5, int(len(valid_idx) * 0.15))
            ranked = valid_idx[np.argsort(sec_ret[t, valid_idx])[::-1]]
            top_winners = ranked[:cut]
            # Must also be positive day (> 0.5%) to count as active leadership
            active = top_winners[sec_ret[t, top_winners] > 0.5]
            top15_hit[t, active] = 1

        cs_hit = np.vstack([np.zeros((1, k_len), dtype=np.int32), np.cumsum(top15_hit, axis=0, dtype=np.int32)])
        old_actor_120d = np.zeros((t_len, k_len), dtype=np.int16)
        for t in range(t_len):
            lo = max(0, t - 119)
            old_actor_120d[t] = (cs_hit[t + 1] - cs_hit[lo]).astype(np.int16)

        self.sec_ret = sec_ret
        self.sec_amt = sec_amt
        self.sec_flow = sec_flow
        self.sec_valid = sec_valid
        self.sec_nav = sec_nav
        self.sec_ma20 = sec_ma20
        self.sec_ret_3d = sec_ret_3d
        self.sec_ret_5d = sec_ret_5d
        self.old_actor_120d = old_actor_120d

    def get_sector_snapshot(self, t_idx: int, sector_name: str) -> dict[str, Any]:
        j = self.sec_to_idx.get(sector_name)
        if j is None or not self.sec_valid[t_idx, j]:
            return {
                "sector": sector_name,
                "above_ma20": False,
                "ma20_rising": False,
                "change_pct": 0.0,
                "ret_3d": 0.0,
                "ret_5d": 0.0,
                "flow_3d_yi": None,
                "old_actor_120d": 0,
            }
        nav = float(self.sec_nav[t_idx, j])
        m20 = float(self.sec_ma20[t_idx, j]) if math.isfinite(float(self.sec_ma20[t_idx, j])) else nav
        m20_prev = float(self.sec_ma20[t_idx - 5, j]) if t_idx >= 5 and math.isfinite(float(self.sec_ma20[t_idx - 5, j])) else m20
        r3 = float(self.sec_ret_3d[t_idx, j]) if math.isfinite(float(self.sec_ret_3d[t_idx, j])) else 0.0
        r5 = float(self.sec_ret_5d[t_idx, j]) if math.isfinite(float(self.sec_ret_5d[t_idx, j])) else 0.0

        # 3-day flow sum if available
        f_slice = self.sec_flow[max(0, t_idx - 2) : t_idx + 1, j]
        f_valid = f_slice[np.isfinite(f_slice)]
        flow_3d_yi = round(float(np.sum(f_valid)) / 1e8, 2) if len(f_valid) > 0 else None

        return {
            "sector": sector_name,
            "above_ma20": bool(nav > m20),
            "ma20_rising": bool(m20 > m20_prev),
            "change_pct": round(float(self.sec_ret[t_idx, j]), 2),
            "ret_3d": round(r3, 2),
            "ret_5d": round(r5, 2),
            "flow_3d_yi": flow_3d_yi,
            "old_actor_120d": int(self.old_actor_120d[t_idx, j]),
        }


# ---------------------------------------------------------------------------
# Step 1: Cold Pool Construction (~800 stocks, Weekly Refresh)
# ---------------------------------------------------------------------------

def build_cold_pool(
    panel: MarketHistoryPanel,
    t_idx: int,
    *,
    target_size: int = COLD_POOL_TARGET_SIZE,
) -> dict[str, Any]:
    """Build the weekly ~800-stock Clean Trend Cold Pool strictly using data <= t_idx.

    Excludes ST, recent 30d risk notices, IPO < 60d, low liquidity (< 8000万),
    hyper-volatile junk (ATR20 > 6.5%), and speculative multi-ZT rockets (>3 limit-ups in 120d).
    Keeps recognizable institutional-trend stocks with clean capital memory.
    """
    as_of = panel.dates[t_idx]
    n_len = len(panel.codes)

    tr = panel.traded[t_idx]
    not_st = ~panel.is_st[t_idx]
    listed_ok = panel.listed_days[t_idx] >= 60
    amt20 = panel.amt_ma20[t_idx]
    atr = panel.atr20_pct[t_idx]
    liq_ok = np.isfinite(amt20) & (amt20 >= 8e7)  # >= 8,000万 20日均成交额
    vol_ok = np.isfinite(atr) & (atr <= 0.065)    # 剔除高波动妖股杂毛

    base_mask = tr & not_st & listed_ok & liq_ok & vol_ok
    cand_indices = np.flatnonzero(base_mask)

    # 120 trading-day window [lo_120, t_idx]
    lo_120 = max(0, t_idx - 119)
    lu_120 = np.sum(panel.is_limit_up[lo_120 : t_idx + 1, :], axis=0)

    # Max 20d return over recent 120d (avoid All-NaN slice warning on unlisted columns)
    r20_win = panel.ret_20d[lo_120 : t_idx + 1, :]
    has_r20 = np.any(np.isfinite(r20_win), axis=0)
    max_r20 = np.full(n_len, np.nan, dtype=np.float64)
    if np.any(has_r20):
        max_r20[has_r20] = np.nanmax(r20_win[:, has_r20], axis=0)

    scored: list[tuple[float, int, int, float, float]] = []
    excluded_notice = 0
    for s_idx in cand_indices:
        code = panel.codes[int(s_idx)]
        if panel.has_recent_risk_notice(code, as_of, lookback_days=30):
            excluded_notice += 1
            continue
        lu_cnt = int(lu_120[s_idx])
        if lu_cnt > 3:
            continue
        mr20 = float(max_r20[s_idx]) if math.isfinite(float(max_r20[s_idx])) else 0.0
        avg_amt_yi = float(amt20[s_idx]) / 1e8
        atr_v = float(atr[s_idx])

        # Clean capital-memory admission: 1-3 limit-ups OR >=18% 20d swing
        admitted = (lu_cnt >= 1) or (mr20 >= 18.0)
        if not admitted:
            continue

        # Institutional trend quality score: moderate activity + liquidity + smooth volatility
        score = (
            (18.0 if 1 <= lu_cnt <= 2 else (12.0 if lu_cnt == 3 else 8.0))
            + min(max(mr20, 0.0), 50.0) * 0.35
            + min(math.log1p(max(avg_amt_yi, 0.0)) * 8.0, 24.0)
            + max(0.0, (0.06 - atr_v) * 400.0)
        )
        scored.append((round(score, 3), int(s_idx), lu_cnt, round(mr20, 2), round(avg_amt_yi, 2)))

    scored.sort(key=lambda x: (-x[0], x[1]))
    selected = scored[:target_size]
    return {
        "refreshed_date": as_of,
        "universe_after_base_filter": int(len(cand_indices)),
        "excluded_risk_notice": excluded_notice,
        "admitted_before_cap": len(scored),
        "size": len(selected),
        "indices": [x[1] for x in selected],
        "codes": [panel.codes[x[1]] for x in selected],
        "meta": {
            panel.codes[x[1]]: {
                "score": x[0],
                "limit_up_120d": x[2],
                "max_ret_20d": x[3],
                "avg_amt_20d_yi": x[4],
            }
            for x in selected
        },
    }


# ---------------------------------------------------------------------------
# Step 3: Reverse-Sort Review Module (反向排序视角)
# ---------------------------------------------------------------------------

def compute_reverse_sort_review(
    panel: MarketHistoryPanel,
    t_idx: int,
    cold_pool_indices: Sequence[int],
    *,
    top_n: int = 15,
) -> dict[str, Any]:
    """Compute the daily Reverse-Sort Review strictly using data on t_idx."""
    tr = panel.traded[t_idx]
    pct_all = panel.change_pct[t_idx, tr]
    pct_all = pct_all[np.isfinite(pct_all)]
    total_traded = int(len(pct_all))
    up_count = int(np.sum(pct_all > 0))
    down_count = int(np.sum(pct_all < 0))
    up_pct = round(up_count / total_traded * 100.0, 2) if total_traded > 0 else 50.0

    if up_count >= 4000 or up_pct >= 80.0:
        mode = "BROAD_RALLY"
        mode_label = "普涨日·反向看跌幅榜缩量回踩"
    elif up_pct <= 30.0:
        mode = "BROAD_SELLOFF"
        mode_label = "普跌日·反向看涨幅榜抗跌有还手"
    else:
        mode = "NORMAL_DIVERGENCE"
        mode_label = "常态分化日·双视角对照（回踩 + 抗跌）"

    pullback_candidates: list[dict[str, Any]] = []
    resilient_candidates: list[dict[str, Any]] = []

    for s in cold_pool_indices:
        if not panel.traded[t_idx, s] or panel.is_st[t_idx, s]:
            continue
        c = float(panel.adj_close[t_idx, s])
        o = float(panel.adj_open[t_idx, s])
        l = float(panel.adj_low[t_idx, s])
        pct = float(panel.change_pct[t_idx, s])
        m10 = float(panel.ma10[t_idx, s])
        m20 = float(panel.ma20[t_idx, s])
        vr = float(panel.vol_ratio_5d[t_idx, s])
        if not (math.isfinite(c) and math.isfinite(pct) and math.isfinite(m20) and math.isfinite(vr)):
            continue
        code = panel.codes[s]
        name = panel.get_name(t_idx, s)
        flow_raw = float(panel.flow_net[t_idx, s])
        flow_yi = round(flow_raw / 1e8, 2) if math.isfinite(flow_raw) else None

        # Pullback candidate: previously strong (> MA20), gentle dip -5%~-0.5%, shrink vol <= 0.85, held MA10
        if (
            c > m20
            and math.isfinite(m10)
            and c >= m10 * 0.99
            and -5.0 <= pct <= -0.5
            and vr <= 0.85
        ):
            pullback_candidates.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "close": _round2(float(panel.raw_close[t_idx, s])),
                    "change_pct": round(pct, 2),
                    "vol_ratio_5d": round(vr, 2),
                    "above_ma20_pct": round((c / m20 - 1.0) * 100.0, 2),
                    "main_net_inflow_yi": flow_yi,
                    "sectors": panel.stock_sectors.get(code, [])[:3],
                }
            )

        # Resilient candidate: red >= +0.5% OR long lower shadow >= 2.5% with pct >= -1.5%, vol >= 0.9
        lower_shadow = (min(o, c) - l) / c if c > 0 else 0.0
        inflow_ok = (flow_yi is None) or (flow_yi > 0)
        if (pct >= 0.5 or (lower_shadow >= 0.025 and pct >= -1.5)) and vr >= 0.9 and inflow_ok:
            resilient_candidates.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "close": _round2(float(panel.raw_close[t_idx, s])),
                    "change_pct": round(pct, 2),
                    "vol_ratio_5d": round(vr, 2),
                    "lower_shadow_pct": round(lower_shadow * 100.0, 2),
                    "main_net_inflow_yi": flow_yi,
                    "sectors": panel.stock_sectors.get(code, [])[:3],
                }
            )

    # Reverse sorting as prescribed
    pullback_candidates.sort(key=lambda x: (x["change_pct"], x["vol_ratio_5d"]))
    resilient_candidates.sort(key=lambda x: (-x["change_pct"], -x["vol_ratio_5d"]))

    return {
        "mode": mode,
        "mode_label": mode_label,
        "up_count": up_count,
        "down_count": down_count,
        "total_traded": total_traded,
        "up_pct": up_pct,
        "pullback_top": pullback_candidates[:top_n] if mode in {"BROAD_RALLY", "NORMAL_DIVERGENCE"} else [],
        "resilient_top": resilient_candidates[:top_n] if mode in {"BROAD_SELLOFF", "NORMAL_DIVERGENCE"} else [],
    }


# ---------------------------------------------------------------------------
# Step 2 + Step 4: Daily Reset & 3-Stage Quantitative Blind Filter (-> 10-20 Backup)
# ---------------------------------------------------------------------------

def run_blind_funnel(
    panel: MarketHistoryPanel,
    t_idx: int,
    cold_pool_indices: Sequence[int],
    *,
    max_backup: int = BACKUP_MAX_SIZE,
) -> dict[str, Any]:
    """Step 2 (daily reset) + Step 4 (Daily -> Weekly -> Monthly blind filter).

    Notice this function intentionally takes NO prior selection history as an argument,
    guaranteeing structurally that yesterday's picks cannot anchor today's blind screen.
    """
    as_of = panel.dates[t_idx]
    pass_daily = 0
    pass_weekly = 0
    pass_monthly = 0
    candidates: list[dict[str, Any]] = []

    for s in cold_pool_indices:
        if not panel.traded[t_idx, s] or panel.is_st[t_idx, s]:
            continue
        code = panel.codes[s]
        if panel.has_recent_risk_notice(code, as_of, lookback_days=30):
            continue

        c = float(panel.adj_close[t_idx, s])
        o = float(panel.adj_open[t_idx, s])
        h = float(panel.adj_high[t_idx, s])
        l = float(panel.adj_low[t_idx, s])
        m5 = float(panel.ma5[t_idx, s])
        m10 = float(panel.ma10[t_idx, s])
        m20 = float(panel.ma20[t_idx, s])
        m20_prev5 = float(panel.ma20[t_idx - 5, s]) if t_idx >= 5 else np.nan
        m20_prev10 = float(panel.ma20[t_idx - 10, s]) if t_idx >= 10 else np.nan
        vr = float(panel.vol_ratio_5d[t_idx, s])
        chg = float(panel.change_pct[t_idx, s])
        r3 = float(panel.ret_3d[t_idx, s])
        r5 = float(panel.ret_5d[t_idx, s])

        if not all(
            math.isfinite(x)
            for x in (c, o, h, l, m5, m10, m20, m20_prev5, m20_prev10, vr, chg, r3, r5)
        ):
            continue
        if m20 <= 0:
            continue

        # --- Stage 1: Daily (Rising MA20 lifeline + Shrink-vol Pullback Squat, zero chase) ---
        bias_20 = (c / m20 - 1.0) * 100.0
        if not (m20 > m20_prev5 and m20 > m20_prev10):
            continue
        if not (-2.0 <= bias_20 <= 6.0):
            continue
        if not (-5.5 <= chg <= 1.5):
            continue
        if not (-10.0 <= r3 <= -1.0 and vr <= 0.85):
            continue
        upper_shadow = (h - max(o, c)) / c if c > 0 else 0.0
        if upper_shadow > 0.03:
            continue
        # Anti-vertical multi-limit-up blow-off check (last 5 trading days limit-up count < 2)
        lu_recent5 = int(np.sum(panel.is_limit_up[max(0, t_idx - 4) : t_idx + 1, s]))
        if lu_recent5 >= 2:
            continue
        pass_daily += 1

        # --- Stage 2: Weekly (trend intact above WMA20, no heavy WMA60 ceiling) ---
        wk_cnt = int(panel.week_count[t_idx, s])
        w10 = float(panel.wma10[t_idx, s])
        w20 = float(panel.wma20[t_idx, s])
        w60 = float(panel.wma60[t_idx, s])
        if wk_cnt < 20 or not math.isfinite(w20):
            continue
        if not (c > w20):
            continue
        above_w60 = False
        if math.isfinite(w60) and w60 > 0:
            if c >= w60:
                above_w60 = True
            else:
                headroom_w60 = (w60 - c) / c
                if headroom_w60 < 0.10:
                    continue
        pass_weekly += 1

        # --- Stage 3: Monthly (mid/low 3-year historical position, exclude multi-year tops) ---
        mpos = float(panel.month_pos_3y[t_idx, s])
        r3m = float(panel.ret_3m[t_idx, s])
        if not math.isfinite(mpos) or mpos > 0.65:
            continue
        if math.isfinite(r3m) and r3m >= 60.0:
            continue
        pass_monthly += 1

        # Pure shrink-volume squat health score (strictly no yesterday anchor)
        low_shadow = (min(o, c) - l) / c if c > 0 else 0.0
        vol_score = 30.0 if vr <= 0.68 else (24.0 if vr <= 0.78 else 16.0)
        ma_score = 25.0 if -0.5 <= bias_20 <= 3.0 else 16.0
        pos_score = 25.0 if mpos <= 0.45 else (18.0 if mpos <= 0.55 else 12.0)
        stab_score = 20.0 if (low_shadow >= 0.015 or (0.0 <= chg <= 1.5)) else (12.0 if chg >= -2.5 else 6.0)
        health_score = round(vol_score + ma_score + pos_score + stab_score, 2)

        fcap = float(panel.float_cap_yi[t_idx, s])
        atr_pct = float(panel.atr20_pct[t_idx, s])
        candidates.append(
            {
                "stock_idx": int(s),
                "stock_code": code,
                "stock_name": panel.get_name(t_idx, s),
                "close": _round2(float(panel.raw_close[t_idx, s])),
                "change_pct": _round2(float(panel.change_pct[t_idx, s])),
                "amount_yi": _round2(float(panel.amount[t_idx, s]) / 1e8),
                "float_cap_yi": _round2(fcap) if math.isfinite(fcap) else None,
                "vol_ratio_5d": round(vr, 2),
                "bias_ma20_pct": round(bias_20, 2),
                "ret_3d": round(r3, 2),
                "ret_5d": round(r5, 2),
                "month_pos_3y": round(mpos, 3),
                "ret_3m": round(r3m, 2) if math.isfinite(r3m) else None,
                "above_wma60": above_w60,
                "above_ma5": bool(c > m5),
                "atr20_pct": round(atr_pct * 100.0, 2) if math.isfinite(atr_pct) else None,
                "health_score": health_score,
                "sectors": panel.stock_sectors.get(code, [])[:5],
                "industry": panel.stock_industry.get(code, ""),
            }
        )

    candidates.sort(key=lambda x: (-x["health_score"], x["month_pos_3y"], x["stock_code"]))
    backup = candidates[:max_backup]
    return {
        "counts": {
            "cold_pool": len(cold_pool_indices),
            "pass_daily": pass_daily,
            "pass_weekly": pass_weekly,
            "pass_monthly": pass_monthly,
            "backup": len(backup),
        },
        "backup": backup,
    }


# ---------------------------------------------------------------------------
# Step 5: Horizontal + Vertical Resonance (板块共振反推 + 连续命中追踪)
# ---------------------------------------------------------------------------

def analyze_resonance(
    panel: MarketHistoryPanel,
    t_idx: int,
    backup_items: Sequence[Mapping[str, Any]],
    prior_backup_history: Sequence[Sequence[str]],
    sector_tracker: SectorCausalTracker,
) -> dict[str, Any]:
    """Step 5: Horizontal sector clustering (>=3 hits) + Vertical repeat-hit tracking."""
    # Horizontal clustering across Eastmoney concepts + industry fallback
    sec_hits: dict[str, list[str]] = defaultdict(list)
    for item in backup_items:
        code = str(item["stock_code"])
        seen_for_stock: set[str] = set()
        tags = list(item.get("sectors") or [])
        ind = str(item.get("industry") or "").strip()
        if ind:
            tags.append(f"行业:{ind}")
        for tag in tags:
            if tag and tag not in seen_for_stock:
                seen_for_stock.add(tag)
                sec_hits[tag].append(code)

    resonance_sectors: list[dict[str, Any]] = []
    sector_hit_counts: dict[str, int] = {}
    for tag, codes in sec_hits.items():
        cnt = len(codes)
        sector_hit_counts[tag] = cnt
        if cnt < 2:
            continue
        snap = sector_tracker.get_sector_snapshot(t_idx, tag)
        resonance_sectors.append(
            {
                "sector": tag,
                "hit_count": cnt,
                "is_resonance_mainline": cnt >= 3,
                "stocks": codes,
                **{k: v for k, v in snap.items() if k != "sector"},
            }
        )

    resonance_sectors.sort(
        key=lambda x: (
            -int(x["is_resonance_mainline"]),
            -x["hit_count"],
            -int(x["above_ma20"]),
            -x["ret_5d"],
        )
    )

    # Vertical repeat tracking over prior 4d (+ today = 5d) and prior 9d (+ today = 10d)
    recent_4 = list(prior_backup_history[-4:])
    recent_9 = list(prior_backup_history[-9:])
    vertical_hits: dict[str, dict[str, Any]] = {}
    persistent_cores: list[dict[str, Any]] = []
    for item in backup_items:
        code = str(item["stock_code"])
        c5 = 1 + sum(1 for day_codes in recent_4 if code in day_codes)
        c10 = 1 + sum(1 for day_codes in recent_9 if code in day_codes)
        is_core = c5 >= 2 or c10 >= 3
        info = {
            "stock_code": code,
            "stock_name": item["stock_name"],
            "hits_5d": c5,
            "hits_10d": c10,
            "is_persistent_core": is_core,
        }
        vertical_hits[code] = info
        if is_core:
            persistent_cores.append(info)
    persistent_cores.sort(key=lambda x: (-x["hits_5d"], -x["hits_10d"], x["stock_code"]))

    mainline_resonance_count = sum(1 for s in resonance_sectors if s["is_resonance_mainline"])
    return {
        "resonance_sectors": resonance_sectors[:10],
        "mainline_resonance_count": mainline_resonance_count,
        "sector_hit_counts": sector_hit_counts,
        "vertical_hits": vertical_hits,
        "persistent_cores": persistent_cores,
    }


# ---------------------------------------------------------------------------
# Step 6: 4-Dimension Selection (Backup 10-20 -> Focus 3-5)
# ---------------------------------------------------------------------------

def _score_cap_by_turnover(turnover_wy: float, float_cap_yi: float | None) -> tuple[float, str]:
    if float_cap_yi is None or float_cap_yi <= 0:
        return 12.0, "市值未知中性"
    if turnover_wy >= 2.0:
        if float_cap_yi >= 200.0:
            return 25.0, "放量市≥2万亿·大中盘满分"
        if float_cap_yi >= 100.0:
            return 18.0, "放量市≥2万亿·中盘次优"
        if float_cap_yi >= 50.0:
            return 10.0, "放量市≥2万亿·偏小盘"
        return 5.0, "放量市≥2万亿·小盘折价"
    if turnover_wy >= 1.2:
        if 80.0 <= float_cap_yi <= 400.0:
            return 25.0, "常态市1.2-2万亿·中盘满分"
        if 50.0 <= float_cap_yi < 80.0 or 400.0 < float_cap_yi <= 800.0:
            return 18.0, "常态市1.2-2万亿·次优市值"
        return 10.0, "常态市1.2-2万亿·偏离中盘带"
    # < 1.2 万亿
    if 30.0 <= float_cap_yi <= 150.0:
        return 25.0, "缩量市<1.2万亿·中小盘弹性满分"
    if 15.0 <= float_cap_yi < 30.0 or 150.0 < float_cap_yi <= 250.0:
        return 18.0, "缩量市<1.2万亿·次优市值"
    return 8.0, "缩量市<1.2万亿·大盘股弹性偏弱"


def select_focus_4d(
    panel: MarketHistoryPanel,
    t_idx: int,
    backup_items: Sequence[Mapping[str, Any]],
    resonance: Mapping[str, Any],
    sector_tracker: SectorCausalTracker,
    *,
    max_focus: int = FOCUS_MAX_SIZE,
    min_score: float = FOCUS_MIN_SCORE,
) -> list[dict[str, Any]]:
    """Step 6: 4-dimension scoring to promote 3-5 Focus stocks from Backup."""
    turnover_wy = float(panel.market_turnover_wan_yi[t_idx])
    hit_counts: Mapping[str, int] = resonance.get("sector_hit_counts") or {}
    vertical_hits: Mapping[str, Mapping[str, Any]] = resonance.get("vertical_hits") or {}

    scored_focus: list[dict[str, Any]] = []
    for item in backup_items:
        s = int(item["stock_idx"])
        code = str(item["stock_code"])
        fcap = item.get("float_cap_yi")

        # Dimension 1: Turnover-adaptive cap fit (0-25)
        d1_score, d1_note = _score_cap_by_turnover(turnover_wy, fcap)

        # Dimension 2 (Sector Activity & Uptrend 0-25) & Dimension 3 ("老演员" Memory 0-25)
        tags = list(item.get("sectors") or [])
        ind = str(item.get("industry") or "").strip()
        if ind:
            tags.append(f"行业:{ind}")

        best_d2 = 0.0
        best_d3 = 0.0
        best_sector = ""
        best_old_actor_days = 0
        for tag in tags:
            snap = sector_tracker.get_sector_snapshot(t_idx, tag)
            hc = int(hit_counts.get(tag, 0))
            d2 = (12.0 if hc >= 3 else (6.0 if hc == 2 else 0.0))
            if snap["above_ma20"]:
                d2 += 8.0
            if snap["ret_5d"] > 0:
                d2 += 3.0
            if snap["flow_3d_yi"] is not None:
                if snap["flow_3d_yi"] > 0:
                    d2 += 2.0
            elif snap["ret_3d"] > 0:
                d2 += 2.0
            d2 = min(25.0, d2)

            oa = int(snap["old_actor_120d"])
            # 120d Top-15% frequency: ~18 days is average 15%; >=24 days is true "老演员"
            d3 = min(25.0, round(oa / 24.0 * 25.0, 2))

            if (d2 + d3) > (best_d2 + best_d3):
                best_d2 = d2
                best_d3 = d3
                best_sector = tag
                best_old_actor_days = oa

        # Dimension 4: Squat Pullback Quality + Vertical Repeat (0-25, never chases extended MA5)
        v_info = vertical_hits.get(code) or {}
        d4 = min(
            25.0,
            round(
                float(item["health_score"]) * 0.22
                + (3.0 if int(v_info.get("hits_5d") or 0) >= 2 else 0.0),
                2,
            ),
        )

        total_score = round(d1_score + best_d2 + best_d3 + d4, 2)
        if total_score < min_score:
            continue

        raw_c = float(panel.raw_close[t_idx, s])
        atr_pct = float(panel.atr20_pct[t_idx, s]) if math.isfinite(float(panel.atr20_pct[t_idx, s])) else 0.04
        # Risk-budgeted single-stock cap: <= 15% and 1.2% portfolio risk under max(8%, 2*ATR)
        stop_dist = max(0.08, 2.0 * atr_pct)
        single_cap_pct = round(min(15.0, 1.2 / stop_dist), 1)
        max_chase_pct = 8.0 if panel.is_20cm[s] else 5.0

        scored_focus.append(
            {
                **{k: v for k, v in item.items() if k != "stock_idx"},
                "stock_idx": s,
                "score_4d": total_score,
                "score_breakdown": {
                    "turnover_cap": round(d1_score, 2),
                    "sector_trend": round(best_d2, 2),
                    "old_actor_memory": round(best_d3, 2),
                    "squat_quality": round(d4, 2),
                },
                "cap_fit_note": d1_note,
                "primary_sector": best_sector,
                "old_actor_120d": best_old_actor_days,
                "hits_5d": int(v_info.get("hits_5d") or 1),
                "hits_10d": int(v_info.get("hits_10d") or 1),
                "trade_plan": {
                    "dip_buy_band": [round(raw_c * 0.97, 2), round(raw_c * 1.035, 2)],
                    "unfillable_chase_pct": max_chase_pct,
                    "hard_stop_pct": -8.0,
                    "take_profit_pct": 18.0,
                    "review_rule": "前5个交易日仅设-8%硬止损防洗盘；第5日复评：盈利>2%且站上10日线则沿10日线持有至多15日，否则果断兑现不死扛",
                    "single_position_cap_pct": single_cap_pct,
                    "anti_t_rule": "低吸就位后前5日禁乱做T，按5日复评与-8%硬底线执行",
                },
            }
        )

    scored_focus.sort(key=lambda x: (-x["score_4d"], -x["health_score"], x["stock_code"]))
    return scored_focus[:max_focus]


# ---------------------------------------------------------------------------
# Step 7: PIT Market Gate & Position Budget (45% / 20% / 0% RED)
# ---------------------------------------------------------------------------

def evaluate_market_gate_pit(
    panel: MarketHistoryPanel,
    t_idx: int,
    mainline_resonance_count: int,
    *,
    prev_cycle: str | None = None,
    prev_repair_days: int = 0,
    prev_neg_streak: int = 0,
) -> dict[str, Any]:
    """Strictly causal market breadth, sentiment cycle & Zhukuang position cap."""
    tr = panel.traded[t_idx]
    pct_all = panel.change_pct[t_idx, tr]
    pct_all = pct_all[np.isfinite(pct_all)]
    total_traded = int(len(pct_all))
    if total_traded == 0:
        return {
            "light": "RED",
            "no_trade": True,
            "cycle": "EBB",
            "repair_streak": 0,
            "negative_median_streak": prev_neg_streak + 1,
            "strategy_position_cap_pct": 0.0,
            "turnover_wan_yi": 0.0,
            "reasons": ["当日无有效成交数据"],
        }

    up_count = int(np.sum(pct_all > 0))
    up_pct = round(up_count / total_traded * 100.0, 2)
    down_pct = round(100.0 - up_pct, 2)
    med_pct = round(float(np.median(pct_all)), 3)
    zt_cnt = int(np.sum(panel.is_limit_up[t_idx]))
    dt_cnt = int(np.sum(panel.is_limit_down[t_idx]))
    turnover_wy = round(float(panel.market_turnover_wan_yi[t_idx]), 3)
    neg_streak = (prev_neg_streak + 1) if med_pct < 0 else 0

    metrics = {
        "up_coverage_pct": up_pct,
        "return_median_pct": med_pct,
        "limit_up_count": zt_cnt,
        "limit_down_count": dt_cnt,
        "broken_rate_pct": 25.0,
        "negative_median_streak": neg_streak,
    }
    prev_truth = (
        {"sentiment": {"cycle": prev_cycle, "repair_streak": prev_repair_days}}
        if prev_cycle
        else None
    )
    sent = classify_sentiment_cycle(
        metrics,
        previous_truth=prev_truth,
        mainline_count=mainline_resonance_count,
    )
    cycle = str(sent["cycle"])

    mkt_above_ma20 = True
    if panel.market_ew_nav is not None and panel.market_ew_ma20 is not None:
        m_nav = float(panel.market_ew_nav[t_idx])
        m_m20 = float(panel.market_ew_ma20[t_idx])
        if math.isfinite(m_nav) and math.isfinite(m_m20):
            mkt_above_ma20 = m_nav >= m_m20

    reasons: list[str] = []
    if not mkt_above_ma20:
        reasons.append("全市场等权指数位于 20 日生命线下方（弱势趋势期空仓休整）")
    if cycle == "EBB":
        reasons.append("市场情绪处于退潮防守期（EBB）")
    if med_pct <= -3.0 or down_pct >= 80.0:
        reasons.append(f"单日极端普跌（中位 {med_pct:+.2f}%、下跌占比 {down_pct:.1f}%）")
    if mainline_resonance_count == 0 and neg_streak >= 3:
        reasons.append(f"无盲选共振板块且连续 {neg_streak} 日中位为负")

    if reasons:
        light = "RED"
        no_trade = True
        cap_pct = 0.0
    elif cycle in {"ICE", "CLIMAX"} or turnover_wy < 1.5:
        light = "YELLOW"
        no_trade = False
        cap_pct = 25.0
    else:
        light = "GREEN"
        no_trade = False
        cap_pct = 45.0

    return {
        "light": light,
        "no_trade": no_trade,
        "cycle": cycle,
        "cycle_label": sent["label"],
        "repair_streak": int(sent["repair_streak"]),
        "negative_median_streak": neg_streak,
        "up_pct": up_pct,
        "median_pct": med_pct,
        "limit_up_count": zt_cnt,
        "limit_down_count": dt_cnt,
        "turnover_wan_yi": turnover_wy,
        "strategy_position_cap_pct": cap_pct,
        "reasons": reasons or [f"市场{sent['label']}·两市成交 {turnover_wy:.2f}万亿"],
    }


def run_single_day_funnel(
    panel: MarketHistoryPanel,
    t_idx: int,
    cold_pool: Mapping[str, Any],
    prior_backup_history: Sequence[Sequence[str]],
    sector_tracker: SectorCausalTracker,
    *,
    prev_cycle: str | None = None,
    prev_repair_days: int = 0,
    prev_neg_streak: int = 0,
) -> dict[str, Any]:
    """Execute the full standalone Zhukuang 7-step pipeline for a single trading day."""
    cold_indices: list[int] = list(cold_pool.get("indices") or [])
    reverse_review = compute_reverse_sort_review(panel, t_idx, cold_indices)
    funnel = run_blind_funnel(panel, t_idx, cold_indices)
    backup = funnel["backup"]
    resonance = analyze_resonance(panel, t_idx, backup, prior_backup_history, sector_tracker)
    focus = select_focus_4d(panel, t_idx, backup, resonance, sector_tracker)
    gate = evaluate_market_gate_pit(
        panel,
        t_idx,
        resonance["mainline_resonance_count"],
        prev_cycle=prev_cycle,
        prev_repair_days=prev_repair_days,
        prev_neg_streak=prev_neg_streak,
    )

    # When market triggers RED gate, keep full independent review output,
    # but mark next-day new entries frozen (0% position cap).
    return {
        "schema": SCHEMA,
        "trade_date": panel.dates[t_idx],
        "cold_pool_refreshed_date": cold_pool.get("refreshed_date"),
        "cold_pool_size": int(cold_pool.get("size") or len(cold_indices)),
        "market_gate": gate,
        "reverse_sort_review": reverse_review,
        "funnel_counts": funnel["counts"],
        "backup": [{k: v for k, v in b.items() if k != "stock_idx"} for b in backup],
        "resonance": {
            "mainline_resonance_count": resonance["mainline_resonance_count"],
            "resonance_sectors": resonance["resonance_sectors"],
            "persistent_cores": resonance["persistent_cores"],
        },
        "focus": [{k: v for k, v in f.items() if k != "stock_idx"} for f in focus],
        "_focus_indices": [int(f["stock_idx"]) for f in focus],
        "_backup_codes": [str(b["stock_code"]) for b in backup],
    }


# ---------------------------------------------------------------------------
# Database Loader & Live Runner (Zero-DDL)
# ---------------------------------------------------------------------------

def load_market_history_panel_from_db(
    engine: Engine,
    start_date: str,
    end_date: str,
    *,
    include_flow: bool = True,
) -> MarketHistoryPanel:
    """Load daily klines, notices, concepts, and optional flows into MarketHistoryPanel."""
    notice_start = (date.fromisoformat(start_date) - timedelta(days=35)).isoformat()
    with engine.connect() as conn:
        # 1. Load clean Eastmoney concept membership & Shenwan industry
        concept_rows = conn.execute(
            text(
                "SELECT concept_code, stock_code FROM si_concept_constituent_east"
            )
        ).fetchall()
        concept_counts: dict[str, int] = defaultdict(int)
        raw_pairs: list[tuple[str, str]] = []
        for cc, sc in concept_rows:
            sc_s = str(sc or "").strip().split(".")[0]
            cc_s = str(cc or "").strip()
            if _is_valid_ashare(sc_s) and _is_clean_concept(cc_s):
                concept_counts[cc_s] += 1
                raw_pairs.append((cc_s, sc_s))

        # Keep true thematic concepts (5..260 constituents) to avoid bloated broad-market tags
        stock_sectors: dict[str, list[str]] = defaultdict(list)
        for cc_s, sc_s in raw_pairs:
            cnt = concept_counts[cc_s]
            if 5 <= cnt <= 260:
                stock_sectors[sc_s].append(cc_s)

        ind_rows = conn.execute(
            text("SELECT stock_code, industry, short_name FROM sm_stock_snapshot")
        ).fetchall()
        stock_industry: dict[str, str] = {}
        names_by_code: dict[str, str] = {}
        for sc, ind, sn in ind_rows:
            sc_s = str(sc or "").strip().split(".")[0]
            if not _is_valid_ashare(sc_s):
                continue
            if ind:
                stock_industry[sc_s] = str(ind).strip()
            if sn:
                names_by_code[sc_s] = str(sn).strip()

        # 2. Load risk notices in [notice_start, end_date]
        kw_clauses = " OR ".join(f"title LIKE :kw{i}" for i in range(len(RISK_NOTICE_KEYWORDS)))
        kw_params: dict[str, Any] = {
            "ns": notice_start,
            "ed": end_date,
            **{f"kw{i}": f"%{kw}%" for i, kw in enumerate(RISK_NOTICE_KEYWORDS)},
        }
        notice_rows = conn.execute(
            text(
                f"""
                SELECT stock_code, notice_date
                  FROM si_notice_eastmoney
                 WHERE association_validated = 1
                   AND notice_date BETWEEN :ns AND :ed
                   AND ({kw_clauses})
                """
            ),
            kw_params,
        ).fetchall()
        risk_notice_dates: dict[str, list[str]] = defaultdict(list)
        for sc, nd in notice_rows:
            sc_s = str(sc or "").strip().split(".")[0]
            if _is_valid_ashare(sc_s) and nd is not None:
                risk_notice_dates[sc_s].append(str(nd)[:10])
        for sc_s in risk_notice_dates:
            risk_notice_dates[sc_s] = sorted(set(risk_notice_dates[sc_s]))

        # 3. Pre-scan sorted trade dates & valid A-share stock codes (tiny queries)
        date_rows = conn.execute(
            text(
                """
                SELECT DISTINCT trade_date
                  FROM sm_stock_kline
                 WHERE trade_date BETWEEN :sd AND :ed
                   AND k_type = 1 AND adjust_type = 0
                 ORDER BY trade_date ASC
                """
            ),
            {"sd": start_date, "ed": end_date},
        ).fetchall()
        dates = [str(r[0])[:10] for r in date_rows if r[0] is not None]

        # Collect codes from quarterly/year boundary + snapshot so preallocation is exact
        code_set: set[str] = {c for c in names_by_code if _is_valid_ashare(c)}
        if dates:
            sample_dates = sorted(set(dates[::40] + [dates[-1]]))
            ph = ",".join(f":sd{i}" for i in range(len(sample_dates)))
            c_rows = conn.execute(
                text(
                    f"""
                    SELECT DISTINCT stock_code
                      FROM sm_stock_kline
                     WHERE trade_date IN ({ph})
                       AND k_type = 1 AND adjust_type = 0
                    """
                ),
                {f"sd{i}": d for i, d in enumerate(sample_dates)},
            ).fetchall()
            for (sc,) in c_rows:
                sc_s = str(sc or "").strip().split(".")[0]
                if _is_valid_ashare(sc_s):
                    code_set.add(sc_s)

        codes = sorted(code_set)
        date_to_idx = {d: i for i, d in enumerate(dates)}
        code_to_idx = {c: i for i, c in enumerate(codes)}
        t_len = len(dates)
        n_len = len(codes)

        raw_o = np.full((t_len, n_len), np.nan, dtype=np.float64)
        raw_h = np.full((t_len, n_len), np.nan, dtype=np.float64)
        raw_l = np.full((t_len, n_len), np.nan, dtype=np.float64)
        raw_c = np.full((t_len, n_len), np.nan, dtype=np.float64)
        pre_c = np.full((t_len, n_len), np.nan, dtype=np.float64)
        chg = np.full((t_len, n_len), np.nan, dtype=np.float64)
        vol = np.full((t_len, n_len), np.nan, dtype=np.float64)
        amt = np.full((t_len, n_len), np.nan, dtype=np.float64)
        turn_raw = np.full((t_len, n_len), np.nan, dtype=np.float64)
        is_st = np.zeros((t_len, n_len), dtype=bool)
        flow_net = np.full((t_len, n_len), np.nan, dtype=np.float64)

        # Stream daily klines in 90-trading-day chunks so memory stays flat
        chunk_size = 90
        for start_i in range(0, t_len, chunk_size):
            c_sd = dates[start_i]
            c_ed = dates[min(t_len - 1, start_i + chunk_size - 1)]
            chunk_rows = conn.execute(
                text(
                    """
                    SELECT trade_date, stock_code, short_name, open, high, low, close,
                           pre_close, change_pct, volume, amount, turnover_ratio
                      FROM sm_stock_kline
                     WHERE trade_date BETWEEN :sd AND :ed
                       AND k_type = 1 AND adjust_type = 0
                    """
                ),
                {"sd": c_sd, "ed": c_ed},
            ).fetchall()
            for td, sc, sn, op, hi, lo, cl, pc, cp, vo, am, tr_val in chunk_rows:
                sc_s = str(sc or "").strip().split(".")[0]
                s_i = code_to_idx.get(sc_s)
                if s_i is None:
                    continue
                t_i = date_to_idx.get(str(td)[:10])
                if t_i is None:
                    continue
                if op is not None:
                    raw_o[t_i, s_i] = float(op)
                if hi is not None:
                    raw_h[t_i, s_i] = float(hi)
                if lo is not None:
                    raw_l[t_i, s_i] = float(lo)
                if cl is not None:
                    raw_c[t_i, s_i] = float(cl)
                if pc is not None:
                    pre_c[t_i, s_i] = float(pc)
                if cp is not None:
                    chg[t_i, s_i] = float(cp)
                if vo is not None:
                    vol[t_i, s_i] = float(vo)
                if am is not None:
                    amt[t_i, s_i] = float(am)
                if tr_val is not None:
                    turn_raw[t_i, s_i] = float(tr_val)
                if sn:
                    sn_s = str(sn).strip()
                    names_by_code[sc_s] = sn_s
                    u = sn_s.upper()
                    if "ST" in u or "退" in sn_s:
                        is_st[t_i, s_i] = True

        # 4. Optional daily main net inflow (single scan; table is indexed by stock_code, trade_date)
        if include_flow and t_len > 0:
            try:
                flow_rows = conn.execute(
                    text(
                        """
                        SELECT trade_date, stock_code, main_net_inflow
                          FROM sm_stock_capital_flow_daily
                         WHERE trade_date BETWEEN :sd AND :ed
                        """
                    ),
                    {"sd": start_date, "ed": end_date},
                ).fetchall()
                for td, sc, fnet in flow_rows:
                    sc_s = str(sc or "").strip().split(".")[0]
                    s_i = code_to_idx.get(sc_s)
                    t_i = date_to_idx.get(str(td)[:10])
                    if s_i is not None and t_i is not None and fnet is not None:
                        flow_net[t_i, s_i] = float(fnet)
            except Exception:
                pass

    traded = np.isfinite(raw_c) & (raw_c > 0) & np.isfinite(vol) & (vol > 0)
    turn_pct = _normalize_turnover_matrix(turn_raw, traded)

    # Point-in-time float market cap in 亿元: amount / (turnover_pct / 100) / 1e8
    float_cap_yi = np.full((t_len, n_len), np.nan, dtype=np.float64)
    cap_ok = traded & np.isfinite(amt) & (amt > 0) & np.isfinite(turn_pct) & (turn_pct > 0.005)
    float_cap_yi[cap_ok] = amt[cap_ok] / (turn_pct[cap_ok] / 100.0) / 1e8

    adj_o, adj_h, adj_l, adj_c = _compute_causal_adjusted_prices(
        raw_o, raw_h, raw_l, raw_c, pre_c, traded
    )

    sector_members: dict[str, list[int]] = defaultdict(list)
    for sc_s, s_i in code_to_idx.items():
        for sec in stock_sectors.get(sc_s, ()):
            sector_members[sec].append(s_i)
        ind = stock_industry.get(sc_s)
        if ind:
            sector_members[f"行业:{ind}"].append(s_i)

    panel = MarketHistoryPanel(
        dates=dates,
        codes=codes,
        code_to_idx=code_to_idx,
        is_20cm=np.asarray([_is_20cm(c) for c in codes], dtype=bool),
        raw_open=raw_o,
        raw_high=raw_h,
        raw_low=raw_l,
        raw_close=raw_c,
        pre_close=pre_c,
        change_pct=chg,
        volume=vol,
        amount=amt,
        turnover_pct=turn_pct,
        adj_open=adj_o,
        adj_high=adj_h,
        adj_low=adj_l,
        adj_close=adj_c,
        is_st=is_st,
        traded=traded,
        float_cap_yi=float_cap_yi,
        flow_net=flow_net,
        names_by_code=names_by_code,
        risk_notice_dates=dict(risk_notice_dates),
        stock_sectors=dict(stock_sectors),
        stock_industry=stock_industry,
        sector_members={k: v for k, v in sector_members.items() if len(v) >= 5},
    )
    return compute_causal_indicators(panel)


def run_daily_zhukuang_funnel(
    engine: Engine,
    *,
    trade_date: str | None = None,
    persist: bool = True,
) -> dict[str, Any]:
    """Run the standalone daily Zhukuang blind trend funnel against live DB."""
    if not trade_date:
        with engine.connect() as conn:
            latest = conn.execute(
                text(
                    "SELECT trade_date FROM sm_stock_kline "
                    "WHERE k_type = 1 AND adjust_type = 0 "
                    "ORDER BY trade_date DESC LIMIT 1"
                )
            ).scalar()
        if not latest:
            raise RuntimeError("sm_stock_kline has no daily records")
        trade_date = str(latest)[:10]

    # Load 3.3 years of history to support 36-month position + 60-week MA
    end_d = date.fromisoformat(trade_date)
    start_d = (end_d - timedelta(days=1200)).isoformat()
    panel = load_market_history_panel_from_db(engine, start_d, trade_date, include_flow=True)
    if not panel.dates or panel.dates[-1] != trade_date:
        raise RuntimeError(f"No kline data found for trade_date={trade_date}")

    t_idx = len(panel.dates) - 1
    tracker = SectorCausalTracker(panel)

    # Read prior daily history for vertical repeat & cycle hysteresis (NEVER anchors blind filter)
    existing_daily = _kv_read(engine, FUNNEL_DAILY_KEY) or {}
    history_map: dict[str, dict[str, Any]] = dict(existing_daily.get("by_date") or {})
    prior_dates = sorted(d for d in history_map if d < trade_date)
    prior_backup_history = [
        [str(item.get("stock_code")) for item in (history_map[d].get("backup") or [])]
        for d in prior_dates[-10:]
    ]
    prev_gate = (history_map[prior_dates[-1]].get("market_gate") or {}) if prior_dates else {}

    # Weekly cold pool refresh: reuse stored cold pool if refreshed within 6 days & valid
    stored_cp = _kv_read(engine, COLD_POOL_KEY) or {}
    stored_date = str(stored_cp.get("refreshed_date") or "")
    stored_codes = list(stored_cp.get("codes") or [])
    need_refresh = True
    if stored_date and stored_codes and stored_date <= trade_date:
        days_old = (end_d - date.fromisoformat(stored_date)).days
        is_friday = end_d.weekday() == 4
        if days_old < 6 and not is_friday:
            need_refresh = False

    if need_refresh:
        cold_pool = build_cold_pool(panel, t_idx)
        if persist:
            _kv_write(
                engine,
                COLD_POOL_KEY,
                {
                    "schema": SCHEMA,
                    "refreshed_date": cold_pool["refreshed_date"],
                    "size": cold_pool["size"],
                    "codes": cold_pool["codes"],
                    "updated_at": _now_shanghai().isoformat(sep=" "),
                },
                updated_by="zhukuang_funnel",
            )
    else:
        cold_pool = {
            "refreshed_date": stored_date,
            "size": len(stored_codes),
            "codes": stored_codes,
            "indices": [panel.code_to_idx[c] for c in stored_codes if c in panel.code_to_idx],
        }

    result = run_single_day_funnel(
        panel,
        t_idx,
        cold_pool,
        prior_backup_history,
        tracker,
        prev_cycle=prev_gate.get("cycle"),
        prev_repair_days=int(prev_gate.get("repair_streak") or 0),
        prev_neg_streak=int(prev_gate.get("negative_median_streak") or 0),
    )
    clean_result = {k: v for k, v in result.items() if not k.startswith("_")}

    if persist:
        history_map[trade_date] = clean_result
        keep_dates = sorted(history_map.keys())[-MAX_DAILY_HISTORY:]
        trimmed = {d: history_map[d] for d in keep_dates}
        _kv_write(
            engine,
            FUNNEL_DAILY_KEY,
            {
                "schema": SCHEMA,
                "latest_date": trade_date,
                "updated_at": _now_shanghai().isoformat(sep=" "),
                "by_date": trimmed,
            },
            updated_by="zhukuang_funnel",
        )

    return clean_result


# ---------------------------------------------------------------------------
# Standalone Paper-Tracking Scorecard (30-Trading-Day Live Observation, No Push)
# ---------------------------------------------------------------------------

PAPER_TRACKING_TARGET_DAYS = 30
BACKTEST_REFERENCE_SUMMARY: dict[str, Any] = {
    "version": "V2 (缩量回踩低吸 + 大盘20日生命线门禁 + -8%硬底线/5日复评)",
    "in_sample_2025": {
        "portfolio_return_pct": 23.64,
        "benchmark_return_pct": 39.30,
        "max_drawdown_pct": -7.68,
        "win_rate_pct": 51.00,
        "profit_loss_ratio": 2.14,
        "avg_exposure_pct": 27.76,
        "fillable_5d_pct": 1.104,
        "fillable_5d_excess_pct": 0.183,
    },
    "out_of_sample_2026": {
        "portfolio_return_pct": -0.17,
        "benchmark_return_pct": -13.70,
        "excess_return_pct": 13.53,
        "max_drawdown_pct": -12.11,
        "win_rate_pct": 39.47,
        "profit_loss_ratio": 1.272,
        "avg_exposure_pct": 22.69,
        "fillable_3d_pct": 0.752,
        "fillable_5d_pct": 0.776,
        "fillable_5d_excess_pct": 0.786,
        "gates_passed": "3/4 (G1/G3/G4通过，G2差0.23盈亏比；进入30日真盘模拟跟踪期)",
    },
}


def update_zhukuang_paper_scorecard(
    engine: Engine,
    *,
    as_of_date: str | None = None,
    persist: bool = True,
    cost_rate: float = 0.0015,
) -> dict[str, Any]:
    """Evaluate realized forward outcomes of stored daily Zhukuang focus picks (zero look-ahead)."""
    stored = _kv_read(engine, FUNNEL_DAILY_KEY) or {}
    by_date: dict[str, dict[str, Any]] = dict(stored.get("by_date") or {})
    tracked_dates = sorted(by_date.keys())

    if not tracked_dates:
        payload = {
            "schema": SCHEMA,
            "mode": "PAPER_TRACKING_ONLY",
            "wecom_push_enabled": False,
            "as_of_date": as_of_date or "",
            "tracked_days": 0,
            "target_days": PAPER_TRACKING_TARGET_DAYS,
            "ready_for_promotion": False,
            "total_signals": 0,
            "fillable_signals": 0,
            "skipped_signals": {},
            "horizons_fillable": {},
            "horizons_all": {},
            "recent_signals": [],
            "backtest_reference": BACKTEST_REFERENCE_SUMMARY,
            "updated_at": _now_shanghai().isoformat(sep=" "),
        }
        if persist:
            _kv_write(engine, SCORECARD_KEY, payload, updated_by="zhukuang_funnel")
        return payload

    first_sig_date = tracked_dates[0]
    with engine.connect() as conn:
        latest_db_date = conn.execute(
            text(
                "SELECT trade_date FROM sm_stock_kline "
                "WHERE k_type = 1 AND adjust_type = 0 "
                "ORDER BY trade_date DESC LIMIT 1"
            )
        ).scalar()
        eff_end = str(as_of_date or latest_db_date or tracked_dates[-1])[:10]

        # Collect all signal stock codes across stored days
        sig_codes: set[str] = set()
        for d in tracked_dates:
            for item in by_date[d].get("focus") or []:
                c = str(item.get("stock_code") or "").strip().split(".")[0]
                if c:
                    sig_codes.add(c)

        # Load trading calendar dates >= first_sig_date
        td_rows = conn.execute(
            text(
                "SELECT DISTINCT trade_date FROM sm_stock_kline "
                "WHERE trade_date BETWEEN :sd AND :ed AND k_type = 1 AND adjust_type = 0 "
                "ORDER BY trade_date ASC"
            ),
            {"sd": first_sig_date, "ed": eff_end},
        ).fetchall()
        all_tds = [str(r[0])[:10] for r in td_rows if r[0] is not None]
        td_to_idx = {d: i for i, d in enumerate(all_tds)}

        # Equal-weight benchmark daily average return on [first_sig_date, eff_end]
        bench_nav: dict[str, float] = {}
        if all_tds:
            bm_rows = conn.execute(
                text(
                    "SELECT trade_date, "
                    "AVG(CASE WHEN change_pct > 22 THEN 22 WHEN change_pct < -22 THEN -22 ELSE change_pct END) "
                    "FROM sm_stock_kline "
                    "WHERE trade_date BETWEEN :sd AND :ed AND k_type = 1 AND adjust_type = 0 "
                    "AND close > 0 AND volume > 0 "
                    "AND (short_name IS NULL OR (UPPER(short_name) NOT LIKE '%ST%' AND short_name NOT LIKE '%退%')) "
                    "GROUP BY trade_date ORDER BY trade_date ASC"
                ),
                {"sd": first_sig_date, "ed": eff_end},
            ).fetchall()
            nav = 1.0
            for idx_b, (btd, avg_p) in enumerate(bm_rows):
                bds = str(btd)[:10]
                if idx_b > 0 and avg_p is not None:
                    nav *= 1.0 + float(avg_p) / 100.0
                bench_nav[bds] = nav

        # Load klines for signaled stocks only (tiny fast query)
        bars_by_code: dict[str, dict[str, tuple[float, float, float, float, float, float]]] = defaultdict(dict)
        if sig_codes and all_tds:
            sorted_codes = sorted(sig_codes)
            ph = ",".join(f":sc{i}" for i in range(len(sorted_codes)))
            k_rows = conn.execute(
                text(
                    f"SELECT stock_code, trade_date, open, high, low, close, pre_close, volume "
                    f"FROM sm_stock_kline "
                    f"WHERE stock_code IN ({ph}) AND trade_date BETWEEN :sd AND :ed "
                    f"AND k_type = 1 AND adjust_type = 0 "
                    f"ORDER BY stock_code ASC, trade_date ASC"
                ),
                {"sd": first_sig_date, "ed": eff_end, **{f"sc{i}": c for i, c in enumerate(sorted_codes)}},
            ).fetchall()
            # Build causal split-adjusted series per signaled stock
            factor_by_code: dict[str, float] = {}
            last_raw_c: dict[str, float] = {}
            for sc, td, op, hi, lo, cl, pc, vo in k_rows:
                sc_s = str(sc or "").strip().split(".")[0]
                td_s = str(td)[:10]
                if cl is None or vo is None or float(cl) <= 0 or float(vo) <= 0:
                    continue
                f_cur = factor_by_code.get(sc_s, 1.0)
                prev_c = last_raw_c.get(sc_s)
                pc_f = float(pc) if pc is not None else 0.0
                if prev_c and pc_f > 0 and abs(pc_f - prev_c) / prev_c > 1e-4:
                    ratio = prev_c / pc_f
                    if 0.1 < ratio < 10.0:
                        f_cur *= ratio
                factor_by_code[sc_s] = f_cur
                last_raw_c[sc_s] = float(cl)
                bars_by_code[sc_s][td_s] = (
                    float(op or cl),
                    float(hi or cl),
                    float(lo or cl),
                    float(cl),
                    pc_f,
                    f_cur,
                )

    all_records: list[dict[str, Any]] = []
    fillable_records: list[dict[str, Any]] = []
    skipped_counts: dict[str, int] = defaultdict(int)

    for sig_date in tracked_dates:
        day_obj = by_date[sig_date]
        gate = day_obj.get("market_gate") or {}
        if gate.get("no_trade"):
            continue
        t_i = td_to_idx.get(sig_date)
        if t_i is None:
            continue
        next_i = t_i + 1
        next_date = all_tds[next_i] if next_i < len(all_tds) else None

        for item in day_obj.get("focus") or []:
            code = str(item.get("stock_code") or "").strip().split(".")[0]
            name = str(item.get("stock_name") or code)
            is_20 = _is_20cm(code)
            zt_th = 19.5 if is_20 else 9.5
            chase_th = 8.0 if is_20 else 5.0

            rec: dict[str, Any] = {
                "signal_date": sig_date,
                "entry_date": next_date,
                "stock_code": code,
                "stock_name": name,
                "score_4d": item.get("score_4d"),
                "primary_sector": item.get("primary_sector") or "",
                "status": "PENDING_NEXT_DAY",
                "open_pct": None,
                "ret_1d": None,
                "ret_3d": None,
                "ret_5d": None,
                "ret_10d": None,
                "bench_1d": None,
                "bench_3d": None,
                "bench_5d": None,
                "bench_10d": None,
            }
            if next_date is None:
                all_records.append(rec)
                continue

            bar_n = bars_by_code.get(code, {}).get(next_date)
            if not bar_n:
                rec["status"] = "SUSPENDED"
                skipped_counts["SUSPENDED"] += 1
                all_records.append(rec)
                continue

            ro, rh, rl, rc, rpc, fac_n = bar_n
            open_pct = ((ro / rpc - 1.0) * 100.0) if rpc > 0 else 0.0
            rec["open_pct"] = round(open_pct, 2)
            if rl == rh and open_pct >= zt_th - 0.5:
                rec["status"] = "ONE_WORD_ZT"
            elif open_pct >= zt_th:
                rec["status"] = "OPEN_ZT"
            elif open_pct >= chase_th:
                rec["status"] = "OPEN_CHASE_VETO"
            elif open_pct < -3.0:
                rec["status"] = "GAP_DOWN_SKIP"
            elif open_pct > 3.5:
                rec["status"] = "OPEN_ABOVE_BAND"
            else:
                rec["status"] = "FILLABLE_OPEN"

            adj_entry = ro * fac_n
            if adj_entry > 0:
                for h in (1, 3, 5, 10):
                    ex_i = next_i + h
                    if ex_i < len(all_tds):
                        ex_date = all_tds[ex_i]
                        bar_ex = bars_by_code.get(code, {}).get(ex_date)
                        if bar_ex:
                            adj_ex = bar_ex[3] * bar_ex[5]
                            rec[f"ret_{h}d"] = round((adj_ex / adj_entry - 1.0 - cost_rate) * 100.0, 2)
                            bn0 = bench_nav.get(next_date)
                            bn1 = bench_nav.get(ex_date)
                            if bn0 and bn1 and bn0 > 0:
                                rec[f"bench_{h}d"] = round((bn1 / bn0 - 1.0) * 100.0, 2)

            all_records.append(rec)
            if rec["status"] == "FILLABLE_OPEN":
                fillable_records.append(rec)
            else:
                skipped_counts[rec["status"]] += 1

    def _agg(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for h in (1, 3, 5, 10):
            rk, bk = f"ret_{h}d", f"bench_{h}d"
            vals = [float(r[rk]) for r in rows if r.get(rk) is not None]
            bvals = [float(r[bk]) for r in rows if r.get(rk) is not None and r.get(bk) is not None]
            if not vals:
                out[f"{h}d"] = {"n": 0, "mean_pct": None, "win_rate_pct": None, "bench_pct": None, "excess_pct": None}
            else:
                m = sum(vals) / len(vals)
                wr = sum(1 for v in vals if v > 0) / len(vals) * 100.0
                bm = (sum(bvals) / len(bvals)) if bvals else 0.0
                out[f"{h}d"] = {
                    "n": len(vals),
                    "mean_pct": round(m, 2),
                    "win_rate_pct": round(wr, 1),
                    "bench_pct": round(bm, 2),
                    "excess_pct": round(m - bm, 2),
                }
        return out

    payload = {
        "schema": SCHEMA,
        "mode": "PAPER_TRACKING_ONLY",
        "wecom_push_enabled": False,
        "as_of_date": eff_end,
        "tracked_days": len(tracked_dates),
        "target_days": PAPER_TRACKING_TARGET_DAYS,
        "ready_for_promotion": len(tracked_dates) >= PAPER_TRACKING_TARGET_DAYS,
        "total_signals": len(all_records),
        "fillable_signals": len(fillable_records),
        "skipped_signals": dict(skipped_counts),
        "horizons_fillable": _agg(fillable_records),
        "horizons_all": _agg(all_records),
        "recent_signals": list(reversed(all_records[-30:])),
        "backtest_reference": BACKTEST_REFERENCE_SUMMARY,
        "updated_at": _now_shanghai().isoformat(sep=" "),
    }
    if persist:
        _kv_write(engine, SCORECARD_KEY, payload, updated_by="zhukuang_funnel")
    return payload


def load_zhukuang_funnel_view(
    engine: Engine,
    *,
    trade_date: str | None = None,
) -> dict[str, Any]:
    """Fast read-only API payload for standalone 「竹筐盲选复盘」 Web tab."""
    daily_store = _kv_read(engine, FUNNEL_DAILY_KEY) or {}
    cold_store = _kv_read(engine, COLD_POOL_KEY) or {}
    scorecard = _kv_read(engine, SCORECARD_KEY) or {
        "schema": SCHEMA,
        "mode": "PAPER_TRACKING_ONLY",
        "wecom_push_enabled": False,
        "tracked_days": 0,
        "target_days": PAPER_TRACKING_TARGET_DAYS,
        "ready_for_promotion": False,
        "total_signals": 0,
        "fillable_signals": 0,
        "horizons_fillable": {},
        "horizons_all": {},
        "recent_signals": [],
        "backtest_reference": BACKTEST_REFERENCE_SUMMARY,
    }
    by_date: dict[str, dict[str, Any]] = dict(daily_store.get("by_date") or {})
    available_dates = sorted(by_date.keys(), reverse=True)

    selected_date = ""
    daily_payload: dict[str, Any] | None = None
    if trade_date and trade_date in by_date:
        selected_date = trade_date
        daily_payload = by_date[trade_date]
    elif available_dates:
        # Pick requested or nearest earlier stored date, else latest
        if trade_date:
            earlier = [d for d in available_dates if d <= trade_date]
            selected_date = earlier[0] if earlier else available_dates[0]
        else:
            selected_date = available_dates[0]
        daily_payload = by_date[selected_date]

    return {
        "schema": SCHEMA,
        "status": "ok" if daily_payload else "empty",
        "mode": "PAPER_TRACKING_ONLY",
        "wecom_push_enabled": False,
        "requested_date": trade_date or "",
        "trade_date": selected_date,
        "latest_date": daily_store.get("latest_date") or (available_dates[0] if available_dates else ""),
        "updated_at": daily_store.get("updated_at") or "",
        "available_dates": available_dates[:60],
        "cold_pool": {
            "refreshed_date": cold_store.get("refreshed_date") or "",
            "size": int(cold_store.get("size") or 0),
            "updated_at": cold_store.get("updated_at") or "",
        },
        "daily": daily_payload,
        "scorecard": scorecard,
    }
