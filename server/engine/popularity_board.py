# -*- coding: utf-8 -*-
"""144-Model Consensus Popularity Board (人气票排行榜).

Models 8 distinct A-share active trading styles x 18 parameterized quantitative
contestants = 144 transparent, rule-based virtual contestants. Each contestant
independently scans the full A-share market at the selected closing date and
casts up to 5 votes (1 primary 首选 + up to 4 backup 备选).

Guarantees:
  - Strictly causal (uses ONLY data available on or before `trade_date` close).
  - Transparent: explicitly identifies all 144 voters as quantitative style models
    with inspectable rules and real historical 10-session next-day settlement stats.
  - Exact next-day settlement (`next_close_pct`, `next_high_pct`, `next_open_pct`)
    computed directly from real `sm_stock_kline` whenever `trade_date` is historical;
    displays "待下一交易日收盘结算" on the latest trading day.
  - Zero DB writes / zero DDL; fast vectorized NumPy + bounded LRU cache.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import math
from threading import Lock
from time import monotonic
from typing import Any

import numpy as np
import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine


STYLE_CATALOG: tuple[dict[str, str], ...] = (
    {
        "id": "first_zt",
        "name": "主线首板强攻派",
        "short": "首板强攻",
        "color": "#059669",
        "desc": "聚焦主线低中位首板/大阳起爆，重放量与主力净流入确认",
    },
    {
        "id": "relay_board",
        "name": "连板换手接力派",
        "short": "连板接力",
        "color": "#d97706",
        "desc": "锁定2板及以上或近5日多板高辨识度换手龙头，剔除死一字",
    },
    {
        "id": "mainline_s4",
        "name": "主线资金流波段派",
        "short": "主线波段",
        "color": "#2563eb",
        "desc": "动态跟随强势行业，选5日+当日主力真金白银持续流入核心(S4同源)",
    },
    {
        "id": "mega_core",
        "name": "大容量中军趋势派",
        "short": "容量中军",
        "color": "#7c3aed",
        "desc": "聚焦日成交8亿~30亿+高流动性主线总中军，重主力大额扫货",
    },
    {
        "id": "small_launch",
        "name": "小盘缩量起爆派",
        "short": "小盘起爆",
        "color": "#0891b2",
        "desc": "专注25亿~100亿小盘前期缩量沉寂后首日突然爆量转强基因",
    },
    {
        "id": "first_yin",
        "name": "涨停基因反包派",
        "short": "分歧反包",
        "color": "#e11d48",
        "desc": "筛选近5日有涨停活跃基因、回踩MA5/MA10获强承接或弱转强标的",
    },
    {
        "id": "breakout_hi",
        "name": "裸K突破新高派",
        "short": "突破新高",
        "color": "#4f46e5",
        "desc": "重视平台突破与20日新高形态，量价齐升且均线多头排列",
    },
    {
        "id": "anti_fall",
        "name": "逆势领涨抗跌派",
        "short": "逆势领涨",
        "color": "#0f766e",
        "desc": "寻找相对大盘与行业超额涨幅突出、逆势获主力主动护盘标的",
    },
)

STYLE_MAP = {s["id"]: s for s in STYLE_CATALOG}


@dataclass(frozen=True)
class ContestantSpec:
    cid: str
    name: str
    style_id: str
    style_name: str
    rule_summary: str
    params: dict[str, Any]


def _build_144_contestants() -> tuple[ContestantSpec, ...]:
    """Deterministically generate 8 styles x 18 meaningfully differentiated models = 144 contestants."""
    specs: list[ContestantSpec] = []
    idx = 0

    def _add(style_id: str, tag: str, summary: str, params: dict[str, Any]) -> None:
        nonlocal idx
        idx += 1
        st = STYLE_MAP[style_id]
        specs.append(
            ContestantSpec(
                cid=f"M{idx:03d}",
                name=f"{st['short']}·{tag}",
                style_id=style_id,
                style_name=st["name"],
                rule_summary=summary,
                params=params,
            )
        )

    # 1. 主线首板强攻派 (18 = 3 mv_cap x 2 min_chg x 3 rank_mode)
    for mv_cap, mv_lbl in ((70.0, "小盘"), (160.0, "中小盘"), (9999.0, "全盘")):
        for min_c, c_lbl in ((9.5, "封板"), (6.5, "大阳")):
            for rk, rk_lbl in (("flow", "资金强"), ("vr", "爆量"), ("lowpos", "低位")):
                _add(
                    "first_zt",
                    f"{mv_lbl}{c_lbl}{rk_lbl}",
                    f"流通市值≤{int(mv_cap) if mv_cap < 5000 else '不限'}亿、当日≥+{min_c:.1f}%、优先{rk_lbl}排序",
                    {"mv_cap": mv_cap, "min_chg": min_c, "rank": rk},
                )

    # 2. 连板换手接力派 (18 = 3 streak_mode x 2 sector_top x 3 rank_mode)
    for sm, sm_lbl in (("2plus", "连板"), ("zt5_2", "5日多板"), ("high_act", "活跃高标")):
        for stop, st_lbl in ((6, "主线"), (99, "全市场")):
            for rk, rk_lbl in (("flow", "资金承接"), ("amt", "大额合力"), ("tr", "高换手")):
                _add(
                    "relay_board",
                    f"{sm_lbl}{st_lbl}{rk_lbl}",
                    f"{sm_lbl}({st_lbl})、非缩量一字死顶、按{rk_lbl}精选前5",
                    {"streak_mode": sm, "sec_top": stop, "rank": rk},
                )

    # 3. 主线资金流波段派 S4同源 (18 = 3 sec_top x 2 chg_band x 3 rank_mode)
    for stop, st_lbl in ((3, "前3主线"), (6, "前6主线"), (10, "泛主线")):
        for band, b_lbl in (("calm", "稳健0~7%"), ("strong", "强势2~10%")):
            for rk, rk_lbl in (("cf5", "5日净流"), ("cf1", "当日扫货"), ("combo", "流势双强")):
                _add(
                    "mainline_s4",
                    f"{st_lbl}{b_lbl}{rk_lbl}",
                    f"站上MA5/MA20、主力5日与当日双净流入、{st_lbl}按{rk_lbl}排序",
                    {"sec_top": stop, "band": band, "rank": rk},
                )

    # 4. 大容量中军趋势派 (18 = 3 amt_min x 2 cf_min x 3 rank_mode)
    for amin, a_lbl in ((6.0, "6亿+"), (12.0, "12亿+"), (20.0, "20亿+")):
        for cfmin, c_lbl in ((0.3, "主力净买"), (1.0, "亿级扫货")):
            for rk, rk_lbl in (("cf1", "净流入额"), ("chg_amt", "量价共振"), ("trend", "多头强度")):
                _add(
                    "mega_core",
                    f"{a_lbl}{c_lbl}{rk_lbl}",
                    f"成交额≥{int(amin)}亿、主力净流入≥{cfmin:.1f}亿、按{rk_lbl}挑容量核心",
                    {"amt_min": amin, "cf_min": cfmin, "rank": rk},
                )

    # 5. 小盘缩量起爆派 (18 = 3 mv_cap x 2 vr_min x 3 rank_mode)
    for mv_cap, mv_lbl in ((55.0, "55亿内"), (85.0, "85亿内"), (130.0, "130亿内")):
        for vr, v_lbl in ((1.3, "温和放量"), (2.0, "倍量起爆")):
            for rk, rk_lbl in (("vr_flow", "量资共振"), ("low_r20", "低位启动"), ("chg", "首日弹性")):
                _add(
                    "small_launch",
                    f"{mv_lbl}{v_lbl}{rk_lbl}",
                    f"流通市值20~{int(mv_cap)}亿、量比≥{vr:.1f}x、前期未暴涨按{rk_lbl}排",
                    {"mv_cap": mv_cap, "vr_min": vr, "rank": rk},
                )

    # 6. 涨停基因反包派 (18 = 3 mode x 2 ma_guard x 3 rank_mode)
    for fm, f_lbl in (("fanbao", "反包转强"), ("dip_hold", "首阴承接"), ("zt_gene", "强基因修复")):
        for ma_g, m_lbl in (("ma5", "守MA5"), ("ma10", "守MA10")):
            for rk, rk_lbl in (("pos", "收盘强"), ("flow", "资金回流"), ("sec", "主线加成")):
                _add(
                    "first_yin",
                    f"{f_lbl}{m_lbl}{rk_lbl}",
                    f"近5日有涨停基因、{f_lbl}且{m_lbl}、按{rk_lbl}择优",
                    {"mode": fm, "ma_guard": ma_g, "rank": rk},
                )

    # 7. 裸K突破新高派 (18 = 3 dist_hi x 2 vol_check x 3 rank_mode)
    for dh, d_lbl in ((0.99, "创20日新高"), (0.97, "贴近前高"), (0.95, "蓄势突破")):
        for vc, v_lbl in ((1.0, "顺量"), (1.5, "放量")):
            for rk, rk_lbl in (("chg_pos", "强实体"), ("flow", "资金确认"), ("smooth", "低波多头")):
                _add(
                    "breakout_hi",
                    f"{d_lbl}{v_lbl}{rk_lbl}",
                    f"收盘≥20日高点{int(dh*100)}%、均线多头、{v_lbl}按{rk_lbl}排",
                    {"dist_hi": dh, "vr_min": vc, "rank": rk},
                )

    # 8. 逆势领涨抗跌派 (18 = 3 alpha_mode x 2 cap_ok x 3 rank_mode)
    for am, a_lbl in (("day_alpha", "当日领涨"), ("r5_alpha", "5日抗跌"), ("sec_alpha", "板块先锋")):
        for cf_req, c_lbl in ((True, "有主力买"), (False, "纯强弱")):
            for rk, rk_lbl in (("alpha", "超额涨幅"), ("flow", "资金占比"), ("close_pos", "尾盘强势")):
                _add(
                    "anti_fall",
                    f"{a_lbl}{c_lbl}{rk_lbl}",
                    f"{a_lbl}({c_lbl})、站上MA5、按{rk_lbl}遴选主动抗跌股",
                    {"alpha_mode": am, "cf_req": cf_req, "rank": rk},
                )

    assert len(specs) == 144, f"Expected 144 contestants, got {len(specs)}"
    return tuple(specs)


CONTESTANTS: tuple[ContestantSpec, ...] = _build_144_contestants()
CONTESTANT_BY_ID: dict[str, ContestantSpec] = {c.cid: c for c in CONTESTANTS}

_PANEL_CACHE: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
_RESULT_CACHE: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
_PANEL_CACHE_LOCK = Lock()
_PANEL_CACHE_MAX = 24
_RESULT_CACHE_MAX = 64
_PANEL_TTL_LATEST = 180.0
_PANEL_TTL_HIST = 3600.0


def _clean_text(val: Any, fallback: str) -> str:
    if val is None or (isinstance(val, float) and not math.isfinite(val)):
        return fallback
    s = str(val).strip()
    if not s or s.lower() in ("nan", "none", "null"):
        return fallback
    return s


def _pct_rank_1d(vals: np.ndarray) -> np.ndarray:
    n = len(vals)
    if n <= 1:
        return np.full(n, 50.0, dtype=np.float64)
    clean = np.where(np.isfinite(vals), vals, -1e18)
    order = np.argsort(clean, kind="mergesort")
    ranks = np.empty(n, dtype=np.float64)
    ranks[order] = np.linspace(1.0, 100.0, n)
    return ranks


def _load_recent_trading_dates(engine: Engine, limit: int = 90) -> list[str]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT DISTINCT trade_date FROM sm_index_kline "
                "WHERE k_type = 1 AND index_code = '000001' "
                "ORDER BY trade_date DESC LIMIT :lim"
            ),
            {"lim": int(limit)},
        ).fetchall()
    return [str(r[0])[:10] for r in rows if r and r[0]]


def _build_day_snapshot_bundle(engine: Engine, trade_date: str, all_dates_desc: list[str]) -> dict[str, Any]:
    """Fetch bounded window around `trade_date`, precompute strictly causal matrices,
    and evaluate all 144 contestants on `trade_date` + 10 prior settled sessions."""
    dates_asc = list(reversed(all_dates_desc))
    if trade_date not in dates_asc:
        raise ValueError(f"交易日 {trade_date} 不在可用日线范围内")
    t_pos = dates_asc.index(trade_date)
    # Need ~31 prior sessions (20d MA/high20 + 10 settled rolling sessions for contestant track record)
    # plus 1 next session (if available) for exact next-day settlement!
    i_start = max(0, t_pos - 32)
    i_end = min(len(dates_asc) - 1, t_pos + 1)
    win_dates = dates_asc[i_start : i_end + 1]
    d0, d1 = win_dates[0], win_dates[-1]
    has_next = (t_pos + 1) < len(dates_asc)
    next_date = dates_asc[t_pos + 1] if has_next else None

    # Capital flow only needed for recent 18 sessions up to trade_date (never touch next_date flow!)
    cf_start = win_dates[max(0, len(win_dates) - (19 if has_next else 18))]

    with engine.connect() as conn:
        kdf = pd.read_sql(
            text(
                "SELECT stock_code, trade_date, open, high, low, close, pre_close, amount, change_pct, turnover_ratio "
                "FROM sm_stock_kline WHERE k_type = 1 AND adjust_type = 0 "
                "AND trade_date BETWEEN :d0 AND :d1 AND close > 0 AND amount > 0"
            ),
            conn,
            params={"d0": d0, "d1": d1},
        )
        cfdf = pd.read_sql(
            text(
                "SELECT stock_code, trade_date, main_net_inflow "
                "FROM sm_stock_capital_flow_daily "
                "WHERE trade_date BETWEEN :c0 AND :c1"
            ),
            conn,
            params={"c0": cf_start, "c1": trade_date},
        )
        snap = pd.read_sql(
            text("SELECT stock_code, short_name, industry, market_cap FROM sm_stock_snapshot"),
            conn,
        )
        try:
            from server.engine.market_behavior_engine import load_benchmark_returns

            bench_returns = load_benchmark_returns(conn, trade_date)
        except Exception:
            bench_returns = {}

    if kdf.empty:
        raise ValueError(f"{trade_date} 附近无有效日线数据")

    kdf["stock_code"] = kdf["stock_code"].astype(str).str.zfill(6)
    kdf = kdf[kdf["stock_code"].str.startswith(("00", "30", "60", "68"))].copy()
    kdf["trade_date"] = kdf["trade_date"].astype(str).str.slice(0, 10)
    for col in ("open", "high", "low", "close", "pre_close", "amount", "change_pct", "turnover_ratio"):
        kdf[col] = pd.to_numeric(kdf[col], errors="coerce")
    kdf = kdf.drop_duplicates(["stock_code", "trade_date"], keep="last")

    snap["stock_code"] = snap["stock_code"].astype(str).str.zfill(6)
    snap = snap.drop_duplicates("stock_code", keep="last").set_index("stock_code")

    codes = sorted(kdf["stock_code"].unique().tolist())
    code_to_j = {c: j for j, c in enumerate(codes)}
    date_to_i = {d: i for i, d in enumerate(win_dates)}
    n_t, n_s = len(win_dates), len(codes)

    names = [_clean_text(snap.loc[c, "short_name"], c) if c in snap.index else c for c in codes]
    inds = [_clean_text(snap.loc[c, "industry"], "其他") if c in snap.index else "其他" for c in codes]
    is_st = np.array([("ST" in nm.upper()) or ("退" in nm) for nm in names], dtype=bool)
    is_688 = np.array([c.startswith("68") for c in codes], dtype=bool)
    is_300 = np.array([c.startswith("30") for c in codes], dtype=bool)
    is_main = np.array([c.startswith(("00", "60")) for c in codes], dtype=bool)
    is_20cm = is_300 | is_688

    # Pivot into dense numpy arrays
    ci = kdf["stock_code"].map(code_to_j).to_numpy(dtype=np.int32)
    ti = kdf["trade_date"].map(date_to_i).to_numpy(dtype=np.int32)

    raw_open = np.full((n_t, n_s), np.nan, dtype=np.float32)
    raw_high = np.full((n_t, n_s), np.nan, dtype=np.float32)
    raw_low = np.full((n_t, n_s), np.nan, dtype=np.float32)
    raw_close = np.full((n_t, n_s), np.nan, dtype=np.float32)
    pre_close = np.full((n_t, n_s), np.nan, dtype=np.float32)
    amount = np.full((n_t, n_s), np.nan, dtype=np.float32)
    chg = np.full((n_t, n_s), np.nan, dtype=np.float32)
    tr_raw = np.full((n_t, n_s), np.nan, dtype=np.float32)
    traded = np.zeros((n_t, n_s), dtype=bool)

    raw_open[ti, ci] = kdf["open"].to_numpy(dtype=np.float32)
    raw_high[ti, ci] = kdf["high"].to_numpy(dtype=np.float32)
    raw_low[ti, ci] = kdf["low"].to_numpy(dtype=np.float32)
    raw_close[ti, ci] = kdf["close"].to_numpy(dtype=np.float32)
    pre_close[ti, ci] = kdf["pre_close"].to_numpy(dtype=np.float32)
    amount[ti, ci] = kdf["amount"].to_numpy(dtype=np.float32)
    chg[ti, ci] = kdf["change_pct"].to_numpy(dtype=np.float32)
    tr_raw[ti, ci] = kdf["turnover_ratio"].to_numpy(dtype=np.float32)
    traded[ti, ci] = True

    # Capital flow matrix
    main_flow = np.full((n_t, n_s), np.nan, dtype=np.float32)
    if not cfdf.empty:
        cfdf["stock_code"] = cfdf["stock_code"].astype(str).str.zfill(6)
        cfdf["trade_date"] = cfdf["trade_date"].astype(str).str.slice(0, 10)
        cfdf["main_net_inflow"] = pd.to_numeric(cfdf["main_net_inflow"], errors="coerce")
        cfdf = cfdf.drop_duplicates(["stock_code", "trade_date"], keep="last")
        cfi = cfdf["stock_code"].map(code_to_j)
        cft = cfdf["trade_date"].map(date_to_i)
        ok_cf = cfi.notna() & cft.notna()
        main_flow[cft[ok_cf].astype(int).to_numpy(), cfi[ok_cf].astype(int).to_numpy()] = (
            cfdf.loc[ok_cf, "main_net_inflow"].to_numpy(dtype=np.float32)
        )

    # Strictly causal adjusted close (chain split/dividend factor forward from pre_close)
    adj_close = raw_close.copy()
    adj_high = raw_high.copy()
    adj_low = raw_low.copy()
    adj_factor = np.ones(n_s, dtype=np.float64)
    prev_rc = np.full(n_s, np.nan, dtype=np.float64)
    for t in range(n_t):
        ok = traded[t] & np.isfinite(raw_close[t]) & (raw_close[t] > 0)
        has_prev = ok & np.isfinite(prev_rc) & np.isfinite(pre_close[t]) & (pre_close[t] > 0)
        split = has_prev & (np.abs(pre_close[t] - prev_rc) / np.maximum(1e-6, prev_rc) > 0.003)
        if np.any(split):
            adj_factor[split] *= (prev_rc[split] / pre_close[t, split])
        adj_close[t, ok] = (raw_close[t, ok] * adj_factor[ok]).astype(np.float32)
        adj_high[t, ok] = (raw_high[t, ok] * adj_factor[ok]).astype(np.float32)
        adj_low[t, ok] = (raw_low[t, ok] * adj_factor[ok]).astype(np.float32)
        prev_rc[ok] = raw_close[t, ok]

    # Causal unit-normalized turnover (%) & float market cap (亿元)
    tr_pct = np.full((n_t, n_s), np.nan, dtype=np.float32)
    float_mv_yi = np.full((n_t, n_s), np.nan, dtype=np.float32)
    last_mv_sh = np.full(n_s, np.nan, dtype=np.float64)
    snap_mc_yi = np.array(
        [
            float(snap.loc[c, "market_cap"]) / 1e8
            if (c in snap.index and pd.notna(snap.loc[c, "market_cap"]) and float(snap.loc[c, "market_cap"]) > 1e6)
            else np.nan
            for c in codes
        ],
        dtype=np.float32,
    )
    for t in range(n_t):
        trv = tr_raw[t].astype(np.float64)
        ok_tr = traded[t] & np.isfinite(trv) & (trv > 1e-6)
        if np.any(ok_tr):
            med = float(np.median(trv[ok_tr]))
            div = 100.0 if med > 0.30 else 1.0
            dec = trv / div
            good = ok_tr & (dec > 1e-5) & (dec <= 0.95)
            tr_pct[t, good] = (dec[good] * 100.0).astype(np.float32)
            mv_t = amount[t, good] / dec[good] / 1e8
            float_mv_yi[t, good] = mv_t.astype(np.float32)
            last_mv_sh[good] = (mv_t * 1e8) / np.maximum(1e-6, adj_close[t, good])
        miss = traded[t] & (~np.isfinite(float_mv_yi[t])) & np.isfinite(last_mv_sh) & np.isfinite(adj_close[t])
        if np.any(miss):
            float_mv_yi[t, miss] = (last_mv_sh[miss] * adj_close[t, miss] / 1e8).astype(np.float32)
        still_miss = traded[t] & (~np.isfinite(float_mv_yi[t])) & np.isfinite(snap_mc_yi)
        if np.any(still_miss):
            float_mv_yi[t, still_miss] = snap_mc_yi[still_miss]

    # Limit-up / one-word ZT / streak / rolling indicators (all strictly causal <= t)
    lim_pct = np.where(is_st, 5.0, np.where(is_20cm, 20.0, 10.0)).astype(np.float32)
    is_zt = traded & np.isfinite(chg) & (chg >= (lim_pct[None, :] - 0.5))
    is_yz = is_zt & np.isfinite(raw_high) & np.isfinite(raw_low) & (np.abs(raw_high - raw_low) < 1e-5)
    zt_streak = np.zeros((n_t, n_s), dtype=np.int16)
    for t in range(n_t):
        zt_streak[t] = is_zt[t].astype(np.int16) if t == 0 else np.where(is_zt[t], zt_streak[t - 1] + 1, 0)

    def _rmean(arr: np.ndarray, w: int, mp: int) -> np.ndarray:
        out = np.full((n_t, n_s), np.nan, dtype=np.float32)
        for t in range(n_t):
            win = arr[max(0, t - w + 1) : t + 1]
            cnt = np.sum(np.isfinite(win), axis=0)
            ok = cnt >= mp
            if np.any(ok):
                out[t, ok] = np.nanmean(win[:, ok], axis=0)
        return out

    def _rsum(arr: np.ndarray, w: int, mp: int) -> np.ndarray:
        out = np.full((n_t, n_s), np.nan, dtype=np.float32)
        for t in range(n_t):
            win = arr[max(0, t - w + 1) : t + 1]
            cnt = np.sum(np.isfinite(win), axis=0)
            ok = cnt >= mp
            if np.any(ok):
                out[t, ok] = np.nansum(win[:, ok], axis=0)
        return out

    def _rmax(arr: np.ndarray, w: int, mp: int) -> np.ndarray:
        out = np.full((n_t, n_s), np.nan, dtype=np.float32)
        for t in range(n_t):
            win = arr[max(0, t - w + 1) : t + 1]
            cnt = np.sum(np.isfinite(win), axis=0)
            ok = cnt >= mp
            if np.any(ok):
                out[t, ok] = np.nanmax(win[:, ok], axis=0)
        return out

    def _rstd(arr: np.ndarray, w: int, mp: int) -> np.ndarray:
        out = np.full((n_t, n_s), np.nan, dtype=np.float32)
        for t in range(n_t):
            win = arr[max(0, t - w + 1) : t + 1]
            cnt = np.sum(np.isfinite(win), axis=0)
            ok = cnt >= mp
            if np.any(ok):
                out[t, ok] = np.nanstd(win[:, ok], axis=0)
        return out

    ma5 = _rmean(adj_close, 5, 4)
    ma10 = _rmean(adj_close, 10, 7)
    ma20 = _rmean(adj_close, 20, 14)
    amt5 = _rmean(amount, 5, 4)
    vr5 = np.where(amt5 > 0, amount / amt5, np.nan).astype(np.float32)
    high20 = _rmax(adj_high, 20, 12)
    vol20 = _rstd(chg, 20, 12)
    zt_5d = _rsum(is_zt.astype(np.float32), 5, 1)
    cf5 = _rsum(main_flow, 5, 1)
    inflow_r = np.where(np.isfinite(main_flow) & (amount > 0), main_flow / amount * 100.0, np.nan).astype(np.float32)
    cf5_r = np.where(np.isfinite(cf5) & (amt5 > 0), cf5 / (amt5 * 5.0) * 100.0, np.nan).astype(np.float32)

    rng = adj_high - adj_low
    valid_rng = traded & np.isfinite(rng) & (rng > 1e-6)
    pos_div = np.full_like(adj_close, 0.5, dtype=np.float32)
    np.divide(adj_close - adj_low, rng, out=pos_div, where=valid_rng)
    close_pos = np.where(
        valid_rng,
        np.clip(pos_div, 0.0, 1.0),
        np.where(traded & (chg > 0), 1.0, 0.5),
    ).astype(np.float32)

    def _ret_k(k: int) -> np.ndarray:
        out = np.full((n_t, n_s), np.nan, dtype=np.float32)
        if n_t > k:
            pr, cu = adj_close[:-k], adj_close[k:]
            ok = np.isfinite(pr) & (pr > 0) & np.isfinite(cu)
            out[k:][ok] = ((cu[ok] / pr[ok] - 1.0) * 100.0).astype(np.float32)
        return out

    ret5 = _ret_k(5)
    ret10 = _ret_k(10)
    ret20 = _ret_k(20)
    ret30 = _ret_k(30)
    ret20_prev = np.full_like(ret20, np.nan)
    ret20_prev[1:] = ret20[:-1]
    prev_zt = np.zeros_like(is_zt)
    prev_zt[1:] = is_zt[:-1]

    # Industry daily ranking (strictly causal per day t)
    uniq_inds = sorted({x for x in inds if x and x != "其他"})
    ind_to_id = {x: i for i, x in enumerate(uniq_inds)}
    stock_ind_id = np.array([ind_to_id.get(x, -1) for x in inds], dtype=np.int32)
    n_ind = len(uniq_inds)
    ind_members = [np.where((stock_ind_id == i) & (~is_st))[0] for i in range(n_ind)]

    ind_rank = np.full((n_t, n_s), 99, dtype=np.int16)
    ind_med_col = np.zeros((n_t, n_s), dtype=np.float32)
    mkt_med_chg = np.zeros(n_t, dtype=np.float32)
    for t in range(n_t):
        ok_m = traded[t] & (~is_st) & np.isfinite(chg[t])
        if np.any(ok_m):
            mkt_med_chg[t] = float(np.median(chg[t, ok_m]))
        sec_scores = np.full(n_ind, -999.0, dtype=np.float64)
        sec_meds = np.zeros(n_ind, dtype=np.float32)
        for iid, mem in enumerate(ind_members):
            ok_i = mem[ok_m[mem]]
            if len(ok_i) < 5:
                continue
            med_i = float(np.median(chg[t, ok_i]))
            zt_i = int(np.sum(is_zt[t, ok_i]))
            sec_meds[iid] = med_i
            sec_scores[iid] = med_i * 1.4 + zt_i * 0.65
        order_ind = np.argsort(-sec_scores)
        rk_map = np.full(n_ind, 99, dtype=np.int16)
        for rk_pos, iid in enumerate(order_ind, 1):
            if sec_scores[iid] > -900:
                rk_map[iid] = rk_pos
        has_ind = stock_ind_id >= 0
        ind_rank[t, has_ind] = rk_map[stock_ind_id[has_ind]]
        ind_med_col[t, has_ind] = sec_meds[stock_ind_id[has_ind]]

    return {
        "trade_date": trade_date,
        "next_date": next_date,
        "win_dates": win_dates,
        "t_idx": date_to_i[trade_date],
        "next_idx": date_to_i[next_date] if next_date else None,
        "codes": codes,
        "names": names,
        "inds": inds,
        "is_st": is_st,
        "is_688": is_688,
        "is_300": is_300,
        "is_main": is_main,
        "is_20cm": is_20cm,
        "traded": traded,
        "raw_open": raw_open,
        "raw_high": raw_high,
        "raw_low": raw_low,
        "raw_close": raw_close,
        "pre_close": pre_close,
        "adj_close": adj_close,
        "amount": amount,
        "chg": chg,
        "tr_pct": tr_pct,
        "float_mv_yi": float_mv_yi,
        "is_zt": is_zt,
        "is_yz": is_yz,
        "zt_streak": zt_streak,
        "ma5": ma5,
        "ma10": ma10,
        "ma20": ma20,
        "amt5": amt5,
        "vr5": vr5,
        "high20": high20,
        "vol20": vol20,
        "zt_5d": zt_5d,
        "main_flow": main_flow,
        "cf5": cf5,
        "inflow_r": inflow_r,
        "cf5_r": cf5_r,
        "close_pos": close_pos,
        "ret5": ret5,
        "ret10": ret10,
        "ret20": ret20,
        "ret30": ret30,
        "ret20_prev": ret20_prev,
        "bench_returns": bench_returns,
        "prev_zt": prev_zt,
        "ind_rank": ind_rank,
        "ind_med_col": ind_med_col,
        "mkt_med_chg": mkt_med_chg,
    }


def _evaluate_contestant_day(
    bundle: dict[str, Any],
    spec: ContestantSpec,
    t: int,
    universe_mask: np.ndarray,
    exclude_yz: bool,
) -> list[int]:
    """Run one contestant on day `t`, returning up to 5 ranked stock indices (index 0 = 首选, 1..4 = 备选)."""
    base = (
        bundle["traded"][t]
        & (~bundle["is_st"])
        & universe_mask
        & np.isfinite(bundle["chg"][t])
        & np.isfinite(bundle["amount"][t])
        & (bundle["amount"][t] >= 0.8e8)
    )
    if exclude_yz:
        base = base & (~bundle["is_yz"][t])

    chg = bundle["chg"][t]
    amt = bundle["amount"][t]
    mv = bundle["float_mv_yi"][t]
    vr = bundle["vr5"][t]
    tr = bundle["tr_pct"][t]
    ac = bundle["adj_close"][t]
    ma5 = bundle["ma5"][t]
    ma10 = bundle["ma10"][t]
    ma20 = bundle["ma20"][t]
    hi20 = bundle["high20"][t]
    vol20 = bundle["vol20"][t]
    pos = bundle["close_pos"][t]
    r5 = bundle["ret5"][t]
    r20 = bundle["ret20"][t]
    r20p = bundle["ret20_prev"][t]
    zt = bundle["is_zt"][t]
    yz = bundle["is_yz"][t]
    stk = bundle["zt_streak"][t]
    zt5 = bundle["zt_5d"][t]
    pzt = bundle["prev_zt"][t]
    mf = bundle["main_flow"][t]
    cf5 = bundle["cf5"][t]
    ifr = bundle["inflow_r"][t]
    cf5r = bundle["cf5_r"][t]
    irk = bundle["ind_rank"][t]
    imed = bundle["ind_med_col"][t]
    mmed = float(bundle["mkt_med_chg"][t])

    has_mf = np.isfinite(mf)
    mf_pos = (~has_mf) | (mf > 0)
    cf5_pos = (~np.isfinite(cf5)) | (cf5 > 0)
    p = spec.params
    st = spec.style_id

    if st == "first_zt":
        mask = (
            base & (~yz) & mf_pos
            & (chg >= p["min_chg"])
            & (pos >= 0.85)
            & (amt >= 1.2e8)
            & (np.nan_to_num(mv, nan=50.0) <= p["mv_cap"])
            & (np.nan_to_num(r20p, nan=0.0) <= 38.0)
            & (ac >= np.nan_to_num(ma20, nan=0.0))
        )
        ix = np.where(mask)[0]
        if len(ix) == 0:
            return []
        sec_b = np.where(irk[ix] <= 5, 20.0, 0.0)
        if p["rank"] == "flow":
            sc = _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.50 + _pct_rank_1d(chg[ix]) * 0.30 + sec_b
        elif p["rank"] == "vr":
            sc = _pct_rank_1d(np.nan_to_num(vr[ix], nan=1.0)) * 0.50 + _pct_rank_1d(amt[ix]) * 0.30 + sec_b
        else:
            sc = _pct_rank_1d(-np.nan_to_num(r20p[ix], nan=10.0)) * 0.45 + _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.35 + sec_b

    elif st == "relay_board":
        if p["streak_mode"] == "2plus":
            cond = (stk >= 2)
        elif p["streak_mode"] == "zt5_2":
            cond = (np.nan_to_num(zt5, nan=0.0) >= 2.0) & (chg >= 5.0)
        else:
            cond = (zt | (chg >= 8.0)) & (np.nan_to_num(r5, nan=0.0) >= 12.0)
        mask = base & (~yz) & cond & (amt >= 1.5e8) & (irk <= p["sec_top"]) & (pos >= 0.80)
        ix = np.where(mask)[0]
        if len(ix) == 0:
            return []
        if p["rank"] == "flow":
            sc = _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.45 + _pct_rank_1d(stk[ix].astype(np.float64)) * 0.35 + _pct_rank_1d(amt[ix]) * 0.20
        elif p["rank"] == "amt":
            sc = _pct_rank_1d(amt[ix]) * 0.50 + _pct_rank_1d(np.nan_to_num(zt5[ix], nan=0.0)) * 0.30 + _pct_rank_1d(chg[ix]) * 0.20
        else:
            sc = _pct_rank_1d(np.nan_to_num(tr[ix], nan=5.0)) * 0.45 + _pct_rank_1d(np.nan_to_num(zt5[ix], nan=0.0)) * 0.35 + _pct_rank_1d(chg[ix]) * 0.20

    elif st == "mainline_s4":
        lo_c, hi_c = (0.0, 7.5) if p["band"] == "calm" else (2.0, 11.0)
        mask = (
            base & mf_pos & cf5_pos
            & (irk <= p["sec_top"])
            & (amt >= 1.8e8)
            & (chg >= lo_c) & (chg <= hi_c)
            & (ac > np.nan_to_num(ma5, nan=1e9))
            & (ac > np.nan_to_num(ma20, nan=1e9))
            & (np.nan_to_num(r20p, nan=0.0) <= 35.0)
        )
        ix = np.where(mask)[0]
        if len(ix) == 0:
            return []
        if p["rank"] == "cf5":
            sc = _pct_rank_1d(np.nan_to_num(cf5r[ix], nan=0.0)) * 0.65 + _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.35
        elif p["rank"] == "cf1":
            sc = _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.65 + _pct_rank_1d(chg[ix]) * 0.35
        else:
            sc = _pct_rank_1d(np.nan_to_num(cf5r[ix], nan=0.0)) * 0.40 + _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.35 + _pct_rank_1d(pos[ix]) * 0.25

    elif st == "mega_core":
        mask = (
            base
            & (amt >= p["amt_min"] * 1e8)
            & (np.nan_to_num(mf, nan=0.0) >= p["cf_min"] * 1e8)
            & (chg >= 2.5)
            & (pos >= 0.72)
            & (ac >= np.nan_to_num(ma5, nan=0.0))
        )
        ix = np.where(mask)[0]
        if len(ix) == 0:
            return []
        if p["rank"] == "cf1":
            sc = _pct_rank_1d(np.nan_to_num(mf[ix], nan=0.0)) * 0.60 + _pct_rank_1d(chg[ix]) * 0.40
        elif p["rank"] == "chg_amt":
            sc = _pct_rank_1d(amt[ix]) * 0.45 + _pct_rank_1d(chg[ix]) * 0.35 + _pct_rank_1d(pos[ix]) * 0.20
        else:
            sc = _pct_rank_1d(np.nan_to_num(mf[ix], nan=0.0)) * 0.35 + _pct_rank_1d(np.nan_to_num(r20[ix], nan=0.0)) * 0.35 + _pct_rank_1d(chg[ix]) * 0.30

    elif st == "small_launch":
        mask = (
            base & (~yz) & mf_pos
            & (np.nan_to_num(mv, nan=999.0) >= 18.0) & (np.nan_to_num(mv, nan=999.0) <= p["mv_cap"])
            & (np.nan_to_num(vr, nan=0.0) >= p["vr_min"])
            & (chg >= 4.0) & (pos >= 0.78)
            & (np.nan_to_num(r20p, nan=0.0) >= -15.0) & (np.nan_to_num(r20p, nan=0.0) <= 22.0)
        )
        ix = np.where(mask)[0]
        if len(ix) == 0:
            return []
        if p["rank"] == "vr_flow":
            sc = _pct_rank_1d(np.nan_to_num(vr[ix], nan=1.0)) * 0.45 + _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.40 + _pct_rank_1d(chg[ix]) * 0.15
        elif p["rank"] == "low_r20":
            sc = _pct_rank_1d(-np.nan_to_num(r20p[ix], nan=0.0)) * 0.45 + _pct_rank_1d(np.nan_to_num(vr[ix], nan=1.0)) * 0.35 + _pct_rank_1d(chg[ix]) * 0.20
        else:
            sc = _pct_rank_1d(chg[ix]) * 0.50 + _pct_rank_1d(np.nan_to_num(vr[ix], nan=1.0)) * 0.30 + _pct_rank_1d(-np.nan_to_num(mv[ix], nan=60.0)) * 0.20

    elif st == "first_yin":
        ma_ref = ma5 if p["ma_guard"] == "ma5" else ma10
        if p["mode"] == "fanbao":
            cond = (np.nan_to_num(zt5, nan=0.0) >= 1.0) & (~pzt) & (chg >= 4.5) & (pos >= 0.80)
        elif p["mode"] == "dip_hold":
            cond = pzt & (~zt) & (chg >= -5.5) & (chg <= 3.0) & (pos >= 0.45)
        else:
            cond = (np.nan_to_num(zt5, nan=0.0) >= 1.0) & (chg >= 2.0) & (pos >= 0.72)
        mask = base & cond & (amt >= 1.5e8) & (ac >= np.nan_to_num(ma_ref, nan=1e9))
        ix = np.where(mask)[0]
        if len(ix) == 0:
            return []
        sec_b = np.where(irk[ix] <= 6, 22.0, 0.0)
        if p["rank"] == "pos":
            sc = _pct_rank_1d(pos[ix]) * 0.45 + _pct_rank_1d(chg[ix]) * 0.35 + _pct_rank_1d(amt[ix]) * 0.20
        elif p["rank"] == "flow":
            sc = _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.55 + _pct_rank_1d(pos[ix]) * 0.25 + _pct_rank_1d(amt[ix]) * 0.20
        else:
            sc = _pct_rank_1d(chg[ix]) * 0.40 + _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.35 + sec_b

    elif st == "breakout_hi":
        ratio_hi = np.where(np.isfinite(hi20) & (hi20 > 0), ac / hi20, 0.0)
        mask = (
            base & mf_pos
            & (ratio_hi >= p["dist_hi"])
            & (np.nan_to_num(vr, nan=0.0) >= p["vr_min"])
            & (chg >= 3.0) & (pos >= 0.78)
            & (ac > np.nan_to_num(ma5, nan=1e9))
            & (ac > np.nan_to_num(ma20, nan=1e9))
        )
        ix = np.where(mask)[0]
        if len(ix) == 0:
            return []
        if p["rank"] == "chg_pos":
            sc = _pct_rank_1d(chg[ix]) * 0.45 + _pct_rank_1d(pos[ix]) * 0.35 + _pct_rank_1d(np.nan_to_num(vr[ix], nan=1.0)) * 0.20
        elif p["rank"] == "flow":
            sc = _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.50 + _pct_rank_1d(np.nan_to_num(cf5r[ix], nan=0.0)) * 0.30 + _pct_rank_1d(chg[ix]) * 0.20
        else:
            sc = _pct_rank_1d(-np.nan_to_num(vol20[ix], nan=4.0)) * 0.40 + _pct_rank_1d(chg[ix]) * 0.35 + _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.25

    else:  # anti_fall
        alpha_d = chg - mmed
        alpha_sec = chg - imed
        if p["alpha_mode"] == "day_alpha":
            cond = (alpha_d >= 5.0)
        elif p["alpha_mode"] == "r5_alpha":
            cond = (np.nan_to_num(r5, nan=-99.0) >= 8.0) & (chg >= 2.0)
        else:
            cond = (alpha_sec >= 4.0) & (irk <= 8)
        mask = base & cond & (ac >= np.nan_to_num(ma5, nan=1e9)) & (pos >= 0.72)
        if p["cf_req"]:
            mask = mask & mf_pos
        ix = np.where(mask)[0]
        if len(ix) == 0:
            return []
        if p["rank"] == "alpha":
            sc = _pct_rank_1d(alpha_d[ix]) * 0.55 + _pct_rank_1d(alpha_sec[ix]) * 0.45
        elif p["rank"] == "flow":
            sc = _pct_rank_1d(np.nan_to_num(ifr[ix], nan=0.0)) * 0.55 + _pct_rank_1d(alpha_d[ix]) * 0.45
        else:
            sc = _pct_rank_1d(pos[ix]) * 0.40 + _pct_rank_1d(alpha_d[ix]) * 0.35 + _pct_rank_1d(amt[ix]) * 0.25

    # Deterministic tie-breaking by score desc, stock code asc (codes are already sorted!)
    order = np.argsort(-sc, kind="mergesort")[:5]
    return [int(ix[k]) for k in order]


def _get_cached_bundle(engine: Engine, trade_date: str, all_dates_desc: list[str], force: bool = False) -> dict[str, Any]:
    latest = all_dates_desc[0] if all_dates_desc else trade_date
    key = f"{trade_date}|{latest}"
    ttl = _PANEL_TTL_LATEST if trade_date == latest else _PANEL_TTL_HIST
    now = monotonic()
    if not force:
        with _PANEL_CACHE_LOCK:
            hit = _PANEL_CACHE.get(key)
            if hit is not None and (now - hit[0]) < ttl:
                _PANEL_CACHE.move_to_end(key)
                return hit[1]
    bundle = _build_day_snapshot_bundle(engine, trade_date, all_dates_desc)
    with _PANEL_CACHE_LOCK:
        _PANEL_CACHE[key] = (now, bundle)
        _PANEL_CACHE.move_to_end(key)
        while len(_PANEL_CACHE) > _PANEL_CACHE_MAX:
            _PANEL_CACHE.popitem(last=False)
    return bundle


def _safe_round(val: Any, nd: int = 2) -> float | None:
    try:
        f = float(val)
        return round(f, nd) if math.isfinite(f) else None
    except Exception:
        return None


def build_popularity_board(
    engine: Engine,
    *,
    requested_date: str | None = None,
    scope: str = "all",          # "all" | "non688" | "mainboard"
    contestant_mode: str = "all",# "all" | "hot"
    style_filter: str = "all",   # "all" | style_id
    exclude_yz: bool = False,
    limit: int = 30,
    force: bool = False,
) -> dict[str, Any]:
    """Compute the full 144-Model Consensus Popularity Board + Real Next-Day Settlement."""
    all_dates_desc = _load_recent_trading_dates(engine, limit=90)
    if not all_dates_desc:
        raise ValueError("尚无可用交易日行情数据")
    target_date = requested_date if (requested_date and requested_date in all_dates_desc) else all_dates_desc[0]
    latest = all_dates_desc[0]
    res_key = f"{target_date}|{latest}|{scope}|{contestant_mode}|{style_filter}|{int(exclude_yz)}|{limit}"
    res_ttl = _PANEL_TTL_LATEST if target_date == latest else _PANEL_TTL_HIST
    now_ts = monotonic()
    if not force:
        with _PANEL_CACHE_LOCK:
            hit = _RESULT_CACHE.get(res_key)
            if hit is not None and (now_ts - hit[0]) < res_ttl:
                _RESULT_CACHE.move_to_end(res_key)
                return hit[1]
    bundle = _get_cached_bundle(engine, target_date, all_dates_desc, force=force)

    t_idx = int(bundle["t_idx"])
    next_idx = bundle["next_idx"]

    if scope == "mainboard":
        univ = bundle["is_main"]
    elif scope == "non688":
        univ = bundle["is_main"] | bundle["is_300"]
    else:
        univ = np.ones(len(bundle["codes"]), dtype=bool)

    # 1) Compute strictly causal 10-session rolling real next-day settlement per contestant
    #    ONLY uses signals on days [t_idx-10 .. t_idx-1] whose next-day close is <= t_idx!
    lookback_start = max(1, t_idx - 10)
    hist_indices = list(range(lookback_start, t_idx))
    c_stats: dict[str, dict[str, Any]] = {}
    recent_daily_board_stats: list[dict[str, Any]] = []

    # Pre-collect contestant rolling returns (10d + recent 5d) AND daily Top-3 consensus settlement
    per_c_rets: dict[str, list[float]] = {c.cid: [] for c in CONTESTANTS}
    per_c_rets_5d: dict[str, list[float]] = {c.cid: [] for c in CONTESTANTS}
    per_c_prim_rets: dict[str, list[float]] = {c.cid: [] for c in CONTESTANTS}
    recent_5d_cutoff = max(lookback_start, t_idx - 5)

    for ht in hist_indices:
        h_next = ht + 1
        in_5d = ht >= recent_5d_cutoff
        votes_h: dict[int, list[int]] = {}  # si -> [total, primary]
        for spec in CONTESTANTS:
            picks = _evaluate_contestant_day(bundle, spec, ht, univ, exclude_yz)
            if not picks:
                continue
            for rank_pos, si in enumerate(picks):
                vc = votes_h.get(si)
                if vc is None:
                    votes_h[si] = [1, 1 if rank_pos == 0 else 0]
                else:
                    vc[0] += 1
                    if rank_pos == 0:
                        vc[1] += 1
                if bundle["traded"][h_next, si] and np.isfinite(bundle["chg"][h_next, si]):
                    r_next = float(bundle["chg"][h_next, si])
                    per_c_rets[spec.cid].append(r_next)
                    if in_5d:
                        per_c_rets_5d[spec.cid].append(r_next)
                    if rank_pos == 0:
                        per_c_prim_rets[spec.cid].append(r_next)

        if votes_h:
            ranked_h = sorted(votes_h.items(), key=lambda kv: (-kv[1][0], -kv[1][1], bundle["codes"][kv[0]]))
            top3 = ranked_h[:3]
            t3_rets = [float(bundle["chg"][h_next, si]) for si, _ in top3 if bundle["traded"][h_next, si] and np.isfinite(bundle["chg"][h_next, si])]
            t1_si = top3[0][0]
            t1_ret = float(bundle["chg"][h_next, t1_si]) if (bundle["traded"][h_next, t1_si] and np.isfinite(bundle["chg"][h_next, t1_si])) else None
            recent_daily_board_stats.append({
                "signal_date": bundle["win_dates"][ht],
                "settle_date": bundle["win_dates"][h_next],
                "top1_code": bundle["codes"][t1_si],
                "top1_name": bundle["names"][t1_si],
                "top1_votes": top3[0][1][0],
                "top1_next_pct": _safe_round(t1_ret, 2),
                "top3_avg_next_pct": _safe_round(float(np.mean(t3_rets)), 2) if t3_rets else None,
            })

    hot_count = 0
    for spec in CONTESTANTS:
        arr = per_c_rets[spec.cid]
        arr5 = per_c_rets_5d[spec.cid]
        parr = per_c_prim_rets[spec.cid]
        n_tr = len(arr)
        avg_r = float(np.mean(arr)) if n_tr else None
        avg_r5 = float(np.mean(arr5)) if arr5 else None
        wr = float(np.mean([x > 0 for x in arr]) * 100.0) if n_tr else None
        wr5 = float(np.mean([x > 0 for x in arr5]) * 100.0) if arr5 else None
        p_avg = float(np.mean(parr)) if parr else None
        is_hot = bool(n_tr >= 5 and avg_r is not None and avg_r > 0.0)
        if is_hot:
            hot_count += 1
        c_stats[spec.cid] = {
            "cid": spec.cid,
            "name": spec.name,
            "style_id": spec.style_id,
            "style_name": spec.style_name,
            "rule_summary": spec.rule_summary,
            "recent_n": n_tr,
            "recent_avg_pct": _safe_round(avg_r, 2),
            "recent_5d_avg_pct": _safe_round(avg_r5, 2),
            "recent_primary_avg_pct": _safe_round(p_avg, 2),
            "recent_win_rate": _safe_round(wr, 1),
            "recent_5d_win_rate": _safe_round(wr5, 1),
            "is_hot": is_hot,
        }

    # 2) Run target_date voting with active filters
    active_contestants = [
        c for c in CONTESTANTS
        if (style_filter == "all" or c.style_id == style_filter)
        and (contestant_mode != "hot" or c_stats[c.cid]["is_hot"])
    ]
    # Fallback gracefully if hot filter yields 0 on extreme bear stretches
    hot_fallback = False
    if contestant_mode == "hot" and not active_contestants:
        active_contestants = [c for c in CONTESTANTS if style_filter == "all" or c.style_id == style_filter]
        hot_fallback = True

    votes_map: dict[int, list[dict[str, Any]]] = {}
    primary_cnt: dict[int, int] = {}
    active_voters = 0

    for spec in active_contestants:
        picks = _evaluate_contestant_day(bundle, spec, t_idx, univ, exclude_yz)
        if picks:
            active_voters += 1
        for rank_pos, si in enumerate(picks):
            is_prim = rank_pos == 0
            st_c = c_stats[spec.cid]
            votes_map.setdefault(si, []).append({
                "cid": spec.cid,
                "name": spec.name,
                "style_id": spec.style_id,
                "style_name": spec.style_name,
                "style_short": STYLE_MAP[spec.style_id]["short"],
                "style_color": STYLE_MAP[spec.style_id]["color"],
                "is_primary": is_prim,
                "rank_in_pick": rank_pos + 1,
                "rule_summary": spec.rule_summary,
                "recent_avg_pct": st_c["recent_avg_pct"],
                "recent_win_rate": st_c["recent_win_rate"],
                "is_hot": st_c["is_hot"],
            })
            if is_prim:
                primary_cnt[si] = primary_cnt.get(si, 0) + 1

    # Exact screenshot tie-break: votes desc -> primary_votes desc -> stock code asc
    ranked_sis = sorted(
        votes_map.keys(),
        key=lambda si: (-len(votes_map[si]), -primary_cnt.get(si, 0), bundle["codes"][si]),
    )
    max_votes = len(votes_map[ranked_sis[0]]) if ranked_sis else 1

    from server.engine.market_behavior_engine import benchmark_index_for_stock, evaluate_regulatory_anomaly

    bench_returns = bundle.get("bench_returns") or {}
    ret30_mat = bundle.get("ret30")
    items: list[dict[str, Any]] = []
    for rk, si in enumerate(ranked_sis[:limit], 1):
        voters = votes_map[si]
        voters.sort(key=lambda v: (not v["is_primary"], -(v["recent_avg_pct"] if v["recent_avg_pct"] is not None else -99.0), v["cid"]))
        code = bundle["codes"][si]
        is688 = bool(bundle["is_688"][si])
        is300 = bool(bundle["is_300"][si])
        board_label = "科创688(需50万)" if is688 else ("创业300" if is300 else "主板")
        b_code, _ = benchmark_index_for_stock(code)
        bm = bench_returns.get(b_code) or {"ret_10d": 0.0, "ret_30d": 0.0}
        r10_v = _safe_round(bundle["ret10"][t_idx, si], 2)
        r30_v = _safe_round(ret30_mat[t_idx, si], 2) if ret30_mat is not None else None
        reg_anom = evaluate_regulatory_anomaly(code, r10_v, r30_v, bm.get("ret_10d", 0.0), bm.get("ret_30d", 0.0))

        # Real next-day settlement (STRICTLY null when trade_date is latest session!)
        next_close_pct = None
        next_high_pct = None
        next_open_pct = None
        if next_idx is not None and bundle["traded"][next_idx, si]:
            next_close_pct = _safe_round(bundle["chg"][next_idx, si], 2)
            pc_n = float(bundle["pre_close"][next_idx, si])
            if np.isfinite(pc_n) and pc_n > 0:
                hi_n = float(bundle["raw_high"][next_idx, si])
                op_n = float(bundle["raw_open"][next_idx, si])
                if np.isfinite(hi_n):
                    next_high_pct = _safe_round((hi_n / pc_n - 1.0) * 100.0, 2)
                if np.isfinite(op_n):
                    next_open_pct = _safe_round((op_n / pc_n - 1.0) * 100.0, 2)

        # Style distribution breakdown for this stock
        style_dist: dict[str, int] = {}
        for v in voters:
            style_dist[v["style_short"]] = style_dist.get(v["style_short"], 0) + 1
        top_styles = sorted(style_dist.items(), key=lambda kv: -kv[1])[:3]

        items.append({
            "rank": rk,
            "code": code,
            "name": bundle["names"][si],
            "industry": bundle["inds"][si],
            "board_label": board_label,
            "buyable_5w": not is688,
            "is_one_word_zt": bool(bundle["is_yz"][t_idx, si]),
            "is_zt": bool(bundle["is_zt"][t_idx, si]),
            "zt_streak": int(bundle["zt_streak"][t_idx, si]),
            "votes": len(voters),
            "primary_votes": primary_cnt.get(si, 0),
            "backup_votes": len(voters) - primary_cnt.get(si, 0),
            "bar_pct": round(len(voters) / max(1, max_votes) * 100.0, 1),
            "close": _safe_round(bundle["raw_close"][t_idx, si], 2),
            "change_pct": _safe_round(bundle["chg"][t_idx, si], 2),
            "amount_yi": _safe_round(float(bundle["amount"][t_idx, si]) / 1e8, 2),
            "float_mv_yi": _safe_round(bundle["float_mv_yi"][t_idx, si], 1),
            "turnover_pct": _safe_round(bundle["tr_pct"][t_idx, si], 2),
            "vol_ratio5": _safe_round(bundle["vr5"][t_idx, si], 2),
            "main_inflow_yi": _safe_round(float(bundle["main_flow"][t_idx, si]) / 1e8, 2) if np.isfinite(bundle["main_flow"][t_idx, si]) else None,
            "cf5_yi": _safe_round(float(bundle["cf5"][t_idx, si]) / 1e8, 2) if np.isfinite(bundle["cf5"][t_idx, si]) else None,
            "ind_rank": int(bundle["ind_rank"][t_idx, si]) if int(bundle["ind_rank"][t_idx, si]) < 90 else None,
            "next_close_pct": next_close_pct,
            "next_high_pct": next_high_pct,
            "next_open_pct": next_open_pct,
            "regulatory_anomaly": reg_anom,
            "top_styles": [{"name": k, "count": v} for k, v in top_styles],
            "voters": voters,
        })

    # Same-day settlement summary (for historical dates)
    settled_summary = None
    if next_idx is not None and items:
        top3_r = [x["next_close_pct"] for x in items[:3] if x["next_close_pct"] is not None]
        top10_r = [x["next_close_pct"] for x in items[:10] if x["next_close_pct"] is not None]
        top10_hi = [x["next_high_pct"] for x in items[:10] if x["next_high_pct"] is not None]
        settled_summary = {
            "next_trade_date": bundle["next_date"],
            "top3_avg_close_pct": _safe_round(float(np.mean(top3_r)), 2) if top3_r else None,
            "top10_avg_close_pct": _safe_round(float(np.mean(top10_r)), 2) if top10_r else None,
            "top10_avg_high_pct": _safe_round(float(np.mean(top10_hi)), 2) if top10_hi else None,
            "top10_win_rate": _safe_round(float(np.mean([x > 0 for x in top10_r]) * 100.0), 1) if top10_r else None,
        }

    # Style leaderboard (10-day + 5-day rolling real average next-day return per style)
    style_summary = []
    for st in STYLE_CATALOG:
        sid = st["id"]
        sub_c = [c_stats[c.cid] for c in CONTESTANTS if c.style_id == sid]
        avgs = [x["recent_avg_pct"] for x in sub_c if x["recent_avg_pct"] is not None]
        avgs5 = [x["recent_5d_avg_pct"] for x in sub_c if x["recent_5d_avg_pct"] is not None]
        wrs = [x["recent_win_rate"] for x in sub_c if x["recent_win_rate"] is not None]
        wrs5 = [x["recent_5d_win_rate"] for x in sub_c if x["recent_5d_win_rate"] is not None]
        a10 = _safe_round(float(np.mean(avgs)), 2) if avgs else None
        a5 = _safe_round(float(np.mean(avgs5)), 2) if avgs5 else None
        delta = _safe_round(a5 - a10, 2) if (a5 is not None and a10 is not None) else None
        style_summary.append({
            "id": sid,
            "name": st["name"],
            "short": st["short"],
            "color": st["color"],
            "desc": st["desc"],
            "count": len(sub_c),
            "hot_count": sum(1 for x in sub_c if x["is_hot"]),
            "avg_next_pct": a10,
            "avg_next_5d_pct": a5,
            "momentum_delta_pct": delta,
            "avg_win_rate": _safe_round(float(np.mean(wrs)), 1) if wrs else None,
            "avg_win_rate_5d": _safe_round(float(np.mean(wrs5)), 1) if wrs5 else None,
        })
    style_summary.sort(key=lambda x: -(x["avg_next_pct"] if x["avg_next_pct"] is not None else -99.0))

    # 10-day consensus rolling summary
    t3_hist = [x["top3_avg_next_pct"] for x in recent_daily_board_stats if x["top3_avg_next_pct"] is not None]
    t1_hist = [x["top1_next_pct"] for x in recent_daily_board_stats if x["top1_next_pct"] is not None]
    rolling_10d = {
        "sessions": len(recent_daily_board_stats),
        "top1_avg_next_pct": _safe_round(float(np.mean(t1_hist)), 2) if t1_hist else None,
        "top1_win_rate": _safe_round(float(np.mean([x > 0 for x in t1_hist]) * 100.0), 1) if t1_hist else None,
        "top3_avg_next_pct": _safe_round(float(np.mean(t3_hist)), 2) if t3_hist else None,
        "top3_win_rate": _safe_round(float(np.mean([x > 0 for x in t3_hist]) * 100.0), 1) if t3_hist else None,
        "daily": list(reversed(recent_daily_board_stats)),
    }

    payload = {
        "trade_date": target_date,
        "next_trade_date": bundle["next_date"],
        "is_settled": bundle["next_date"] is not None,
        "available_dates": all_dates_desc[:60],
        "scope": scope,
        "contestant_mode": contestant_mode,
        "hot_fallback": hot_fallback,
        "style_filter": style_filter,
        "exclude_yz": exclude_yz,
        "total_contestants": len(CONTESTANTS),
        "active_contestants": len(active_contestants),
        "voting_contestants": active_voters,
        "hot_contestants": hot_count,
        "total_nominated_stocks": len(ranked_sis),
        "subtitle": (
            f"{len(active_contestants)} 位量化模型选手 · 每人最多 5 只，含备选。"
            "点击股票查看投票名单与近10日真实战绩，同票数优先看首选人数，再按代码排序。"
        ),
        "settlement_banner": (
            f"信号日 {target_date} · 次日收盘涨幅 · 已按 {bundle['next_date']} 真实收盘结算"
            if bundle["next_date"]
            else f"信号日 {target_date} · 次日收盘涨幅 · 待下一交易日收盘结算"
        ),
        "settled_summary": settled_summary,
        "rolling_10d": rolling_10d,
        "styles": style_summary,
        "items": items,
    }
    with _PANEL_CACHE_LOCK:
        _RESULT_CACHE[res_key] = (monotonic(), payload)
        _RESULT_CACHE.move_to_end(res_key)
        while len(_RESULT_CACHE) > _RESULT_CACHE_MAX:
            _RESULT_CACHE.popitem(last=False)
    return payload
