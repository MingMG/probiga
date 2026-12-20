# -*- coding: utf-8 -*-
"""Unified Four-Lane Strategy Engine, Auction Gate, Handoffs & Fillable Scorecard.

Strictly consumes ``MarketTruthSnapshot`` (never computes its own emotion or
mainlines) and is completely decoupled from ``strategy_governance_daily``.
Zero-DDL persistence via ``st_strategy_center_config``:
  - ``_daily_action_pool``: rolling 60 trading-day 4-lane pools
  - ``_battle_chain_scorecard``: dual-metric (ALL vs FILLABLE) 1/3/5/10d scorecard
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta
import json
import math
import statistics
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.engine.market_truth import (
    _kv_read,
    _kv_write,
    _recent_trade_dates,
    canonical_truth_hash,
    load_market_truth,
)

POOL_SCHEMA = "probiga.daily-action-pool.v1"
SCORECARD_SCHEMA = "probiga.four-lane-scorecard.v1"
ACTION_POOL_KEY = "_daily_action_pool"
SCORECARD_KEY = "_battle_chain_scorecard"
MAX_POOL_DAYS = 60
SHANGHAI = ZoneInfo("Asia/Shanghai")

LANE_META: dict[str, dict[str, str]] = {
    "short_term": {
        "name": "短线",
        "hold_rule": "持有 1–3 个交易日；次日重点看竞价与早盘30分钟承接",
        "exit_rule": "次日不板或破分时均线/昨涨停实体中位果断兑现；硬止损 -5%（20cm -7%）",
    },
    "swing": {
        "name": "波段",
        "hold_rule": "持有 3–10 个交易日；沿 5/10 日线持有，不做无效盘中T",
        "exit_rule": "有效跌破 10 日线或回踩低点止损；硬止损 -6%；盈亏比 ≥2:1 或放量滞涨分批止盈",
    },
    "main_wave": {
        "name": "主升浪",
        "hold_rule": "持有 5–20 个交易日；不破趋势生命线锁仓跟随",
        "exit_rule": "有效跌破 5 日线减半、跌破 10 日线清仓；高位巨量长上影直接止盈；硬止损 -7%",
    },
    "mainline": {
        "name": "主线",
        "hold_rule": "跟随主线周期：启动/发酵持有，高潮减仓",
        "exit_rule": "主线进入退潮无条件退出；个股逆势破 5 日线优先换出",
    },
}


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _limit_ratio(code: str, name: str = "") -> float:
    c = str(code or "").strip()
    n = str(name or "").upper()
    if "ST" in n:
        return 1.05
    if c.startswith(("300", "301", "688", "689")):
        return 1.20
    if c.startswith(("8", "4", "92")):
        return 1.30
    return 1.10


def _no_chase_cap_pct(code: str) -> float:
    return 12.0 if str(code).startswith(("30", "68")) else 7.0


def _hard_stop_price(close: float, lane: str, code: str) -> float:
    if lane == "short_term":
        pct = 0.07 if str(code).startswith(("30", "68")) else 0.05
    elif lane == "swing":
        pct = 0.06
    elif lane == "main_wave":
        pct = 0.07
    else:
        pct = 0.06
    return round(close * (1.0 - pct), 2)


def _make_candidate(
    *,
    lane: str,
    stock_code: str,
    stock_name: str,
    industry: str,
    close: float,
    change_pct: float,
    amount_yi: float,
    net_inflow_yi: float,
    role: str,
    entry_rule: str,
    mainline_name: str = "",
    score: float = 0.0,
    watch_only: bool = False,
) -> dict[str, Any]:
    meta = LANE_META[lane]
    cap_pct = _no_chase_cap_pct(stock_code)
    return {
        "lane": lane,
        "lane_name": meta["name"],
        "stock_code": stock_code,
        "stock_name": stock_name,
        "industry": industry,
        "mainline_name": mainline_name,
        "role": role,
        "close": round(close, 2),
        "change_pct": round(change_pct, 2),
        "amount_yi": round(amount_yi, 2),
        "net_inflow_yi": round(net_inflow_yi, 2),
        "score": round(score, 1),
        "no_chase_price": round(close * (1.0 + cap_pct / 100.0), 2),
        "no_chase_pct": cap_pct,
        "hard_stop_price": _hard_stop_price(close, lane, stock_code),
        "entry_rule": entry_rule,
        "hold_rule": meta["hold_rule"],
        "exit_rule": meta["exit_rule"],
        "watch_only": watch_only,
        "auction_status": "WATCH_ONLY" if watch_only else "PENDING_AUCTION",
        "auction_note": "弱势防守观察，不建议主动开仓" if watch_only else "待 09:26 竞价确认",
    }


def _fetch_universe_bars(engine: Engine, trade_date: str) -> tuple[dict[str, dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    """Load recent 25 trading days of daily bars for active liquid A-shares (>=1.5亿 today)."""
    tds = _recent_trade_dates(engine, trade_date, limit=25)
    start_d = tds[0] if tds else (date.fromisoformat(trade_date) - timedelta(days=38)).isoformat()

    with engine.connect() as conn:
        today_rows = conn.execute(
            text(
                """
                SELECT k.stock_code, COALESCE(s.short_name, k.stock_code) AS short_name,
                       COALESCE(s.industry, '') AS industry,
                       k.open, k.high, k.low, k.close, k.pre_close, k.change_pct, k.volume, k.amount,
                       COALESCE(f.main_net_inflow, s.main_net_inflow, 0) AS main_net_inflow,
                       COALESCE(s.turnover_ratio, 0) AS turnover_ratio
                  FROM sm_stock_kline k
                  LEFT JOIN sm_stock_snapshot s ON s.stock_code = k.stock_code
                  LEFT JOIN sm_stock_capital_flow_daily f
                    ON f.stock_code = k.stock_code AND f.trade_date = k.trade_date
                 WHERE k.k_type = 1 AND k.adjust_type = 0
                   AND k.trade_date = :d
                   AND k.close > 2.0
                   AND k.amount >= 150000000
                """
            ),
            {"d": trade_date},
        ).fetchall()

        today_map: dict[str, dict[str, Any]] = {}
        for r in today_rows:
            code = str(r[0])
            name = str(r[1] or code)
            if not code.startswith(("00", "30", "60", "68")) or "ST" in name.upper():
                continue
            today_map[code] = {
                "stock_code": code,
                "stock_name": name,
                "industry": str(r[2] or ""),
                "open": float(r[3] or 0),
                "high": float(r[4] or 0),
                "low": float(r[5] or 0),
                "close": float(r[6] or 0),
                "pre_close": float(r[7] or 0),
                "change_pct": float(r[8] or 0),
                "volume": float(r[9] or 0),
                "amount": float(r[10] or 0),
                "amount_yi": float(r[10] or 0) / 1e8,
                "net_inflow_yi": float(r[11] or 0) / 1e8,
                "turnover_ratio": float(r[12] or 0),
            }

        # Top 450 most liquid stocks for multi-day technical features (fast & bounded)
        liquid_codes = [
            x["stock_code"]
            for x in sorted(today_map.values(), key=lambda i: i["amount"], reverse=True)[:450]
        ]
        hist_by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
        if liquid_codes:
            for i in range(0, len(liquid_codes), 200):
                chunk = liquid_codes[i:i + 200]
                ph = ",".join(f":c{j}" for j in range(len(chunk)))
                params = {"s": start_d, "e": trade_date, **{f"c{j}": c for j, c in enumerate(chunk)}}
                h_rows = conn.execute(
                    text(
                        f"""
                        SELECT stock_code, trade_date, open, high, low, close, volume, amount, change_pct
                          FROM sm_stock_kline
                         WHERE k_type = 1 AND adjust_type = 0
                           AND trade_date BETWEEN :s AND :e
                           AND stock_code IN ({ph})
                         ORDER BY stock_code, trade_date ASC
                        """
                    ),
                    params,
                ).fetchall()
                for sc, td_v, op, hi, lo, cl, vol, amt, pct in h_rows:
                    hist_by_code[str(sc)].append(
                        {
                            "date": str(td_v)[:10],
                            "open": float(op or 0),
                            "high": float(hi or 0),
                            "low": float(lo or 0),
                            "close": float(cl or 0),
                            "volume": float(vol or 0),
                            "amount": float(amt or 0),
                            "change_pct": float(pct or 0),
                        }
                    )
    return today_map, hist_by_code


def build_four_lane_pool(
    engine: Engine,
    market_truth: Mapping[str, Any] | None = None,
    *,
    trade_date: str | None = None,
    persist: bool = True,
    force: bool = False,
) -> dict[str, Any]:
    """Generate the unified 4-lane daily action pool from MarketTruthSnapshot."""
    truth = dict(market_truth) if market_truth else load_market_truth(engine, trade_date=trade_date)
    td = str(truth.get("trade_date") or trade_date or "")
    if not td or truth.get("status") != "READY":
        return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": td, "lanes": {}}

    hist_doc = _kv_read(engine, ACTION_POOL_KEY) or {"schema": POOL_SCHEMA, "by_date": {}}
    by_date: dict[str, dict[str, Any]] = dict(hist_doc.get("by_date") or {})
    if not force and td in by_date and by_date[td].get("truth_hash") == truth.get("truth_hash"):
        return by_date[td]

    sentiment = truth.get("sentiment") or {}
    cycle = str(sentiment.get("cycle") or "EBB")
    gate = truth.get("no_trade_gate") or {}
    no_trade = bool(gate.get("no_trade"))
    frozen_lanes = set(gate.get("frozen_lanes") or [])
    mainlines = list(truth.get("mainlines") or [])
    active_mainlines = [m for m in mainlines if m.get("stage") in {"START", "FERMENT"}]

    today_map, hist_by_code = _fetch_universe_bars(engine, td)

    # Pre-index active mainline stock codes
    mainline_code_to_name: dict[str, str] = {}
    for ml in active_mainlines:
        for grp in ("leaders", "mid_caps", "low_catchups"):
            for item in ml.get(grp) or []:
                mainline_code_to_name.setdefault(str(item["stock_code"]), str(ml["name"]))

    lanes: dict[str, list[dict[str, Any]]] = {
        "short_term": [],
        "swing": [],
        "main_wave": [],
        "mainline": [],
    }
    lane_notes: dict[str, str] = {}

    # 1. MAINLINE lane (strictly from MarketTruthSnapshot active START/FERMENT mainlines)
    if no_trade or "mainline" in frozen_lanes:
        lane_notes["mainline"] = "已冻结（触发今日不宜出手门禁）"
    elif not active_mainlines:
        lane_notes["mainline"] = "今日无处于启动/发酵期的主线，本池留空"
    else:
        seen_ml: set[str] = set()
        for ml in active_mainlines[:3]:
            ml_name = str(ml["name"])
            picks = (
                [("高标龙头", s) for s in (ml.get("leaders") or [])[:1]]
                + [("趋势中军", s) for s in (ml.get("mid_caps") or [])[:1]]
                + [("低位补涨", s) for s in (ml.get("low_catchups") or [])[:1]]
            )
            for role, s in picks:
                sc = str(s["stock_code"])
                if sc in seen_ml or len(lanes["mainline"]) >= 5:
                    continue
                seen_ml.add(sc)
                base = today_map.get(sc, {})
                lanes["mainline"].append(
                    _make_candidate(
                        lane="mainline",
                        stock_code=sc,
                        stock_name=str(s.get("stock_name") or base.get("stock_name") or sc),
                        industry=str(base.get("industry") or ml_name),
                        close=float(s.get("close") or base.get("close") or 0),
                        change_pct=float(s.get("change_pct") or base.get("change_pct") or 0),
                        amount_yi=float(s.get("amount_yi") or base.get("amount_yi") or 0),
                        net_inflow_yi=float(s.get("net_inflow_yi") or base.get("net_inflow_yi") or 0),
                        role=f"{ml_name}·{role}",
                        entry_rule="09:26 竞价承接确认（高开 ≤5% 优先，禁追一字板/过高开盘）",
                        mainline_name=ml_name,
                        score=float(ml.get("score") or 70.0),
                    )
                )
        lane_notes["mainline"] = f"聚焦 {len(active_mainlines)} 条启动/发酵主线核心标的"

    # Compute multi-day indicators for liquid universe
    short_cands: list[dict[str, Any]] = []
    swing_cands: list[dict[str, Any]] = []
    wave_cands: list[dict[str, Any]] = []

    for code, bars in hist_by_code.items():
        if len(bars) < 20 or code not in today_map:
            continue
        t = today_map[code]
        closes = [b["close"] for b in bars if b["close"] > 0]
        vols = [b["volume"] for b in bars]
        if len(closes) < 20:
            continue
        cl = t["close"]
        ma5 = sum(closes[-5:]) / 5.0
        ma10 = sum(closes[-10:]) / 10.0
        ma20 = sum(closes[-20:]) / 20.0
        avg_vol5 = (sum(vols[-6:-1]) / 5.0) if len(vols) >= 6 else (vols[-1] or 1.0)
        vol_ratio = (vols[-1] / avg_vol5) if avg_vol5 > 0 else 1.0
        chg_5d = ((cl / closes[-6]) - 1.0) * 100.0 if len(closes) >= 6 and closes[-6] > 0 else 0.0
        chg_3d = ((cl / closes[-4]) - 1.0) * 100.0 if len(closes) >= 4 and closes[-4] > 0 else 0.0
        high_20d_prev = max(b["high"] for b in bars[-20:-1])
        boards_6d = sum(1 for b in bars[-6:] if b["change_pct"] >= (19.5 if code.startswith(("30", "68")) else 9.5))
        in_ml = code in mainline_code_to_name
        ml_name = mainline_code_to_name.get(code, "")

        # 2. SHORT_TERM candidate (only START/FERMENT, or ICE watch-only)
        if not no_trade and "short_term" not in frozen_lanes and cycle in {"START", "FERMENT", "ICE"}:
            if t["amount_yi"] >= 3.0 and (boards_6d >= 1 or (in_ml and t["change_pct"] >= 6.0)):
                is_first_div = boards_6d >= 1 and -3.5 <= t["change_pct"] <= 4.5 and cl >= ma5 * 0.985
                is_dragon_relay = boards_6d >= 1 and t["change_pct"] >= 9.5 and boards_6d <= 3
                if is_first_div or is_dragon_relay:
                    sc_score = (20.0 if in_ml else 0.0) + boards_6d * 12.0 + min(20.0, t["amount_yi"]) + max(-10.0, min(15.0, t["net_inflow_yi"] * 10.0))
                    role = "龙头首阴分歧低吸" if is_first_div else f"{boards_6d}板身位接力"
                    entry = "分时回踩均线企稳低吸（严禁追高）" if is_first_div else "09:26 竞价弱转强（高开 1%~5% 有承接，禁打一字板）"
                    short_cands.append(
                        _make_candidate(
                            lane="short_term",
                            stock_code=code,
                            stock_name=t["stock_name"],
                            industry=t["industry"],
                            close=cl,
                            change_pct=t["change_pct"],
                            amount_yi=t["amount_yi"],
                            net_inflow_yi=t["net_inflow_yi"],
                            role=role,
                            entry_rule=entry,
                            mainline_name=ml_name,
                            score=sc_score,
                            watch_only=(cycle == "ICE"),
                        )
                    )

        # 3. SWING candidate (proven alpha: above MA20, 5d <18%, shrink-vol pullback near MA5/MA10/MA20 + capital support)
        if (
            cl >= ma20 * 0.99
            and ma10 >= ma20 * 0.98
            and chg_5d < 18.0
            and -4.0 <= t["change_pct"] <= 4.0
            and vol_ratio <= 1.15
            and (abs(cl - ma5) / ma5 <= 0.03 or abs(cl - ma10) / ma10 <= 0.035)
            and (t["net_inflow_yi"] > 0 or t["amount_yi"] >= 3.0)
        ):
            sw_score = (
                25.0
                + (15.0 if t["net_inflow_yi"] > 0 else 0.0)
                + (12.0 if in_ml else 0.0)
                + max(0.0, (1.15 - vol_ratio) * 20.0)
                + min(15.0, t["net_inflow_yi"] * 8.0)
            )
            swing_cands.append(
                _make_candidate(
                    lane="swing",
                    stock_code=code,
                    stock_name=t["stock_name"],
                    industry=t["industry"],
                    close=cl,
                    change_pct=t["change_pct"],
                    amount_yi=t["amount_yi"],
                    net_inflow_yi=t["net_inflow_yi"],
                    role="缩量回踩+资金承接",
                    entry_rule=f"回踩 MA5({ma5:.2f})/MA10({ma10:.2f}) 缩量企稳低吸，禁追高",
                    mainline_name=ml_name,
                    score=sw_score,
                    watch_only=no_trade,
                )
            )

        # 4. MAIN_WAVE candidate (strictly START/FERMENT only, breakout 20d high without 3d climax exhaustion)
        if not no_trade and "main_wave" not in frozen_lanes and cycle in {"START", "FERMENT"}:
            if (
                t["amount_yi"] >= 4.0
                and cl >= high_20d_prev * 0.99
                and ma5 > ma10 > ma20
                and 1.5 <= t["change_pct"] <= 8.5
                and chg_3d < 20.0
                and 1.05 <= vol_ratio <= 2.8
                and t["net_inflow_yi"] >= 0
            ):
                mw_score = (
                    20.0
                    + (18.0 if in_ml else 0.0)
                    + min(20.0, t["net_inflow_yi"] * 8.0)
                    + min(15.0, t["amount_yi"] * 0.6)
                    + t["change_pct"]
                )
                wave_cands.append(
                    _make_candidate(
                        lane="main_wave",
                        stock_code=code,
                        stock_name=t["stock_name"],
                        industry=t["industry"],
                        close=cl,
                        change_pct=t["change_pct"],
                        amount_yi=t["amount_yi"],
                        net_inflow_yi=t["net_inflow_yi"],
                        role="20日平台放量突破",
                        entry_rule=f"次日平开/小幅高开 ≤3% 或回踩突破位({high_20d_prev:.2f})确认",
                        mainline_name=ml_name,
                        score=mw_score,
                    )
                )

    # Sort & cap each lane (concise, actionable: max 3 per lane, swing max 4)
    if no_trade or "short_term" in frozen_lanes:
        lane_notes["short_term"] = "已冻结（触发今日不宜出手/高潮禁追门禁）"
    else:
        lanes["short_term"] = sorted(short_cands, key=lambda x: x["score"], reverse=True)[:3]
        lane_notes["short_term"] = "冰点轻仓观察" if cycle == "ICE" else f"筛出 {len(lanes['short_term'])} 只情绪/分歧标的"

    lanes["swing"] = sorted(swing_cands, key=lambda x: x["score"], reverse=True)[:4]
    lane_notes["swing"] = (
        "弱势仅作防守观察，不建议主动开仓" if no_trade else f"实证正期望低吸赛道，筛出 {len(lanes['swing'])} 只承接标的"
    )

    if no_trade or "main_wave" in frozen_lanes or cycle not in {"START", "FERMENT"}:
        lane_notes["main_wave"] = f"已冻结（当前 {sentiment.get('label', cycle)}，仅启动/发酵期开启）"
    else:
        lanes["main_wave"] = sorted(wave_cands, key=lambda x: x["score"], reverse=True)[:3]
        lane_notes["main_wave"] = f"筛出 {len(lanes['main_wave'])} 只平台健康突破标的"

    # Deduplicate primary lane ownership across lanes (priority: mainline > short_term > main_wave > swing)
    claimed: set[str] = set()
    for lane_key in ("mainline", "short_term", "main_wave", "swing"):
        deduped = []
        for item in lanes[lane_key]:
            if item["stock_code"] not in claimed:
                claimed.add(item["stock_code"])
                deduped.append(item)
        lanes[lane_key] = deduped

    observed_at = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    pool_doc = {
        "schema": POOL_SCHEMA,
        "status": "READY",
        "trade_date": td,
        "observed_at": observed_at,
        "truth_hash": truth.get("truth_hash"),
        "sentiment_cycle": cycle,
        "sentiment_label": sentiment.get("label", cycle),
        "no_trade": no_trade,
        "light": gate.get("light", "YELLOW"),
        "position_cap_pct": gate.get("position_cap_pct", 40),
        "lane_notes": lane_notes,
        "lanes": lanes,
        "total_candidates": sum(len(v) for v in lanes.values()),
        "auction_confirmed_at": None,
    }

    if persist:
        by_date[td] = pool_doc
        trimmed = {k: by_date[k] for k in sorted(by_date)[-MAX_POOL_DAYS:]}
        _kv_write(engine, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "updated_at": observed_at, "by_date": trimmed}, updated_by="four_lanes")

    return pool_doc


def confirm_auction_pool(
    engine: Engine,
    pool_doc: Mapping[str, Any],
    *,
    quotes_by_code: Mapping[str, Mapping[str, Any]] | None = None,
    persist: bool = True,
) -> dict[str, Any]:
    """09:26 auction check: classify candidates into EXECUTABLE / UNFILLABLE_SKIP / REJECT_WEAK."""
    updated = json.loads(json.dumps(pool_doc, ensure_ascii=False))
    lanes = updated.get("lanes") or {}
    all_codes = sorted({item["stock_code"] for items in lanes.values() for item in items})
    qmap: dict[str, dict[str, Any]] = {str(k): dict(v) for k, v in (quotes_by_code or {}).items()}

    if not qmap and all_codes:
        ph = ",".join(f":q{i}" for i in range(len(all_codes)))
        try:
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        f"SELECT stock_code, open, price, pre_close, change_pct "
                        f"FROM sm_stock_snapshot WHERE stock_code IN ({ph})"
                    ),
                    {f"q{i}": c for i, c in enumerate(all_codes)},
                ).fetchall()
            for sc, op, px, pre, pct in rows:
                qmap[str(sc)] = {
                    "open": float(op or px or 0),
                    "pre_close": float(pre or 0),
                    "change_pct": float(pct or 0),
                }
        except Exception:
            pass

    for lane_items in lanes.values():
        for item in lane_items:
            if item.get("watch_only"):
                item["auction_status"] = "WATCH_ONLY"
                continue
            sc = str(item["stock_code"])
            q = qmap.get(sc)
            if not q or float(q.get("open") or 0) <= 0:
                item["auction_status"] = "PENDING_AUCTION"
                item["auction_note"] = "竞价快照暂缺，待开盘观察"
                continue
            op = float(q["open"])
            pre = float(q.get("pre_close") or item.get("close") or 0)
            gap_pct = ((op / pre - 1.0) * 100.0) if pre > 0 else float(q.get("change_pct") or 0)
            lim = _limit_ratio(sc, item.get("stock_name", ""))
            no_chase_pct = float(item.get("no_chase_pct") or _no_chase_cap_pct(sc))
            item["auction_open"] = round(op, 2)
            item["auction_gap_pct"] = round(gap_pct, 2)
            if (pre > 0 and op >= pre * lim * 0.997) or gap_pct >= no_chase_pct:
                item["auction_status"] = "UNFILLABLE_SKIP"
                item["auction_note"] = f"竞价过高/涨停({gap_pct:+.2f}%)，买不到且不追高"
            elif gap_pct <= -4.0:
                item["auction_status"] = "REJECT_WEAK"
                item["auction_note"] = f"竞价大幅低开({gap_pct:+.2f}%)破承接，放弃"
            else:
                item["auction_status"] = "EXECUTABLE"
                item["auction_note"] = f"竞价 {gap_pct:+.2f}% 处于可执行区间，按计划低吸/承接"

    updated["auction_confirmed_at"] = _now_shanghai().strftime("%Y-%m-%d %H:%M:%S")
    if persist and updated.get("trade_date"):
        hist_doc = _kv_read(engine, ACTION_POOL_KEY) or {"schema": POOL_SCHEMA, "by_date": {}}
        by_date = dict(hist_doc.get("by_date") or {})
        by_date[str(updated["trade_date"])] = updated
        _kv_write(
            engine,
            ACTION_POOL_KEY,
            {"schema": POOL_SCHEMA, "updated_at": updated["auction_confirmed_at"], "by_date": by_date},
            updated_by="four_lanes_auction",
        )
    return updated


def evaluate_holding_handoffs(
    holdings: Sequence[Mapping[str, Any]],
    market_truth: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Apply explicit 4-lane handoff rules and one-way anti-bagholding stop redline."""
    mainlines = {str(m.get("name")): str(m.get("stage")) for m in (market_truth.get("mainlines") or [])}
    actions: list[dict[str, Any]] = []
    for h in holdings:
        code = str(h.get("stock_code") or "")
        name = str(h.get("stock_name") or code)
        lane = str(h.get("lane") or "swing")
        close = float(h.get("close") or 0)
        ma5 = float(h.get("ma5") or 0)
        ma10 = float(h.get("ma10") or 0)
        ma20 = float(h.get("ma20") or 0)
        pnl_pct = float(h.get("pnl_pct") or 0)
        ml_name = str(h.get("mainline_name") or h.get("industry") or "")
        ml_stage = mainlines.get(ml_name, "")
        vol_ratio = float(h.get("vol_ratio_5d") or 1.0)
        chg_2d = float(h.get("change_2d_pct") or 0)

        # Redline: NEVER downgrade a losing position into a longer lane!
        stop_limit = -5.0 if lane == "short_term" else (-6.0 if lane == "swing" else -7.0)
        if pnl_pct <= stop_limit or (ma10 > 0 and close < ma10 * 0.985 and pnl_pct < 0):
            actions.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "from_lane": lane,
                    "to_lane": "EXIT_STOP",
                    "rule": "反死扛硬红线",
                    "action": f"触及止损/破10日线（浮盈 {pnl_pct:+.1f}%），严禁降级转长线死扛，果断止损出局",
                }
            )
            continue

        # 1. short_term -> main_wave
        if lane == "short_term" and ma5 > 0 and close >= ma5 and pnl_pct >= 3.0 and ml_stage == "FERMENT":
            actions.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "from_lane": "short_term",
                    "to_lane": "main_wave",
                    "rule": "短线→主升浪交接",
                    "action": "沿5日线走强且主线处于发酵期，升格为主升浪锁仓（破5日线减半、破10日线清仓）",
                }
            )
        # 2. mainline -> swing
        elif lane == "mainline" and ml_stage in {"CLIMAX", "EBB"}:
            if ma20 > 0 and close >= ma20 and vol_ratio <= 1.1 and pnl_pct >= -2.0:
                actions.append(
                    {
                        "stock_code": code,
                        "stock_name": name,
                        "from_lane": "mainline",
                        "to_lane": "swing",
                        "rule": "主线→波段交接",
                        "action": "主线进入高潮/退潮但趋势中军缩量守住20日线，降频转为波段管理（破10日线止损）",
                    }
                )
            else:
                actions.append(
                    {
                        "stock_code": code,
                        "stock_name": name,
                        "from_lane": "mainline",
                        "to_lane": "EXIT_MAINLINE_EBB",
                        "rule": "主线退潮退出",
                        "action": f"所属主线 {ml_name} 进入{ml_stage}，高位题材股无条件兑现退出",
                    }
                )
        # 3. swing -> main_wave
        elif lane == "swing" and ma5 > 0 and close > ma5 * 1.02 and chg_2d >= 8.0 and pnl_pct >= 5.0:
            actions.append(
                {
                    "stock_code": code,
                    "stock_name": name,
                    "from_lane": "swing",
                    "to_lane": "main_wave",
                    "rule": "波段→主升浪交接",
                    "action": "波段低吸票放量加速，切换为主升浪移动止盈（抬高止损至5日线）",
                }
            )
    return actions


def compute_four_lane_scorecard(
    engine: Engine,
    *,
    as_of_date: str | None = None,
    persist: bool = True,
) -> dict[str, Any]:
    """Backfill 1/3/5/10d T+1 open returns (ALL vs FILLABLE) for persisted 4-lane pools."""
    hist_doc = _kv_read(engine, ACTION_POOL_KEY) or {}
    by_date: dict[str, dict[str, Any]] = dict(hist_doc.get("by_date") or {})
    end_d = as_of_date or max(by_date, default=_now_shanghai().date().isoformat())
    tds = _recent_trade_dates(engine, end_d, limit=90)
    td_idx = {d: i for i, d in enumerate(tds)}
    next_td = {tds[i]: tds[i + 1] for i in range(len(tds) - 1)}

    signals: list[tuple[str, str, str, str]] = []
    for d, doc in sorted(by_date.items()):
        for lane_key, items in (doc.get("lanes") or {}).items():
            for it in items:
                if it.get("watch_only"):
                    continue
                signals.append((lane_key, d, str(it["stock_code"]), str(it.get("stock_name") or "")))

    kmap: dict[str, dict[str, tuple[float, float, float, float, float, float]]] = defaultdict(dict)
    codes = sorted({s[2] for s in signals})
    if codes and tds:
        min_d = tds[0]
        with engine.connect() as conn:
            for i in range(0, len(codes), 300):
                chunk = codes[i:i + 300]
                ph = ",".join(f":s{j}" for j in range(len(chunk)))
                rows = conn.execute(
                    text(
                        f"SELECT stock_code, trade_date, open, high, low, close, volume, pre_close "
                        f"FROM sm_stock_kline WHERE k_type=1 AND adjust_type=0 "
                        f"AND trade_date >= :min_d AND stock_code IN ({ph})"
                    ),
                    {"min_d": min_d, **{f"s{j}": c for j, c in enumerate(chunk)}},
                ).fetchall()
                for sc, td_v, op, hi, lo, cl, vol, pre in rows:
                    kmap[str(sc)][str(td_v)[:10]] = (
                        float(op or 0), float(hi or 0), float(lo or 0),
                        float(cl or 0), float(vol or 0), float(pre or 0),
                    )

    lane_stats: dict[str, dict[str, Any]] = {}
    for lane_key in ("short_term", "swing", "main_wave", "mainline"):
        sub = [s for s in signals if s[0] == lane_key]
        eval_n = unfill_n = 0
        rets_all: dict[int, list[float]] = {1: [], 3: [], 5: [], 10: []}
        rets_fill: dict[int, list[float]] = {1: [], 3: [], 5: [], 10: []}
        for _, sig_d, sc, sn in sub:
            entry_d = next_td.get(sig_d)
            if not entry_d or entry_d not in td_idx:
                continue
            bar = kmap[sc].get(entry_d)
            if not bar or bar[0] <= 0 or bar[4] <= 0:
                continue
            op, hi, lo, cl, vol, pre = bar
            e_idx = td_idx[entry_d]
            if pre <= 0 and e_idx > 0:
                pb = kmap[sc].get(tds[e_idx - 1])
                if pb:
                    pre = pb[3]
            lim = _limit_ratio(sc, sn)
            unfill = pre > 0 and op >= pre * lim * 0.997
            eval_n += 1
            if unfill:
                unfill_n += 1
            for h in (1, 3, 5, 10):
                if e_idx + h >= len(tds):
                    continue
                eb = kmap[sc].get(tds[e_idx + h])
                if eb and eb[3] > 0:
                    ret = (eb[3] / op - 1.0) * 100.0
                    rets_all[h].append(ret)
                    if not unfill:
                        rets_fill[h].append(ret)

        def _agg(vals: list[float]) -> dict[str, Any]:
            if len(vals) < 10:
                return {"n": len(vals), "status": "未知(样本不足<10)", "avg_pct": round(statistics.mean(vals), 2) if vals else None}
            wins = [v for v in vals if v > 0]
            losses = [v for v in vals if v < 0]
            plr = round(statistics.mean(wins) / abs(statistics.mean(losses)), 2) if (wins and losses) else None
            return {
                "n": len(vals),
                "status": "READY",
                "avg_pct": round(statistics.mean(vals), 2),
                "median_pct": round(statistics.median(vals), 2),
                "win_rate_pct": round(len(wins) * 100.0 / len(vals), 1),
                "plr": plr,
                "max_loss_pct": round(min(vals), 2),
            }

        lane_stats[lane_key] = {
            "lane_name": LANE_META[lane_key]["name"],
            "evaluated": eval_n,
            "unfillable": unfill_n,
            "unfillable_pct": round(unfill_n * 100.0 / eval_n, 1) if eval_n else 0.0,
            "horizons": {
                f"{h}d": {"all": _agg(rets_all[h]), "fillable": _agg(rets_fill[h])}
                for h in (1, 3, 5, 10)
            },
        }

    scorecard = {
        "schema": SCORECARD_SCHEMA,
        "as_of_date": end_d,
        "updated_at": _now_shanghai().strftime("%Y-%m-%d %H:%M:%S"),
        "pool_days_recorded": len(by_date),
        "entry_basis": "T+1开盘价买入（双口径：全口径 vs 剔除一字板/开盘涨停可成交口径）",
        "lanes": lane_stats,
    }
    if persist:
        _kv_write(engine, SCORECARD_KEY, scorecard, updated_by="four_lanes_scorecard")
    return scorecard


def load_action_pool(engine: Engine, trade_date: str | None = None) -> dict[str, Any]:
    doc = _kv_read(engine, ACTION_POOL_KEY) or {}
    by_date = doc.get("by_date") or {}
    if not by_date:
        return {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": str(trade_date or ""), "lanes": {}}
    key = str(trade_date)[:10] if trade_date else sorted(by_date)[-1]
    return by_date.get(key) or {"schema": POOL_SCHEMA, "status": "UNAVAILABLE", "trade_date": key, "lanes": {}}


def load_scorecard(engine: Engine) -> dict[str, Any]:
    doc = _kv_read(engine, SCORECARD_KEY)
    if doc and isinstance(doc.get("lanes"), dict):
        return doc
    return {"schema": SCORECARD_SCHEMA, "as_of_date": "", "pool_days_recorded": 0, "lanes": {}}
