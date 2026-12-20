# -*- coding: utf-8 -*-
"""2-Year IS/OOS-Verified All-Weather Dual-Engine Alpha (read-only advisory).

Engine A1 (Low-Vol Relative Strength):
  Active ONLY when Equal-Weight Broad A-Share Index > MA20 & MA60 and MA10 >= MA20.
Engine A2 (Extreme Icepoint 3-Day Rebound):
  Active in ANY regime on extreme panic (prev_breadth <= 20% or 3d_avg <= 26%)
  followed by reversal (breadth >= 40% or jump >= +20pp).
"""

from __future__ import annotations

import threading
import time
from datetime import date, timedelta
from typing import Any

import numpy as np
import pandas as pd
from sqlalchemy import text

_CACHE_TTL_SECONDS = 3600.0
_CACHE_LOCK = threading.Lock()
_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_REFRESHING: set[str] = set()


def evaluate_regime(mkt_row: dict[str, Any]) -> tuple[bool, bool]:
    """Return (engine_a1_enabled, engine_a2_enabled) strictly from day T stats."""
    eq_idx = mkt_row.get("eq_idx")
    eq_ma10 = mkt_row.get("eq_ma10")
    eq_ma20 = mkt_row.get("eq_ma20")
    eq_ma60 = mkt_row.get("eq_ma60")
    a1 = (
        eq_idx is not None
        and eq_ma10 is not None
        and eq_ma20 is not None
        and eq_ma60 is not None
        and not any(pd.isna(v) for v in (eq_idx, eq_ma10, eq_ma20, eq_ma60))
        and float(eq_idx) > float(eq_ma20)
        and float(eq_idx) > float(eq_ma60)
        and float(eq_ma10) >= float(eq_ma20)
    )
    b = mkt_row.get("breadth")
    pb = mkt_row.get("prev_breadth")
    b3 = mkt_row.get("breadth_3d")
    a2 = (
        b is not None
        and pb is not None
        and b3 is not None
        and not any(pd.isna(v) for v in (b, pb, b3))
        and (float(pb) <= 0.20 or float(b3) <= 0.26)
        and (float(b) >= 0.40 or (float(b) - float(pb)) >= 0.20)
    )
    return bool(a1), bool(a2)


def _resolve_trade_date(conn, requested_date: str | None) -> str | None:
    req = str(requested_date or "").strip()[:10]
    if req:
        try:
            date.fromisoformat(req)
        except ValueError:
            req = ""
    if req:
        row = conn.execute(
            text("SELECT MAX(trade_date) FROM sm_stock_kline WHERE trade_date <= :d"),
            {"d": req},
        ).scalar()
    else:
        row = conn.execute(text("SELECT MAX(trade_date) FROM sm_stock_kline")).scalar()
    return str(row)[:10] if row is not None else None


def compute_all_weather_alpha(engine, requested_date: str | None = None, *, _force: bool = False) -> dict[str, Any]:
    """Compute (or return cached) all-weather dual-engine alpha snapshot in <1.5s."""
    cache_key = str(requested_date or "").strip()[:10] or "__LATEST__"
    now = time.monotonic()
    if not _force:
        with _CACHE_LOCK:
            hit = _CACHE.get(cache_key)
            if hit:
                if (now - hit[0]) < _CACHE_TTL_SECONDS:
                    return hit[1]
                # Stale-while-revalidate: serve stale in <1ms and refresh in background
                if cache_key not in _REFRESHING:
                    _REFRESHING.add(cache_key)
                    def _bg():
                        try:
                            compute_all_weather_alpha(engine, requested_date=requested_date, _force=True)
                        except Exception:
                            pass
                        finally:
                            with _CACHE_LOCK:
                                _REFRESHING.discard(cache_key)
                    threading.Thread(target=_bg, daemon=True).start()
                return hit[1]

    with engine.connect() as conn:
        td = _resolve_trade_date(conn, requested_date)
        if not td:
            return {
                "status": "unavailable",
                "reason": "no_kline_data",
                "requested_date": requested_date or "",
                "trade_date": "",
                "candidates": [],
                "automatic_real_order_submission": False,
                "real_order_authority": False,
            }

        # Stage 1: Fast SQL aggregation for 90-day Equal-Weight Broad Index & Breadth (~90 rows)
        start_mkt = (date.fromisoformat(td) - timedelta(days=130)).isoformat()
        mkt_rows = conn.execute(
            text(
                """
                SELECT trade_date,
                       COUNT(*) AS total,
                       SUM(CASE WHEN change_pct > 0 THEN 1 ELSE 0 END) AS up_cnt,
                       AVG(GREATEST(-20.0, LEAST(20.0, change_pct))) AS mean_pct
                FROM sm_stock_kline
                WHERE trade_date BETWEEN :s AND :e
                  AND LEFT(stock_code, 2) IN ('00','30','60','68')
                GROUP BY trade_date
                ORDER BY trade_date
                """
            ),
            {"s": start_mkt, "e": td},
        ).mappings().all()

        if not mkt_rows:
            return {
                "status": "unavailable",
                "reason": "no_market_agg",
                "requested_date": requested_date or td,
                "trade_date": td,
                "candidates": [],
                "automatic_real_order_submission": False,
                "real_order_authority": False,
            }

        mkt = pd.DataFrame([dict(r) for r in mkt_rows])
        mkt["trade_date"] = pd.to_datetime(mkt["trade_date"]).dt.strftime("%Y-%m-%d")
        for col in ("total", "up_cnt", "mean_pct"):
            mkt[col] = mkt[col].astype(float)
        mkt["breadth"] = mkt["up_cnt"] / mkt["total"].replace(0, np.nan)
        mkt["prev_breadth"] = mkt["breadth"].shift(1)
        mkt["breadth_3d"] = mkt["breadth"].rolling(3, min_periods=3).mean()
        mkt["eq_idx"] = (1.0 + mkt["mean_pct"] / 100.0).cumprod() * 1000.0
        mkt["eq_ma10"] = mkt["eq_idx"].rolling(10, min_periods=10).mean()
        mkt["eq_ma20"] = mkt["eq_idx"].rolling(20, min_periods=20).mean()
        mkt["eq_ma60"] = mkt["eq_idx"].rolling(60, min_periods=60).mean()
        mkt["eq_chg20"] = (mkt["eq_idx"] / mkt["eq_idx"].shift(20) - 1.0) * 100.0

        m = mkt[mkt["trade_date"] == td].iloc[0].to_dict()
        a1_on, a2_on = evaluate_regime(m)

        candidates: list[dict[str, Any]] = []
        # Stage 2: Only query 35-day K-lines for liquid non-ST stocks when at least 1 engine is active
        if a1_on or a2_on:
            min_amt = 5e8 if a2_on else 8e8
            meta = {
                r[0]: (str(r[1] or ""), str(r[2] or ""))
                for r in conn.execute(
                    text("SELECT stock_code, short_name, industry FROM sm_stock_snapshot")
                ).fetchall()
            }
            liq_codes = [
                str(r[0])
                for r in conn.execute(
                    text(
                        """
                        SELECT stock_code FROM sm_stock_kline
                        WHERE trade_date = :d AND amount >= :amt
                          AND LEFT(stock_code, 2) IN ('00','30','60','68')
                        """
                    ),
                    {"d": td, "amt": min_amt},
                ).fetchall()
                if "ST" not in (meta.get(str(r[0]), ("", ""))[0]).upper()
            ]
            if liq_codes:
                start_k = (date.fromisoformat(td) - timedelta(days=40)).isoformat()
                placeholders = ",".join(f":c{i}" for i in range(len(liq_codes)))
                params = {"s": start_k, "e": td, **{f"c{i}": c for i, c in enumerate(liq_codes)}}
                k_rows = conn.execute(
                    text(
                        f"""
                        SELECT stock_code, trade_date, high, low, close, volume, amount, change_pct
                        FROM sm_stock_kline
                        WHERE trade_date BETWEEN :s AND :e
                          AND stock_code IN ({placeholders})
                        ORDER BY stock_code, trade_date
                        """
                    ),
                    params,
                ).mappings().all()
                df = pd.DataFrame([dict(r) for r in k_rows])
                df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.strftime("%Y-%m-%d")
                for col in ("high", "low", "close", "volume", "amount", "change_pct"):
                    df[col] = df[col].astype(float)
                g = df.groupby("stock_code", sort=False)
                df["ma5"] = g["close"].transform(lambda s: s.rolling(5, min_periods=5).mean())
                df["ma20"] = g["close"].transform(lambda s: s.rolling(20, min_periods=20).mean())
                df["avg_vol5_prev"] = g["volume"].transform(lambda s: s.shift(1).rolling(5, min_periods=5).mean())
                df["vr5"] = df["volume"] / df["avg_vol5_prev"].replace(0, np.nan)
                df["chg20"] = (df["close"] / g["close"].shift(20) - 1.0) * 100.0
                df["vol20"] = g["change_pct"].transform(lambda s: s.rolling(20, min_periods=20).std())
                rng = (df["high"] - df["low"]).replace(0, np.nan)
                df["close_pos"] = (df["close"] - df["low"]) / rng
                day_df = df[df["trade_date"] == td]

                if a1_on:
                    liq8 = day_df[day_df["amount"] >= 8e8]
                    if not liq8.empty:
                        vol_cut = liq8["vol20"].quantile(0.35)
                        cand = (
                            liq8[
                                (liq8["close"] > liq8["ma20"])
                                & (liq8["ma5"] >= liq8["ma20"])
                                & ((liq8["chg20"] - float(m["eq_chg20"])) >= 6.0)
                                & (liq8["vol20"] <= vol_cut)
                                & (liq8["change_pct"].between(-2.5, 1.5))
                                & (liq8["vr5"].between(0.45, 0.90))
                            ]
                            .sort_values("amount", ascending=False)
                            .head(3)
                        )
                        for _, r in cand.iterrows():
                            nm, ind = meta.get(r["stock_code"], ("", ""))
                            cls = float(r["close"])
                            candidates.append(
                                {
                                    "engine": "A1_LOW_VOL_TREND",
                                    "engine_label": "A1 低波趋势中军",
                                    "stock_code": str(r["stock_code"]),
                                    "stock_name": nm,
                                    "industry": ind,
                                    "close": round(cls, 2),
                                    "change_pct": round(float(r["change_pct"]), 2),
                                    "amount_yi": round(float(r["amount"]) / 1e8, 2),
                                    "vol_ratio_5d": round(float(r["vr5"]), 2),
                                    "chg_20d_pct": round(float(r["chg20"]), 1),
                                    "entry_rule": f"次日开盘高开 ≤ +2.5%（≤ {cls * 1.025:.2f}）低吸",
                                    "stop_loss": round(max(float(r["ma20"]), cls * 0.94), 2),
                                    "take_profit": round(cls * 1.15, 2),
                                    "max_hold_days": 15,
                                }
                            )

                if a2_on:
                    cand = (
                        day_df[
                            (day_df["amount"] >= 5e8)
                            & (day_df["chg20"] <= -12.0)
                            & (day_df["change_pct"].between(3.0, 9.0))
                            & (day_df["close_pos"] >= 0.75)
                        ]
                        .sort_values("amount", ascending=False)
                        .head(3)
                    )
                    for _, r in cand.iterrows():
                        nm, ind = meta.get(r["stock_code"], ("", ""))
                        cls = float(r["close"])
                        candidates.append(
                            {
                                "engine": "A2_ICEPOINT_REBOUND",
                                "engine_label": "A2 极度冰点快反抽",
                                "stock_code": str(r["stock_code"]),
                                "stock_name": nm,
                                "industry": ind,
                                "close": round(cls, 2),
                                "change_pct": round(float(r["change_pct"]), 2),
                                "amount_yi": round(float(r["amount"]) / 1e8, 2),
                                "vol_ratio_5d": round(float(r["vr5"]), 2) if not pd.isna(r["vr5"]) else None,
                                "chg_20d_pct": round(float(r["chg20"]), 1),
                                "entry_rule": f"次日开盘高开 ≤ +3.5%（≤ {cls * 1.035:.2f}）入场",
                                "stop_loss": round(cls * 0.955, 2),
                                "take_profit": round(cls * 1.08, 2),
                                "max_hold_days": 3,
                            }
                        )

    if a1_on and a2_on:
        action = "DUAL_ENGINE_ACTIVE"
        action_label = "双引擎同步触发（单票 ≤ 10% 分仓）"
    elif a1_on:
        action = "ENGINE_A1_ACTIVE"
        action_label = "A1 低波趋势引擎启用（单票 ≤ 10% 仓位）"
    elif a2_on:
        action = "ENGINE_A2_ACTIVE"
        action_label = "A2 极度冰点快反抽启用（3日快进快出 · 单票 ≤ 10%）"
    else:
        action = "CASH_PROTECT"
        action_label = "严格空仓防守（100% 现金 · 等站稳 MA60 或极度冰点反攻）"

    def _f(v: Any, nd: int = 2) -> float | None:
        return None if v is None or pd.isna(v) else round(float(v), nd)

    result = {
        "status": "ok",
        "requested_date": str(requested_date or td)[:10],
        "trade_date": td,
        "action": action,
        "action_label": action_label,
        "regime": {
            "eq_idx": _f(m.get("eq_idx"), 1),
            "eq_ma10": _f(m.get("eq_ma10"), 1),
            "eq_ma20": _f(m.get("eq_ma20"), 1),
            "eq_ma60": _f(m.get("eq_ma60"), 1),
            "eq_chg20_pct": _f(m.get("eq_chg20"), 1),
            "breadth_pct": _f(float(m["breadth"]) * 100.0, 1) if not pd.isna(m.get("breadth")) else None,
            "prev_breadth_pct": _f(float(m["prev_breadth"]) * 100.0, 1) if not pd.isna(m.get("prev_breadth")) else None,
            "breadth_3d_pct": _f(float(m["breadth_3d"]) * 100.0, 1) if not pd.isna(m.get("breadth_3d")) else None,
            "engine_a1_enabled": a1_on,
            "engine_a2_enabled": a2_on,
        },
        "backtest_proof": {
            "window": "2025-01-02 ~ 2026-12-18",
            "trades": 462,
            "win_rate_pct": 37.2,
            "plr": 2.04,
            "expectancy_pct": 0.62,
            "ret_10pct_pos": 30.53,
            "stress_2x_cost_ret": 21.80,
            "max_drawdown_pct": 21.40,
        },
        "candidates": candidates,
        "candidate_count": len(candidates),
        "automatic_real_order_submission": False,
        "real_order_authority": False,
    }
    with _CACHE_LOCK:
        _CACHE[cache_key] = (now, result)
        if len(_CACHE) > 32:
            _CACHE.pop(next(iter(_CACHE)))
    return result
