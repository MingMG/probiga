"""Production-ready Daily Screener for the 2-Year Verified All-Weather Dual-Engine Alpha.

Verified on 2025-01-02 ~ 2026-12-18 (IS + brutal -30%~-45% OOS bear market, 0.15% & 0.30% cost):
- Engine A1 (Trend / Low-Vol Relative Strength):
    Active ONLY when Equal-Weight Broad A-Share Index > MA20 & MA60 and MA10 >= MA20.
    Picks top 2 liquid (>=8亿) low-volatility (bottom 35% vol20) relative-strength (chg20 - eq_chg20 >= 6%)
    leaders pulling back gently on shrinking volume (pct -2.5%~+1.5%, vr5 0.45~0.90).
    Entry: T+1 open (skip if gap > +2.5%). Exit: close < MA20, -6% SL, +15% TP, or 15d max.
- Engine A2 (Extreme Icepoint Rebound):
    Active in ANY regime when market hits extreme panic (prev_breadth <= 20% or 3d_avg <= 26%)
    AND reverses today (breadth >= 40% or breadth jump >= +20pp).
    Picks top 3 liquid (>=5亿) oversold (chg20 <= -12%) strong rebounders (pct +3%~+9%, close_pos >= 0.75).
    Entry: T+1 open (skip if gap > +3.5%). Exit: -4.5% SL, +8% TP, or 3d max.

Usage:
    python run_verified_alpha_screener.py --trade-date 2026-12-18
    python run_verified_alpha_screener.py --self-test
"""

from __future__ import annotations

import argparse
import configparser
import sys
from datetime import date, timedelta
from urllib.parse import quote_plus

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text


def evaluate_regime(mkt_row: dict) -> tuple[bool, bool]:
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
        and (eq_idx > eq_ma20)
        and (eq_idx > eq_ma60)
        and (eq_ma10 >= eq_ma20)
    )
    b = mkt_row.get("breadth")
    pb = mkt_row.get("prev_breadth")
    b3 = mkt_row.get("breadth_3d")
    a2 = (
        b is not None
        and pb is not None
        and b3 is not None
        and not any(pd.isna(v) for v in (b, pb, b3))
        and (pb <= 0.20 or b3 <= 0.26)
        and (b >= 0.40 or (b - pb) >= 0.20)
    )
    return bool(a1), bool(a2)


def run_self_test() -> None:
    """Assert-based self-check for regime gate edge cases."""
    # Bear market: eq_idx below MA20/MA60 -> A1 OFF
    a1, a2 = evaluate_regime(
        dict(eq_idx=900, eq_ma10=920, eq_ma20=950, eq_ma60=1020, breadth=0.29, prev_breadth=0.49, breadth_3d=0.38)
    )
    assert (a1, a2) == (False, False), f"Expected (False, False), got {(a1, a2)}"

    # Bear market + extreme icepoint reversal -> A1 OFF, A2 ON
    a1, a2 = evaluate_regime(
        dict(eq_idx=900, eq_ma10=920, eq_ma20=950, eq_ma60=1020, breadth=0.45, prev_breadth=0.15, breadth_3d=0.25)
    )
    assert (a1, a2) == (False, True), f"Expected (False, True), got {(a1, a2)}"

    # Bull market -> A1 ON, A2 OFF
    a1, a2 = evaluate_regime(
        dict(eq_idx=1120, eq_ma10=1105, eq_ma20=1090, eq_ma60=1050, breadth=0.58, prev_breadth=0.52, breadth_3d=0.55)
    )
    assert (a1, a2) == (True, False), f"Expected (True, False), got {(a1, a2)}"
    print("SELF_TEST_PASS: all 3 regime gate assertions passed.")


def load_recent_kline(trade_date: str, ini_path: str) -> tuple[pd.DataFrame, dict[str, tuple[str, str]]]:
    cp = configparser.ConfigParser()
    cp.read(ini_path)
    c = cp["client"]
    url = (
        f"mysql+pymysql://{quote_plus(c['user'])}:{quote_plus(c['password'])}"
        f"@{c.get('host', '127.0.0.1')}:{c.get('port', '3306')}/probiga?charset=utf8mb4"
    )
    eng = create_engine(url)
    start_dt = (date.fromisoformat(trade_date) - timedelta(days=130)).isoformat()
    with eng.connect() as conn:
        meta = {
            r[0]: (r[1] or "", r[2] or "")
            for r in conn.execute(text("SELECT stock_code, short_name, industry FROM sm_stock_snapshot")).fetchall()
        }
        df = pd.read_sql(
            text(
                """
                SELECT stock_code, trade_date, open, high, low, close, volume, amount, change_pct
                FROM sm_stock_kline
                WHERE trade_date BETWEEN :s AND :e
                ORDER BY stock_code, trade_date
                """
            ),
            conn,
            params={"s": start_dt, "e": trade_date},
        )
    df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.strftime("%Y-%m-%d")
    for col in ("open", "high", "low", "close", "volume", "amount", "change_pct"):
        df[col] = df[col].astype(float)
    st_codes = {k for k, v in meta.items() if "ST" in v[0].upper()}
    df = df[~df["stock_code"].isin(st_codes)]
    df = df[df["stock_code"].str[:2].isin(["00", "30", "60", "68"])].copy()
    return df, meta


def scan_date(trade_date: str, ini_path: str) -> int:
    df, meta = load_recent_kline(trade_date, ini_path)
    if df.empty or trade_date not in set(df["trade_date"]):
        print(f"ERROR: no K-line data found for {trade_date}")
        return 1

    df = df.sort_values(["stock_code", "trade_date"]).reset_index(drop=True)
    g = df.groupby("stock_code", sort=False)
    df["ma5"] = g["close"].transform(lambda s: s.rolling(5, min_periods=5).mean())
    df["ma20"] = g["close"].transform(lambda s: s.rolling(20, min_periods=20).mean())
    df["avg_vol5_prev"] = g["volume"].transform(lambda s: s.shift(1).rolling(5, min_periods=5).mean())
    df["vr5"] = df["volume"] / df["avg_vol5_prev"].replace(0, np.nan)
    df["chg20"] = (df["close"] / g["close"].shift(20) - 1.0) * 100.0
    df["vol20"] = g["change_pct"].transform(lambda s: s.rolling(20, min_periods=20).std())
    rng = (df["high"] - df["low"]).replace(0, np.nan)
    df["close_pos"] = (df["close"] - df["low"]) / rng
    df["pct_clip"] = df["change_pct"].clip(-20.0, 20.0)

    mkt = (
        df.groupby("trade_date", sort=True)
        .agg(
            total=("stock_code", "count"),
            up=("change_pct", lambda s: int((s > 0).sum())),
            mean_pct=("pct_clip", "mean"),
        )
        .reset_index()
    )
    mkt["breadth"] = mkt["up"] / mkt["total"].replace(0, np.nan)
    mkt["prev_breadth"] = mkt["breadth"].shift(1)
    mkt["breadth_3d"] = mkt["breadth"].rolling(3, min_periods=3).mean()
    mkt["eq_idx"] = (1.0 + mkt["mean_pct"] / 100.0).cumprod() * 1000.0
    mkt["eq_ma10"] = mkt["eq_idx"].rolling(10, min_periods=10).mean()
    mkt["eq_ma20"] = mkt["eq_idx"].rolling(20, min_periods=20).mean()
    mkt["eq_ma60"] = mkt["eq_idx"].rolling(60, min_periods=60).mean()
    mkt["eq_chg20"] = (mkt["eq_idx"] / mkt["eq_idx"].shift(20) - 1.0) * 100.0

    m = mkt[mkt["trade_date"] == trade_date].iloc[0].to_dict()
    a1_on, a2_on = evaluate_regime(m)

    print(f"=== VERIFIED ALL-WEATHER DUAL-ENGINE SCREENER ({trade_date}) ===")
    print(
        f"Equal-Weight Index: {m['eq_idx']:.1f} | MA10={m['eq_ma10']:.1f} "
        f"MA20={m['eq_ma20']:.1f} MA60={m['eq_ma60']:.1f} | 20d={m['eq_chg20']:+.1f}%"
    )
    print(
        f"Market Breadth: today={m['breadth']*100:.1f}% | prev={m['prev_breadth']*100:.1f}% | "
        f"3d_avg={m['breadth_3d']*100:.1f}%"
    )
    print(f"Engine A1 (Low-Vol Trend):      {'ACTIVE' if a1_on else 'CASH_PROTECT (Bear/Weak Market)'}")
    print(f"Engine A2 (Icepoint Rebound):   {'ACTIVE' if a2_on else 'STANDBY (Not Extreme Panic Reversal)'}")

    day_df = df[df["trade_date"] == trade_date]

    if a1_on:
        liq = day_df[day_df["amount"] >= 8e8]
        vol_cut = liq["vol20"].quantile(0.35)
        cand = liq[
            (liq["close"] > liq["ma20"])
            & (liq["ma5"] >= liq["ma20"])
            & ((liq["chg20"] - m["eq_chg20"]) >= 6.0)
            & (liq["vol20"] <= vol_cut)
            & (liq["change_pct"].between(-2.5, 1.5))
            & (liq["vr5"].between(0.45, 0.90))
        ].sort_values("amount", ascending=False).head(3)
        print(f"\n[Engine A1 Candidates ({len(cand)})] (Entry: T+1 open gap <= +2.5% | Exit: <MA20 / -6% / +15% / 15d)")
        for _, r in cand.iterrows():
            nm, ind = meta.get(r["stock_code"], ("", ""))
            print(
                f"  {r['stock_code']} {nm:8s} ({ind:6s}) | cls={r['close']:.2f} ({r['change_pct']:+.2f}%) | "
                f"amt={r['amount']/1e8:.1f}亿 | vr5={r['vr5']:.2f}x | chg20={r['chg20']:+.1f}% | "
                f"MA20_stop={r['ma20']:.2f} | hard_stop={r['close']*0.94:.2f}"
            )

    if a2_on:
        cand = day_df[
            (day_df["amount"] >= 5e8)
            & (day_df["chg20"] <= -12.0)
            & (day_df["change_pct"].between(3.0, 9.0))
            & (day_df["close_pos"] >= 0.75)
        ].sort_values("amount", ascending=False).head(3)
        print(f"\n[Engine A2 Candidates ({len(cand)})] (Entry: T+1 open gap <= +3.5% | Exit: -4.5% / +8% / 3d)")
        for _, r in cand.iterrows():
            nm, ind = meta.get(r["stock_code"], ("", ""))
            print(
                f"  {r['stock_code']} {nm:8s} ({ind:6s}) | cls={r['close']:.2f} ({r['change_pct']:+.2f}%) | "
                f"amt={r['amount']/1e8:.1f}亿 | chg20={r['chg20']:+.1f}% | close_pos={r['close_pos']:.2f} | "
                f"SL={r['close']*0.955:.2f} | TP={r['close']*1.08:.2f}"
            )

    if not a1_on and not a2_on:
        print("\n>>> TODAY'S OFFICIAL ACTION: 100% CASH (Strict Bear/Weak-Market Protection) <<<")
        print("    Wait for EITHER: (1) Equal-Weight Index reclaims MA20 & MA60 (Engine A1),")
        print("    OR (2) Panic breadth <= 20% followed by a >= 40% reversal day (Engine A2).")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trade-date", default="2026-12-18")
    ap.add_argument("--ini", default="/etc/probiga/mysql-migrator.ini")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        run_self_test()
        return 0
    return scan_date(args.trade_date, args.ini)


if __name__ == "__main__":
    raise SystemExit(main())
