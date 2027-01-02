# -*- coding: utf-8 -*-
"""Deterministic unit & contract tests for the 144-Model Consensus Popularity Board."""
from __future__ import annotations

import numpy as np
import pytest

from server.engine import popularity_board as pb


def test_144_contestants_catalog_structure():
    assert len(pb.CONTESTANTS) == 144
    cids = [c.cid for c in pb.CONTESTANTS]
    names = [c.name for c in pb.CONTESTANTS]
    assert len(set(cids)) == 144
    assert len(set(names)) == 144
    by_style = {}
    for c in pb.CONTESTANTS:
        by_style[c.style_id] = by_style.get(c.style_id, 0) + 1
    assert len(by_style) == 8
    assert all(cnt == 18 for cnt in by_style.values())


def test_clean_text_handles_nan_and_blank():
    assert pb._clean_text(float("nan"), "其他") == "其他"
    assert pb._clean_text("nan", "其他") == "其他"
    assert pb._clean_text("  ", "其他") == "其他"
    assert pb._clean_text(None, "其他") == "其他"
    assert pb._clean_text("计算机", "其他") == "计算机"


def _make_synthetic_bundle(*, has_next: bool) -> dict:
    """Build a tiny deterministic 15-session x 6-stock bundle to verify voting, scopes, tie-break, and settlement."""
    n_t = 15 if has_next else 14
    dates = [f"2026-12-{10 + i:02d}" for i in range(n_t)]
    codes = ["000001", "000002", "300001", "600001", "688001", "000003"]
    names = ["主线龙A", "一字板B", "创业龙C", "中军D", "科创E", "普通F"]
    inds = ["计算机", "计算机", "计算机", "计算机", "计算机", "银行"]
    n_s = len(codes)

    traded = np.ones((n_t, n_s), dtype=bool)
    raw_close = np.full((n_t, n_s), 10.0, dtype=np.float32)
    raw_open = np.full((n_t, n_s), 10.0, dtype=np.float32)
    raw_high = np.full((n_t, n_s), 10.2, dtype=np.float32)
    raw_low = np.full((n_t, n_s), 9.8, dtype=np.float32)
    pre_close = np.full((n_t, n_s), 10.0, dtype=np.float32)
    amount = np.full((n_t, n_s), 3.0e8, dtype=np.float32)
    chg = np.full((n_t, n_s), 1.0, dtype=np.float32)
    tr_pct = np.full((n_t, n_s), 8.0, dtype=np.float32)
    float_mv_yi = np.array([[45.0, 40.0, 50.0, 220.0, 60.0, 300.0]] * n_t, dtype=np.float32)
    main_flow = np.full((n_t, n_s), 0.8e8, dtype=np.float32)

    # Signal day = index 13
    t_sig = 13
    # Stock 0 (000001): strong mainboard ZT with big inflow & non-one-word
    raw_open[t_sig, 0] = 10.3; raw_low[t_sig, 0] = 10.2; raw_high[t_sig, 0] = 11.0; raw_close[t_sig, 0] = 11.0; chg[t_sig, 0] = 10.0; amount[t_sig, 0] = 9.0e8; main_flow[t_sig, 0] = 2.5e8
    # Stock 1 (000002): one-word ZT (high == low == 11.0)
    raw_open[t_sig, 1] = 11.0; raw_low[t_sig, 1] = 11.0; raw_high[t_sig, 1] = 11.0; raw_close[t_sig, 1] = 11.0; chg[t_sig, 1] = 10.0; amount[t_sig, 1] = 2.0e8
    # Stock 2 (300001): ChiNext 20cm strong ZT
    raw_open[t_sig, 2] = 10.5; raw_low[t_sig, 2] = 10.4; raw_high[t_sig, 2] = 12.0; raw_close[t_sig, 2] = 12.0; chg[t_sig, 2] = 20.0; amount[t_sig, 2] = 15.0e8; main_flow[t_sig, 2] = 4.0e8
    # Stock 3 (600001): Mega-core strong surge
    raw_open[t_sig, 3] = 10.1; raw_low[t_sig, 3] = 10.0; raw_high[t_sig, 3] = 11.0; raw_close[t_sig, 3] = 11.0; chg[t_sig, 3] = 10.0; amount[t_sig, 3] = 35.0e8; main_flow[t_sig, 3] = 9.0e8
    # Stock 4 (688001): STAR 688 20cm ZT (should be excluded under non688 / mainboard!)
    raw_open[t_sig, 4] = 10.5; raw_low[t_sig, 4] = 10.4; raw_high[t_sig, 4] = 12.0; raw_close[t_sig, 4] = 12.0; chg[t_sig, 4] = 20.0; amount[t_sig, 4] = 18.0e8; main_flow[t_sig, 4] = 5.0e8

    if has_next:
        pre_close[14] = raw_close[13]
        raw_open[14, 0] = 11.44; raw_high[14, 0] = 11.99; raw_close[14, 0] = 11.66; chg[14, 0] = 6.0
        raw_open[14, 3] = 11.22; raw_high[14, 3] = 11.55; raw_close[14, 3] = 10.78; chg[14, 3] = -2.0

    is_st = np.zeros(n_s, dtype=bool)
    is_688 = np.array([c.startswith("68") for c in codes], dtype=bool)
    is_300 = np.array([c.startswith("30") for c in codes], dtype=bool)
    is_main = np.array([c.startswith(("00", "60")) for c in codes], dtype=bool)
    is_20cm = is_300 | is_688
    lim = np.where(is_20cm, 20.0, 10.0)
    is_zt = chg >= (lim[None, :] - 0.5)
    is_yz = is_zt & (np.abs(raw_high - raw_low) < 1e-5)
    zt_streak = np.zeros((n_t, n_s), dtype=np.int16)
    zt_streak[t_sig] = is_zt[t_sig].astype(np.int16)
    ma5 = np.full((n_t, n_s), 9.8, dtype=np.float32)
    ma10 = np.full((n_t, n_s), 9.7, dtype=np.float32)
    ma20 = np.full((n_t, n_s), 9.6, dtype=np.float32)

    return {
        "trade_date": dates[t_sig],
        "next_date": dates[14] if has_next else None,
        "win_dates": dates,
        "t_idx": t_sig,
        "next_idx": 14 if has_next else None,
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
        "adj_close": raw_close.copy(),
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
        "amt5": np.full((n_t, n_s), 2.5e8, dtype=np.float32),
        "vr5": amount / 2.5e8,
        "high20": raw_high.copy(),
        "vol20": np.full((n_t, n_s), 2.5, dtype=np.float32),
        "zt_5d": is_zt.astype(np.float32),
        "main_flow": main_flow,
        "cf5": main_flow * 2.0,
        "inflow_r": main_flow / amount * 100.0,
        "cf5_r": main_flow / amount * 80.0,
        "close_pos": np.ones((n_t, n_s), dtype=np.float32),
        "ret5": np.full((n_t, n_s), 10.0, dtype=np.float32),
        "ret10": np.full((n_t, n_s), 10.0, dtype=np.float32),
        "ret20": np.full((n_t, n_s), 12.0, dtype=np.float32),
        "ret20_prev": np.full((n_t, n_s), 5.0, dtype=np.float32),
        "prev_zt": np.zeros((n_t, n_s), dtype=bool),
        "ind_rank": np.array([[1, 1, 1, 1, 1, 20]] * n_t, dtype=np.int16),
        "ind_med_col": np.full((n_t, n_s), 2.0, dtype=np.float32),
        "mkt_med_chg": np.full(n_t, 0.5, dtype=np.float32),
    }


def test_unsettled_and_scope_isolation(monkeypatch):
    bundle = _make_synthetic_bundle(has_next=False)
    monkeypatch.setattr(pb, "_load_recent_trading_dates", lambda eng, limit=90: list(reversed(bundle["win_dates"])))
    monkeypatch.setattr(pb, "_get_cached_bundle", lambda eng, td, dates, force=False: bundle)
    pb._RESULT_CACHE.clear()

    res_non688 = pb.build_popularity_board(None, requested_date=bundle["trade_date"], scope="non688")
    assert res_non688["is_settled"] is False
    assert res_non688["settled_summary"] is None
    assert "待下一交易日收盘结算" in res_non688["settlement_banner"]
    codes_non688 = [it["code"] for it in res_non688["items"]]
    assert "688001" not in codes_non688
    assert "000001" in codes_non688
    assert all(it["next_close_pct"] is None for it in res_non688["items"])

    res_mb = pb.build_popularity_board(None, requested_date=bundle["trade_date"], scope="mainboard", exclude_yz=True)
    codes_mb = [it["code"] for it in res_mb["items"]]
    assert "688001" not in codes_mb
    assert "300001" not in codes_mb
    assert "000002" not in codes_mb  # one-word ZT excluded!


def test_settled_exact_next_day_and_tiebreak(monkeypatch):
    bundle = _make_synthetic_bundle(has_next=True)
    monkeypatch.setattr(pb, "_load_recent_trading_dates", lambda eng, limit=90: list(reversed(bundle["win_dates"])))
    monkeypatch.setattr(pb, "_get_cached_bundle", lambda eng, td, dates, force=False: bundle)
    pb._RESULT_CACHE.clear()

    res = pb.build_popularity_board(None, requested_date=bundle["trade_date"], scope="mainboard")
    assert res["is_settled"] is True
    assert res["next_trade_date"] == bundle["next_date"]
    assert res["settled_summary"] is not None
    # Verify exact sorting invariant: votes desc, primary_votes desc, code asc
    keys = [(-it["votes"], -it["primary_votes"], it["code"]) for it in res["items"]]
    assert keys == sorted(keys)
    by_code = {it["code"]: it for it in res["items"]}
    assert by_code["000001"]["next_close_pct"] == pytest.approx(6.0, abs=0.01)
    assert by_code["000001"]["next_high_pct"] == pytest.approx(9.0, abs=0.05)
    assert by_code["600001"]["next_close_pct"] == pytest.approx(-2.0, abs=0.01)
