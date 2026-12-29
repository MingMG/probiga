# -*- coding: utf-8 -*-
"""Regression tests for live intraday pulse, radar ignition WeCom alerts, and sm_stock_current DDL fix."""
from __future__ import annotations

from datetime import date, datetime, timedelta
import json
from types import SimpleNamespace

from sqlalchemy import create_engine, text

from biz.intraday_alert.core import (
    scan_holding_risk_discipline_alerts,
    scan_intraday_reversal_radar_alert,
)
from server.engine.intraday_pulse import (
    _PREV_AMT_CACHE,
    _WATCH_BASE_CACHE,
    apply_live_quotes_to_radar,
    build_live_intraday_pulse,
    estimate_full_day_amount_yi,
)


def _make_sqlite_intraday_db():
    eng = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_intraday_alert_observation (
                observation_id TEXT PRIMARY KEY,
                trade_date TEXT,
                source_snapshot_at TEXT,
                observed_at TEXT,
                session_minute INTEGER,
                source_provider TEXT,
                source_receipt_id TEXT,
                expected_count INTEGER,
                observed_count INTEGER,
                coverage REAL,
                median_return_pct REAL,
                equal_weight_return_pct REAL,
                positive_breadth_pct REAL,
                total_amount REAL,
                amount_delta REAL,
                market_json TEXT,
                sector_json TEXT,
                key_stock_json TEXT,
                style_json TEXT,
                benchmark_json TEXT,
                quality_status TEXT,
                config_version TEXT,
                config_hash TEXT,
                created_at TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_intraday_alert_state (
                trade_date TEXT,
                event_key TEXT,
                cycle INTEGER,
                event_type TEXT,
                subject_code TEXT,
                subject_name TEXT,
                direction TEXT,
                state TEXT,
                severity INTEGER,
                hit_count INTEGER,
                miss_count INTEGER,
                first_seen_at TEXT,
                last_seen_at TEXT,
                last_sent_state TEXT,
                last_sent_at TEXT,
                cooldown_until TEXT,
                evidence_hash TEXT,
                evidence_json TEXT,
                updated_at TEXT
            )
        """))
        # Exact production sm_stock_current schema (intentionally NO open/high/pre_close columns!)
        conn.execute(text("""
            CREATE TABLE sm_stock_current (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                stock_code TEXT NOT NULL,
                short_name TEXT,
                price REAL,
                `change` REAL,
                change_pct REAL,
                volume REAL,
                amount REAL,
                snapshot_at TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_snapshot (
                stock_code TEXT PRIMARY KEY,
                short_name TEXT,
                industry TEXT,
                price REAL,
                open REAL,
                high REAL,
                pre_close REAL,
                change_pct REAL,
                volume REAL,
                trade_date TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code TEXT NOT NULL,
                trade_date TEXT NOT NULL,
                k_type INTEGER NOT NULL,
                adjust_type INTEGER NOT NULL,
                open REAL,
                high REAL,
                low REAL,
                close REAL,
                volume REAL,
                amount REAL,
                change_pct REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_capital_flow_daily (
                stock_code TEXT NOT NULL,
                trade_date TEXT NOT NULL,
                main_net_inflow REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE si_trade_calendar (
                trade_date TEXT PRIMARY KEY,
                trade_status INTEGER NOT NULL
            )
        """))
    return eng


def _seed_1229_scenario(eng):
    _PREV_AMT_CACHE.clear()
    _WATCH_BASE_CACHE.clear()
    # Build 25 trading dates ending 2026-12-28
    d0 = date(2026, 11, 20)
    tdates = []
    cur = d0
    while len(tdates) < 25:
        if cur.weekday() < 5:
            tdates.append(cur.isoformat())
        cur += timedelta(days=1)
    # Replace final date with 2026-12-28 for clarity
    tdates[-1] = "2026-12-28"

    with eng.begin() as conn:
        for td in tdates + ["2026-12-29"]:
            conn.execute(
                text("INSERT OR REPLACE INTO si_trade_calendar (trade_date, trade_status) VALUES (:d, 1)"),
                {"d": td},
            )
        # Seed two 计算机 mainboard stocks: 601360 (ready watch, +5.8% live) & 603232 (overheated, +8.5% live)
        for sc, nm in (("601360", "三六零"), ("603232", "格尔软件"), ("002439", "启明星辰")):
            conn.execute(
                text(
                    "INSERT INTO sm_stock_snapshot (stock_code, short_name, industry, price, open, high, pre_close, change_pct, volume, trade_date) "
                    "VALUES (:sc, :nm, '计算机', 10.0, 9.9, 10.2, 9.8, 2.0, 500000, '2026-12-28')"
                ),
                {"sc": sc, "nm": nm},
            )
            for idx, td in enumerate(tdates):
                cl = 9.0 + idx * 0.05
                amt = 5.0e8 if td == "2026-12-28" else 3.0e8
                chg = 3.5 if td == "2026-12-28" else 0.5
                conn.execute(
                    text(
                        "INSERT INTO sm_stock_kline (stock_code, trade_date, k_type, adjust_type, open, high, low, close, volume, amount, change_pct) "
                        "VALUES (:sc, :td, 1, 0, :o, :h, :l, :c, 500000, :a, :chg)"
                    ),
                    {"sc": sc, "td": td, "o": cl, "h": cl * 1.02, "l": cl * 0.99, "c": cl, "a": amt, "chg": chg},
                )
            for td in tdates[-5:]:
                conn.execute(
                    text(
                        "INSERT INTO sm_stock_capital_flow_daily (stock_code, trade_date, main_net_inflow) "
                        "VALUES (:sc, :td, :mni)"
                    ),
                    {"sc": sc, "td": td, "mni": 1.2e8 if sc == "601360" else 0.8e8},
                )
        # Seed total previous day market volume (~11,300yi) via a large filler row
        conn.execute(
            text(
                "INSERT INTO sm_stock_kline (stock_code, trade_date, k_type, adjust_type, open, high, low, close, volume, amount, change_pct) "
                "VALUES ('600519', '2026-12-28', 1, 0, 1500, 1510, 1490, 1500, 1000, :a, 0.2)"
            ),
            {"a": 11290e8},
        )
        # Live quotes on 2026-12-29
        for sc, nm, px, chg_v, pct in (
            ("601360", "三六零", 10.78, 0.58, 5.69),
            ("603232", "格尔软件", 11.05, 0.85, 8.33),
            ("002439", "启明星辰", 11.22, 1.02, 10.0),
        ):
            conn.execute(
                text(
                    "INSERT INTO sm_stock_current (stock_code, short_name, price, `change`, change_pct, volume, amount, snapshot_at) "
                    "VALUES (:sc, :nm, :px, :cv, :pct, 800000, 9e8, '2026-12-29 11:30:02')"
                ),
                {"sc": sc, "nm": nm, "px": px, "cv": chg_v, "pct": pct},
            )
        # Intraday observations: 10:15 dip (35.5% up) -> 11:30 reversal (61.4% up, 计算机 +4.46% / 97% up)
        sec_json = json.dumps({
            "available": True,
            "items": [
                {"name": "计算机", "equal_weight_return_pct": 4.46, "median_return_pct": 3.67, "positive_breadth_pct": 96.8, "amount": 994e8},
                {"name": "通信", "equal_weight_return_pct": 3.34, "median_return_pct": 2.50, "positive_breadth_pct": 92.0, "amount": 588e8},
                {"name": "银行", "equal_weight_return_pct": -0.60, "median_return_pct": -0.50, "positive_breadth_pct": 22.0, "amount": 180e8},
            ],
        }, ensure_ascii=False)
        bench_json = json.dumps({
            "available": True,
            "by_code": {
                "000688": {"instrument_name": "科创50", "price": 1020.0, "change_pct": 1.85},
                "399006": {"instrument_name": "创业板指", "price": 2150.0, "change_pct": 1.02},
                "000300": {"instrument_name": "沪深300", "price": 3950.0, "change_pct": 0.39},
            },
        }, ensure_ascii=False)
        for obs_id, sm, ts, up, med, ew, amt in (
            ("obs-45", 45, "2026-12-29 10:15:00", 35.5, -0.42, -0.35, 4299e8),
            ("obs-120", 120, "2026-12-29 11:30:00", 61.4, 0.65, 0.90, 7640e8),
        ):
            conn.execute(
                text("""
                    INSERT INTO sm_intraday_alert_observation (
                        observation_id, trade_date, source_snapshot_at, observed_at, session_minute,
                        source_provider, source_receipt_id, expected_count, observed_count, coverage,
                        median_return_pct, equal_weight_return_pct, positive_breadth_pct, total_amount,
                        amount_delta, market_json, sector_json, key_stock_json, style_json, benchmark_json,
                        quality_status, config_version, config_hash, created_at
                    ) VALUES (
                        :oid, '2026-12-29', :ts, :ts, :sm,
                        'gj_big_qmt_inner', :oid, 5500, 5500, 1.0,
                        :med, :ew, :up, :amt,
                        1e8, '{}', :sj, '{}', '{}', :bj,
                        'PASS', 'v1', 'h', :ts
                    )
                """),
                {"oid": obs_id, "ts": ts, "sm": sm, "med": med, "ew": ew, "up": up, "amt": amt, "sj": sec_json, "bj": bench_json},
            )


def test_estimate_full_day_amount_curve():
    assert estimate_full_day_amount_yi(200.0, 2) is None
    assert estimate_full_day_amount_yi(0.0, 60) is None
    est_mid = estimate_full_day_amount_yi(7640.0, 120)
    assert est_mid is not None and 12150.0 <= est_mid <= 12250.0
    assert estimate_full_day_amount_yi(12500.0, 240) == 12500.0


def test_build_live_intraday_pulse_reproduces_1229_reversal_and_radar_ignition():
    eng = _make_sqlite_intraday_db()
    _seed_1229_scenario(eng)
    radar = {
        "active": True,
        "sectors": [{"industry": "计算机", "core_count": 4, "sample_names": ["三六零", "网宿科技"]}],
        "hot_clusters": [
            {"concept_name": "网络安全", "leaders": [{"stock_code": "002439", "stock_name": "启明星辰", "change_pct": 10.0, "is_zt": True}]}
        ],
    }
    decision = {"status": "CASH", "headline": "⚪ 今天空仓"}

    pulse = build_live_intraday_pulse(
        eng,
        close_trade_date="2026-12-28",
        mainline_radar=radar,
        decision=decision,
        today="2026-12-29",
    )
    assert pulse["active"] is True
    assert pulse["regime_code"] == "INTRADAY_REVERSAL"
    assert pulse["diverged_from_plan"] is True
    assert pulse["metrics"]["rebound_from_low_pct"] == 25.9
    assert pulse["radar_live"]["ignited_industries"] == ["计算机"]
    assert pulse["benchmarks"][0]["name"] == "科创50" and pulse["benchmarks"][0]["change_pct"] == 1.85

    watch_by_code = {w["stock_code"]: w for w in pulse["watch_candidates"]}
    assert "601360" in watch_by_code and watch_by_code["601360"]["watch_status"] == "WATCH_READY"
    assert "603232" in watch_by_code and watch_by_code["603232"]["watch_status"] == "OVERHEATED"

    annotated = apply_live_quotes_to_radar(radar, pulse)
    assert annotated["sectors"][0]["ignited"] is True
    assert annotated["sectors"][0]["live_return_pct"] == 4.46
    assert annotated["hot_clusters"][0]["leaders"][0]["live_change_pct"] == 10.0

    # After EOD close updates close_trade_date to 2026-12-29, live pulse deactivates cleanly
    eod_pulse = build_live_intraday_pulse(
        eng, close_trade_date="2026-12-29", mainline_radar=radar, decision=decision, today="2026-12-29"
    )
    assert eod_pulse["active"] is False


def test_scan_holding_risk_reads_real_sm_stock_current_without_open_col(monkeypatch):
    eng = _make_sqlite_intraday_db()
    with eng.begin() as conn:
        # Live tick on 2026-12-29 in sm_stock_current (NO open/high/pre_close columns) drops -8% vs cost 10.0
        conn.execute(
            text(
                "INSERT INTO sm_stock_current (stock_code, short_name, price, `change`, change_pct, volume, amount, snapshot_at) "
                "VALUES ('600843', '上工申贝', 9.15, -0.85, -8.50, 900000, 8e8, '2026-12-29 10:20:00')"
            )
        )
        # Snapshot is still stale on yesterday's trade_date (2026-12-28) — exact production condition!
        conn.execute(
            text(
                "INSERT INTO sm_stock_snapshot (stock_code, short_name, industry, price, open, high, pre_close, change_pct, volume, trade_date) "
                "VALUES ('600843', '上工申贝', '机械设备', 10.0, 9.9, 10.1, 9.8, 2.0, 400000, '2026-12-28')"
            )
        )
    monkeypatch.setattr(
        "server.common.battle_chain_delivery.load_merged_real_positions",
        lambda conn: [{"stock_code": "600843", "short_name": "上工申贝", "cost_price": 10.0, "last_price": 10.0, "qty": 1000}],
    )
    res = scan_holding_risk_discipline_alerts(
        eng,
        eng,
        mode="shadow",
        now=datetime(2026, 12, 29, 10, 20, 0),
    )
    assert res["checked"] == 1
    assert res["triggered"] >= 1
    assert any(a["rule"] == "HARD_STOP" for a in res["alerts"])


def test_scan_intraday_reversal_radar_alert_live_dedup(monkeypatch):
    eng = _make_sqlite_intraday_db()
    _seed_1229_scenario(eng)
    fake_pool = {
        "close_trade_date": "2026-12-28",
        "decision": {"status": "CASH", "headline": "⚪ 今天空仓"},
        "mainline_radar": {
            "active": True,
            "sectors": [{"industry": "计算机", "core_count": 4, "sample_names": ["三六零"]}],
            "hot_clusters": [],
        },
    }
    monkeypatch.setattr("server.engine.strategy_four_lanes.load_action_pool", lambda _e: fake_pool)

    sent_payloads = []
    def _fake_send(webhook, content, **kwargs):
        sent_payloads.append((webhook, content, kwargs))
        return SimpleNamespace(success=True)

    r1 = scan_intraday_reversal_radar_alert(
        eng,
        eng,
        mode="live",
        now=datetime(2026, 12, 29, 11, 30, 0),
        delivery_fn=_fake_send,
        webhook_getter=lambda kind, required=False: "https://example.invalid/hook" if kind == "intraday" else "",
    )
    assert r1["active"] is True
    assert r1["triggered"] == 2
    assert r1["delivered"] == 2
    assert len(sent_payloads) == 1
    assert "计算机" in sent_payloads[0][1]
    assert "三六零" in sent_payloads[0][1]

    # Second run same day must deduplicate completely (zero spam)
    r2 = scan_intraday_reversal_radar_alert(
        eng,
        eng,
        mode="live",
        now=datetime(2026, 12, 29, 11, 31, 0),
        delivery_fn=_fake_send,
        webhook_getter=lambda kind, required=False: "https://example.invalid/hook",
    )
    assert r2["triggered"] == 2
    assert r2["fresh"] == 0
    assert r2["delivered"] == 0
    assert len(sent_payloads) == 1
