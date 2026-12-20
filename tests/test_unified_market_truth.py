# -*- coding: utf-8 -*-
from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.common.battle_chain_delivery import (
    dispatch_battle_chain,
    load_unified_battle_bundle,
    render_battle_chain_markdown,
)
from server.engine.market_events import classify_event_item
from server.engine.market_truth import (
    build_market_truth_snapshot,
    classify_market_state,
    classify_sentiment_cycle,
    evaluate_no_trade_gate,
    transition_market_state,
)
from server.engine.strategy_four_lanes import (
    build_four_lane_pool,
    compute_four_lane_scorecard,
    confirm_auction_pool,
    evaluate_holding_handoffs,
)


def _sqlite_market_db():
    engine = create_engine(
        "sqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_strategy_center_config (
                strategy_key VARCHAR(40) PRIMARY KEY,
                enabled INTEGER NOT NULL DEFAULT 1,
                base_weight REAL NOT NULL DEFAULT 1.0,
                config_json TEXT,
                version INTEGER NOT NULL DEFAULT 1,
                updated_by VARCHAR(80),
                updated_at DATETIME
            )
        """))
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date DATE PRIMARY KEY, trade_status INTEGER NOT NULL)"))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code VARCHAR(16), trade_date DATE, k_type INT, adjust_type INT,
                open REAL, high REAL, low REAL, close REAL, pre_close REAL,
                change_pct REAL, volume REAL, amount REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_snapshot (
                stock_code VARCHAR(16) PRIMARY KEY, short_name VARCHAR(64), industry VARCHAR(64),
                open REAL, price REAL, pre_close REAL, change_pct REAL,
                main_net_inflow REAL, turnover_ratio REAL, change_5d REAL, market_cap REAL,
                is_holding INT DEFAULT 0
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_capital_flow_daily (
                stock_code VARCHAR(16), trade_date DATE, main_net_inflow REAL
            )
        """))
        conn.execute(text("CREATE TABLE sm_concept_east_kline (index_code VARCHAR(32), trade_date DATE, k_type INT, change_pct REAL, amount REAL, close REAL)"))
        conn.execute(text("CREATE TABLE si_concept_code_east (concept_code VARCHAR(32) PRIMARY KEY, name VARCHAR(64))"))
        conn.execute(text("CREATE TABLE sm_concept_capital_flow_east (days_type INT, index_code VARCHAR(32), index_name VARCHAR(64), main_net_inflow REAL, snapshot_at DATETIME)"))
        conn.execute(text("CREATE TABLE si_concept_constituent_east (concept_code VARCHAR(32), stock_code VARCHAR(16), short_name VARCHAR(64))"))
        conn.execute(text("CREATE TABLE st_quant_review_digest (review_date DATE PRIMARY KEY, market_structure_json TEXT)"))
        conn.execute(text("CREATE TABLE st_news_flash (title TEXT, content TEXT, publish_time DATETIME, stocks TEXT)"))
        conn.execute(text("CREATE TABLE si_notice_eastmoney (stock_code VARCHAR(16), title TEXT, notice_date DATE)"))

        # Populate 30 trading days of clean synthetic bars for 4 stocks + 1 concept
        start = date(2026, 11, 2)
        days = []
        cur = start
        while len(days) < 30:
            if cur.weekday() < 5:
                days.append(cur)
                conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": cur.isoformat()})
            cur += timedelta(days=1)

        conn.execute(text("INSERT INTO si_concept_code_east VALUES ('BK_AI', '算力芯片')"))
        for idx_d, d in enumerate(days):
            ds = d.isoformat()
            # Concept strong in recent days
            c_pct = 3.8 if idx_d >= 25 else 0.4
            conn.execute(text("INSERT INTO sm_concept_east_kline VALUES ('BK_AI', :d, 1, :p, 8000000000, :cl)"),
                         {"d": ds, "p": c_pct, "cl": 1000.0 + idx_d * 5.0})
            # 000001: dragon limit-up leader; 000002: swing pullback; 000003: breakout main_wave; 000004: second limit-up
            for code, name, base_p, last_pct, vol_scale in [
                ("000001", "龙头科技", 10.0, 10.0, 1.5),
                ("000002", "波段承接", 20.0, -0.8, 0.7),
                ("000003", "主升中军", 30.0, 5.2, 1.6),
                ("000004", "算力二板", 15.0, 10.0, 1.4),
            ]:
                # Smooth rising trend, final day matches role
                px = base_p * (1.0 + 0.005 * idx_d)
                prev = base_p * (1.0 + 0.005 * max(0, idx_d - 1))
                if idx_d == 25:
                    pct = last_pct
                    cl = prev * (1.0 + pct / 100.0)
                    op = prev * (1.01 if pct >= 0 else 0.995)
                    hi = max(op, cl)
                    lo = min(op, cl)
                    vol = 1000000 * vol_scale
                else:
                    pct = 0.5 if idx_d < 25 else 2.5
                    cl = prev * (1.0 + pct / 100.0)
                    op = prev * 1.002
                    hi = cl * 1.01
                    lo = op * 0.995
                    vol = 1000000
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,:op,:hi,:lo,:cl,:pre,:pct,:vol,600000000)"),
                    {"c": code, "d": ds, "op": op, "hi": hi, "lo": lo, "cl": cl, "pre": prev, "pct": pct, "vol": vol},
                )
                conn.execute(
                    text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c,:d,120000000)"),
                    {"c": code, "d": ds},
                )
        for code, name in [("000001", "龙头科技"), ("000002", "波段承接"), ("000003", "主升中军"), ("000004", "算力二板")]:
            conn.execute(text("INSERT INTO si_concept_constituent_east VALUES ('BK_AI', :c, :n)"), {"c": code, "n": name})
            conn.execute(
                text("INSERT INTO sm_stock_snapshot VALUES (:c,:n,'算力芯片',11.0,11.0,10.0,5.0,120000000,6.5,5.0,20000000000,0)"),
                {"c": code, "n": name},
            )
        conn.execute(text("INSERT INTO sm_concept_capital_flow_east VALUES (1,'BK_AI','算力芯片',500000000,'2026-12-07 15:00:00')"))
        conn.execute(text("INSERT INTO st_news_flash VALUES ('央行宣布降准0.5个百分点利好算力芯片','重磅政策释放流动性','2026-12-07 08:10:00','000001')"))
    return engine, days


def test_sentiment_hysteresis_and_no_trade_gate():
    # EBB cycle stays EBB on a single mild bounce (anti-whipsaw)
    prev_ebb = {"sentiment": {"cycle": "EBB", "repair_streak": 0}}
    mild_day = {"up_coverage_pct": 52.0, "return_median_pct": 0.2, "limit_up_count": 40, "limit_down_count": 8, "broken_rate_pct": 25.0, "max_boards": 3, "amount_change_pct": 2.0}
    s1 = classify_sentiment_cycle(mild_day, previous_truth=prev_ebb, mainline_count=1)
    assert s1["cycle"] == "EBB"
    assert s1["repair_streak"] == 1

    # Second consecutive mild day exits EBB -> START
    s2 = classify_sentiment_cycle(mild_day, previous_truth={"sentiment": s1}, mainline_count=1)
    assert s2["cycle"] == "START"

    # RED No-Trade gate triggers on EBB / extreme selloff / 3d negative without mainline
    gate_red = evaluate_no_trade_gate(
        sentiment={"cycle": "EBB", "label": "退潮防守期", "position_cap_pct": 10},
        metrics={"up_coverage_pct": 25.0, "return_median_pct": -2.1, "negative_median_streak": 3},
        mainlines=[],
    )
    assert gate_red["light"] == "RED"
    assert gate_red["no_trade"] is True
    assert "short_term" in gate_red["frozen_lanes"]
    assert "main_wave" in gate_red["frozen_lanes"]

    # Absorbed V2 transition helper remains functional after deleting market_state_v2.py
    v2 = transition_market_state({"risk_score": 85, "market_change_pct": -3.5, "breadth_pct": 15, "trend_score": 20, "switch_score": 60})
    assert v2["final_state"] == "extreme_event"
    assert classify_market_state({})["candidate_state"] == "unknown"


def test_structured_event_classification_and_digestion():
    ml = [{"concept_code": "BK_AI", "name": "算力芯片", "stage": "FERMENT", "change_pct": 4.2, "cum_3d_pct": 10.5, "leaders": [{"stock_code": "000001", "stock_name": "龙头科技", "change_pct": 10.0}]}]
    ev = classify_event_item(
        title="央行重磅政策扶持算力芯片产业发展",
        published_at="2026-12-20 08:30:00",
        mainlines=ml,
        holding_codes={"000001": "龙头科技"},
    )
    assert ev["priority"] == "P0_CRITICAL"
    assert ev["direction"] == "BULLISH"
    assert ev["digestion"] == "PRICED_IN"
    assert "算力芯片" in ev["matched_mainlines"]
    assert ev["hits_holding"] is True
    assert "龙头科技" in ev["market_reaction"]

    # Routine ETF premium suspension must NOT trigger P0 noise
    etf_ev = classify_event_item(
        title="纳指ETF汇添富：将于12月21日开市起至当日10:30停牌",
        content="常规溢价风险提示停牌",
        published_at="2026-12-20 08:30:00",
    )
    assert etf_ev["priority"] != "P0_CRITICAL"


def test_four_lanes_auction_handoffs_and_battle_chain_delivery(monkeypatch):
    engine, days = _sqlite_market_db()
    target_d = days[25].isoformat()

    # 1. Build unified Market Truth + 4-lane pool + auction confirmation
    truth = build_market_truth_snapshot(engine, trade_date=target_d, persist=True, force=True)
    assert truth["status"] == "READY"
    assert len(truth["mainlines"]) >= 1
    pool = build_four_lane_pool(engine, truth, persist=True, force=True)
    assert pool["status"] == "READY"
    assert pool["total_candidates"] >= 1

    # Auction gate marks limit-up/over-consensus & weak/nuclear opens as INVALIDATED, valid open as EXECUTABLE
    confirmed = confirm_auction_pool(
        engine,
        pool,
        quotes_by_code={
            "000001": {"open": 12.10, "pre_close": 11.00, "change_pct": 10.0},
            "000002": {"open": 19.00, "pre_close": 20.00, "change_pct": -5.0},
            "000003": {"open": 30.60, "pre_close": 30.00, "change_pct": 2.0},
            "000004": {"open": 15.30, "pre_close": 15.00, "change_pct": 2.0},
        },
        sector_quotes={"算力芯片": {"change_pct": 2.2}},
        persist=True,
    )
    assert confirmed["stage"] == "AUCTION_CONFIRMED"
    statuses = {it["stock_code"]: (it["auction_status"], it.get("auction_reason_code")) for items in confirmed["lanes"].values() for it in items}
    if "000001" in statuses:
        assert statuses["000001"] == ("INVALIDATED", "OVER_CONSENSUS_OR_LIMIT")
    if "000002" in statuses:
        assert statuses["000002"] == ("INVALIDATED", "NUCLEAR_WEAK_OPEN")
    if "000003" in statuses:
        assert statuses["000003"][0] == "EXECUTABLE"

    # 2. Holding handoffs + anti-bagholding redline + short-term next-day cash-in
    handoffs = evaluate_holding_handoffs(
        [
            {"stock_code": "000001", "stock_name": "龙头科技", "lane": "short_term", "close": 12.0, "ma5": 11.2, "ma10": 10.5, "ma20": 10.0, "pnl_pct": 6.0, "mainline_name": "算力芯片"},
            {"stock_code": "000009", "stock_name": "破位反例", "lane": "short_term", "close": 9.0, "ma5": 9.8, "ma10": 10.0, "ma20": 10.2, "pnl_pct": -6.5},
            {"stock_code": "000008", "stock_name": "次日不及预期", "lane": "short_term", "close": 10.1, "ma5": 10.4, "ma10": 9.9, "ma20": 9.5, "pnl_pct": 0.5, "change_pct": -1.2},
        ],
        {"mainlines": [{"name": "算力芯片", "stage": "FERMENT"}]},
    )
    by_c = {h["stock_code"]: h["to_lane"] for h in handoffs}
    assert by_c["000001"] == "main_wave"
    assert by_c["000009"] == "EXIT_STOP"
    assert by_c["000008"] == "EXIT_CASH_IN"

    # 3. Dual-metric scorecard (ALL vs FILLABLE)
    sc = compute_four_lane_scorecard(engine, as_of_date=days[-1].isoformat(), persist=True)
    assert sc["pool_days_recorded"] == 1
    assert "short_term" in sc["lanes"] and "swing" in sc["lanes"]

    # 4. Converged WeCom delivery & shared hash with Web bundle
    sent: list[dict] = []
    monkeypatch.setattr("server.common.battle_chain_delivery.get_wecom_webhook", lambda kind="default", required=False: f"https://example.invalid/{kind}")
    monkeypatch.setattr(
        "server.common.battle_chain_delivery.deliver_markdown",
        lambda wh, msg, **kw: (sent.append({"channel": kw["webhook_kind"], "kind": kw["delivery_kind"], "msg": msg}) or SimpleNamespace(delivery_id="bc-1", idempotent_replay=False, success=True)),
    )
    dispatched = dispatch_battle_chain(engine, "review", trade_date=target_d, push=True)
    assert dispatched["status"] == "OK"
    assert dispatched["delivery"]["status"] == "DELIVERED"
    assert sent[0]["channel"] == "briefing"

    web_bundle = load_unified_battle_bundle(engine, trade_date=target_d)
    assert web_bundle["truth_hash"] == dispatched["truth_hash"]
    assert web_bundle["content_sha256"] == dispatched["content_sha256"]

    # Intraday with no P0/handoff/no-trade does not spam WeCom
    quiet = render_battle_chain_markdown(
        "intraday",
        market_truth={"trade_date": target_d, "sentiment": {"cycle": "START", "label": "启动"}, "no_trade_gate": {"light": "GREEN", "no_trade": False}, "metrics": {}, "mainlines": []},
        event_stream={"events": []},
    )
    assert quiet["should_push"] is False


def test_market_truth_api_route(monkeypatch):
    from server.api.routers import strategy_center as sc_router

    engine, days = _sqlite_market_db()
    target_d = days[25].isoformat()
    monkeypatch.setattr(sc_router, "get_engine", lambda: engine)
    app = FastAPI()
    app.include_router(sc_router.router, prefix="/api")
    client = TestClient(app)
    resp = client.get(f"/api/strategy-center/market-truth?trade_date={target_d}")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "READY"
    assert body["trade_date"] == target_d
    assert "market_truth" in body and "action_pool" in body and "scorecard" in body


def test_battle_chain_schedule_calendar_guard():
    from tools.run_battle_chain import should_skip_scheduled_run

    engine, _ = _sqlite_market_db()
    # Sunday (2026-12-20) -> skipped for daily windows & weekly
    assert should_skip_scheduled_run(engine, "auction", today=date(2026, 12, 20)) is not None
    assert should_skip_scheduled_run(engine, "weekly", today=date(2026, 12, 20)) is not None
    # Monday (2026-11-02 is in calendar) -> daily runs, weekly skips
    assert should_skip_scheduled_run(engine, "auction", today=date(2026, 11, 2)) is None
    assert should_skip_scheduled_run(engine, "weekly", today=date(2026, 11, 2)) is not None
    # Friday (2026-11-06 is in calendar) -> weekly runs
    assert should_skip_scheduled_run(engine, "weekly", today=date(2026, 11, 6)) is None
