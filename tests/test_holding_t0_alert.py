from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from biz.intraday_alert.core import _state_rows, scan_holding_t0_pullback_alerts
from server.api.routers import holding_strategy
from server.common.holding_t0_alert import (
    evaluate_intraday_t0_pullback,
    format_holding_t0_wecom_markdown,
    load_holding_intraday_bars,
    load_holding_live_news,
    resolve_intraday_vwap,
)


def _sqlite_upsert_state(connection, td, st):
    import json as _json
    connection.execute(
        text(
            """
            INSERT INTO st_intraday_alert_state (
                trade_date, event_key, cycle, event_type, subject_code,
                subject_name, direction, state, severity, hit_count, miss_count,
                first_seen_at, last_seen_at, last_sent_state, last_sent_at,
                cooldown_until, evidence_hash, evidence_json, updated_at
            ) VALUES (
                :trade_date, :event_key, :cycle, :event_type, :subject_code,
                :subject_name, :direction, :state, :severity, :hit_count, :miss_count,
                :first_seen_at, :last_seen_at, :last_sent_state, :last_sent_at,
                :cooldown_until, :evidence_hash, :evidence_json, :updated_at
            )
            ON CONFLICT(trade_date, event_key) DO UPDATE SET
                cycle=excluded.cycle, event_type=excluded.event_type,
                subject_code=excluded.subject_code, subject_name=excluded.subject_name,
                direction=excluded.direction, state=excluded.state,
                severity=excluded.severity, hit_count=excluded.hit_count,
                miss_count=excluded.miss_count, first_seen_at=excluded.first_seen_at,
                last_seen_at=excluded.last_seen_at, last_sent_state=excluded.last_sent_state,
                last_sent_at=excluded.last_sent_at, cooldown_until=excluded.cooldown_until,
                evidence_hash=excluded.evidence_hash, evidence_json=excluded.evidence_json,
                updated_at=excluded.updated_at
            """
        ),
        {
            "trade_date": td.isoformat() if hasattr(td, "isoformat") else str(td),
            "event_key": st["event_key"],
            "cycle": int(st.get("cycle") or 1),
            "event_type": st.get("event_type"),
            "subject_code": st.get("subject_code"),
            "subject_name": st.get("subject_name"),
            "direction": st.get("direction"),
            "state": st.get("state"),
            "severity": int(st.get("severity") or 0),
            "hit_count": int(st.get("hit_count") or 0),
            "miss_count": int(st.get("miss_count") or 0),
            "first_seen_at": str(st.get("first_seen_at") or ""),
            "last_seen_at": str(st.get("last_seen_at") or ""),
            "last_sent_state": st.get("last_sent_state"),
            "last_sent_at": str(st.get("last_sent_at")) if st.get("last_sent_at") else None,
            "cooldown_until": str(st.get("cooldown_until")) if st.get("cooldown_until") else None,
            "evidence_hash": "h",
            "evidence_json": _json.dumps(st.get("evidence") or {}, ensure_ascii=False),
            "updated_at": str(st.get("updated_at") or ""),
        },
    )


def _sqlite_engine():
    return create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )


def test_resolve_intraday_vwap_handles_shares_hands_and_corrupt_bounds():
    assert resolve_intraday_vwap(
        amount=10_000_000.0, volume=1_000_000, low_price=9.5, high_price=10.5, price=9.8
    ) == 10.0
    assert resolve_intraday_vwap(
        amount=10_000_000.0, volume=10_000, low_price=9.5, high_price=10.5, price=9.8
    ) == 10.0
    assert resolve_intraday_vwap(
        avg_price=99.0, amount=1000.0, volume=10, low_price=9.5, high_price=10.5, price=9.8
    ) is None


def test_evaluate_intraday_t0_pullback_covers_etf_stocks_and_t1_guard():
    etf_res = evaluate_intraday_t0_pullback(
        stock_code="159915",
        short_name="创业板ETF",
        price=2.37,
        open_price=2.45,
        high_price=2.47,
        low_price=2.35,
        pre_close=2.41,
        amount=500_000_000.0,
        volume=205_000_000,
        shares=10_000,
        sellable_shares=10_000,
        trade_date="2026-12-04",
        as_of="2026-12-04 14:30:00",
        peak_time="09:35",
    )
    assert etf_res["triggered"] is True
    assert etf_res["severity"] == "HIGH"
    assert etf_res["pattern_label"] == "高开低走"
    assert etf_res["can_sell_t0"] is True
    assert etf_res["advice"] == "先卖做T"
    assert etf_res["suggested_shares"] == 5000

    huace_res = evaluate_intraday_t0_pullback(
        stock_code="300133",
        short_name="华策影视",
        price=7.80,
        open_price=8.05,
        high_price=8.50,
        low_price=7.75,
        pre_close=8.00,
        vwap=8.12,
        shares=8300,
        sellable_shares=8300,
        t1_blocked=False,
        trade_date="2026-12-04",
        as_of="2026-12-04 14:40:00",
    )
    assert huace_res["triggered"] is True
    assert huace_res["severity"] == "HIGH"
    assert huace_res["can_sell_t0"] is True
    assert huace_res["suggested_shares"] == 4100

    t1_res = evaluate_intraday_t0_pullback(
        stock_code="300115",
        short_name="长盈精密",
        price=25.71,
        open_price=26.50,
        high_price=28.34,
        low_price=25.60,
        pre_close=26.20,
        vwap=26.90,
        shares=1500,
        sellable_shares=0,
        t1_blocked=True,
        trade_date="2026-12-04",
        as_of="2026-12-04 14:40:00",
    )
    assert t1_res["triggered"] is True
    assert t1_res["can_sell_t0"] is False
    assert t1_res["suggested_shares"] == 0
    assert t1_res["advice"] == "今日买入T+1受限"

    watch_res = evaluate_intraday_t0_pullback(
        stock_code="600000",
        short_name="样本股",
        price=10.04,
        open_price=10.12,
        high_price=10.22,
        low_price=10.01,
        pre_close=10.05,
        vwap=10.14,
        shares=2000,
        sellable_shares=2000,
        trade_date="2026-12-04",
        as_of="10:30",
    )
    assert watch_res["triggered"] is True
    assert watch_res["severity"] == "WATCH"

    steady_res = evaluate_intraday_t0_pullback(
        stock_code="600001",
        short_name="稳健股",
        price=10.50,
        open_price=10.10,
        high_price=10.55,
        low_price=10.05,
        pre_close=10.00,
        vwap=10.32,
        shares=1000,
        sellable_shares=1000,
        trade_date="2026-12-04",
        as_of="14:50",
    )
    assert steady_res["triggered"] is False
    assert steady_res["severity"] == "NONE"

    md = format_holding_t0_wecom_markdown([etf_res], trade_date="2026-12-04", as_of="2026-12-04 14:30:00")
    assert "2026-12-04 2026-12-04" not in md
    assert "创业板ETF（159915）" in md


def test_load_holding_intraday_bars_reads_minutes_and_etf_daily_kline():
    main_eng = _sqlite_engine()
    kline_eng = _sqlite_engine()
    with main_eng.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE sm_stock_minute ("
            "stock_code TEXT, trade_time TEXT, price REAL, avg_price REAL, volume REAL, amount REAL)"
        )
        conn.execute(
            text("INSERT INTO sm_stock_minute VALUES (:c, :t, :p, :avg, :v, :a)"),
            [
                {"c": "300133", "t": "2026-12-04 09:30:00", "p": 8.05, "avg": 8.05, "v": 10000, "a": 80500},
                {"c": "300133", "t": "2026-12-04 09:42:00", "p": 8.50, "avg": 8.28, "v": 20000, "a": 170000},
                {"c": "300133", "t": "2026-12-04 15:00:00", "p": 7.80, "avg": 8.12, "v": 15000, "a": 117000},
            ],
        )
    with kline_eng.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE sm_stock_kline ("
            "stock_code TEXT, short_name TEXT, k_type INT, adjust_type INT, trade_date TEXT, "
            "open REAL, high REAL, low REAL, close REAL, pre_close REAL, volume REAL, amount REAL)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE sm_etf_kline ("
            "etf_code TEXT, short_name TEXT, k_type INT, adjust_type INT, trade_date TEXT, "
            "open REAL, high REAL, low REAL, close REAL, pre_close REAL, volume REAL, amount REAL)"
        )
        conn.execute(
            text("INSERT INTO sm_stock_kline VALUES ('300133','华策影视',1,0,'2026-12-04',8.05,8.50,7.75,7.80,8.00,100000,800000)")
        )
        conn.execute(
            text("INSERT INTO sm_etf_kline VALUES ('159915','创业板ETF',1,0,'2026-12-04',2.45,2.47,2.35,2.37,2.41,200000,480000)")
        )

    try:
        bars = load_holding_intraday_bars(
            main_eng, kline_eng, codes=["300133", "159915"], trade_date="2026-12-04"
        )
        assert bars["300133"]["source"] == "sm_stock_minute"
        assert bars["300133"]["peak_time"] == "09:42"
        assert bars["300133"]["pre_close"] == 8.00
        assert bars["159915"]["source"] == "sm_etf_kline"
        assert bars["159915"]["short_name"] == "创业板ETF"
        assert bars["159915"]["close"] == 2.37
    finally:
        main_eng.dispose()
        kline_eng.dispose()


def test_scan_holding_t0_pullback_alerts_cooldown_escalation_and_failure_safety(monkeypatch):
    import json
    from biz.intraday_alert import core as alert_core

    eng = _sqlite_engine()
    with eng.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE st_intraday_alert_state ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, trade_date TEXT, event_key TEXT, "
            "cycle INT, event_type TEXT, subject_code TEXT, subject_name TEXT, direction TEXT, "
            "state TEXT, severity INT, hit_count INT, miss_count INT, "
            "first_seen_at TEXT, last_seen_at TEXT, last_sent_state TEXT, last_sent_at TEXT, "
            "cooldown_until TEXT, evidence_hash TEXT, evidence_json TEXT, updated_at TEXT, "
            "UNIQUE(trade_date, event_key))"
        )
        conn.exec_driver_sql(
            "CREATE TABLE st_user_portfolio ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code TEXT, short_name TEXT, "
            "cost_price REAL, shares INT, position_date TEXT)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE sm_stock_minute ("
            "stock_code TEXT, trade_time TEXT, price REAL, avg_price REAL, volume REAL, amount REAL)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE st_public_quote_current_v2 ("
            "stock_code TEXT, trade_date TEXT, quality_status TEXT, source_count INT, "
            "price REAL, pre_close REAL, volume REAL, amount REAL, quote_at TEXT)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE st_portfolio_public_quote_v1 ("
            "stock_code TEXT, trade_date TEXT, quality_status TEXT, source_count INT, "
            "price REAL, pre_close REAL, volume REAL, amount REAL, quote_at TEXT)"
        )
        conn.execute(
            text(
                "INSERT INTO st_user_portfolio (stock_code, short_name, cost_price, shares, position_date) "
                "VALUES ('159915', '创业板ETF', 2.40, 10000, '2026-12-01')"
            )
        )
        conn.execute(
            text("INSERT INTO sm_stock_minute VALUES (:c, :t, :p, :avg, :v, :a)"),
            [
                {"c": "159915", "t": "2026-12-04 09:30:00", "p": 2.45, "avg": 2.45, "v": 10000, "a": 24500},
                {"c": "159915", "t": "2026-12-04 09:35:00", "p": 2.47, "avg": 2.46, "v": 10000, "a": 24600},
            ],
        )
        conn.execute(
            text(
                "INSERT INTO st_public_quote_current_v2 VALUES "
                "('159915', '2026-12-04', 'PASS', 2, 2.42, 2.41, 100000, 244000, '2026-12-04 09:50:00')"
            )
        )

    monkeypatch.setattr(alert_core, "_upsert_state", _sqlite_upsert_state)

    sent_batches: list[str] = []

    def fake_deliver(_webhook, body, **_kwargs):
        sent_batches.append(body)

    base = datetime(2026, 12, 4, 9, 50)
    try:
        # 1) Failed delivery must not record last_sent_state or cooldown.
        with pytest.raises(RuntimeError, match="network down"):
            scan_holding_t0_pullback_alerts(
                eng,
                eng,
                mode="live",
                now=base,
                webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
                delivery_fn=lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("network down")),
            )

        # 2) WATCH is sent once and suppressed on immediate re-scan.
        r1 = scan_holding_t0_pullback_alerts(
            eng,
            eng,
            mode="live",
            now=base + timedelta(minutes=1),
            webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
            delivery_fn=fake_deliver,
        )
        assert r1["triggered"] == 1 and r1["delivered"] == 1
        assert r1["alerts"][0]["severity"] == "WATCH"

        # 3) _state_rows excludes HOLDING_T0_PULLBACK so market scan doesn't reset T0 state.
        with eng.connect() as conn:
            assert _state_rows(conn, base.date()) == {}

        r2 = scan_holding_t0_pullback_alerts(
            eng,
            eng,
            mode="live",
            now=base + timedelta(minutes=5),
            webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
            delivery_fn=fake_deliver,
        )
        assert r2["delivered"] == 0

        # 4) Escalation WATCH -> HIGH notifies immediately despite cooldown, then respects 30m cooldown.
        with eng.begin() as conn:
            conn.execute(
                text(
                    "UPDATE st_public_quote_current_v2 SET price = 2.37, quote_at = '2026-12-04 10:05:00' "
                    "WHERE stock_code = '159915'"
                )
            )
        r3 = scan_holding_t0_pullback_alerts(
            eng,
            eng,
            mode="live",
            now=base + timedelta(minutes=15),
            webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
            delivery_fn=fake_deliver,
        )
        assert r3["delivered"] == 1 and r3["alerts"][0]["severity"] == "HIGH"

        r4 = scan_holding_t0_pullback_alerts(
            eng,
            eng,
            mode="live",
            now=base + timedelta(minutes=25),
            webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
            delivery_fn=fake_deliver,
        )
        assert r4["delivered"] == 0

        r5 = scan_holding_t0_pullback_alerts(
            eng,
            eng,
            mode="live",
            now=base + timedelta(minutes=76),
            webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
            delivery_fn=fake_deliver,
        )
        assert r5["delivered"] == 1
        assert len(sent_batches) == 3

        # 5) Daily HIGH cap (max 2 HIGH alerts per stock per day): a 3rd HIGH after 60m is suppressed.
        r6 = scan_holding_t0_pullback_alerts(
            eng,
            eng,
            mode="live",
            now=base + timedelta(minutes=140),
            webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
            delivery_fn=fake_deliver,
        )
        assert r6["delivered"] == 0
        assert len(sent_batches) == 3
    finally:
        eng.dispose()


def test_holding_strategy_etf_daily_context_and_t0_pullback_override(monkeypatch):
    eng = _sqlite_engine()
    monkeypatch.setattr(
        holding_strategy,
        "_table_columns",
        lambda _engine, tbl: (
            {
                "etf_code", "trade_date", "trade_time", "k_type", "adjust_type",
                "open", "high", "low", "close", "pre_close", "volume", "amount",
                "etl_sync_at", "quality_status", "permission_status",
            }
            if tbl == "sm_etf_kline"
            else set()
        ),
    )
    with eng.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE sm_stock_kline ("
            "stock_code TEXT, trade_date TEXT, k_type INT, adjust_type INT, open REAL, high REAL, low REAL, close REAL, pre_close REAL, volume REAL, amount REAL)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE sm_etf_kline ("
            "etf_code TEXT, trade_date TEXT, trade_time TEXT, k_type INT, adjust_type INT, "
            "open REAL, high REAL, low REAL, close REAL, pre_close REAL, volume REAL, amount REAL, "
            "etl_sync_at TEXT, quality_status TEXT, permission_status TEXT)"
        )
        conn.execute(
            text(
                "INSERT INTO sm_etf_kline VALUES "
                "('159915', :d, :t, 1, 0, 2.40, 2.45, 2.35, 2.41, 2.40, 100000, 240000, :sync, 'VALIDATED', 'SUPPORTED')"
            ),
            [{"d": f"2026-11-{day:02d}", "t": f"2026-11-{day:02d} 15:00:00", "sync": f"2026-11-{day:02d} 16:00:00"} for day in range(1, 25)],
        )
        conn.execute(
            text(
                "INSERT INTO sm_etf_kline VALUES "
                "('159915', '2026-12-04', '2026-12-04 15:00:00', 1, 0, 2.45, 2.47, 2.35, 2.37, 2.41, 200000, 480000, '2026-12-04 16:00:00', 'VALIDATED', 'SUPPORTED')"
            )
        )

    try:
        ctx, err = holding_strategy._daily_price_context(
            eng,
            stock_code="159915",
            trade_date="2026-12-04",
            cutoff=datetime(2026, 12, 4, 16, 30),
            current_price=2.37,
        )
        assert err == ""
        assert ctx["latest_price"] == 2.37
        assert ctx["price_trade_date"] == "2026-12-04"
        assert ctx["ma20"] is not None

        exit_hold = {
            "exit_intent": "HOLD",
            "holding_action": "HOLD",
            "can_evaluate": True,
            "current_price": 2.37,
            "market_context": {"dominant_state": "RISK_ON", "status": "AVAILABLE", "risk_asset_cap": 1.0},
            "evidence": {"daily_price": ctx},
            "stop_loss": {"hard": {"price": 2.20}, "triggered": False},
            "trailing_take_profit": {"armed": False, "stop_price": None},
            "next_session_plan": {},
        }
        t0_high = evaluate_intraday_t0_pullback(
            stock_code="159915",
            short_name="创业板ETF",
            price=2.37,
            open_price=2.45,
            high_price=2.47,
            low_price=2.35,
            pre_close=2.41,
            vwap=2.439,
            shares=10000,
            sellable_shares=10000,
            t1_blocked=False,
            trade_date="2026-12-04",
            as_of="14:30",
        )
        res_sellable = holding_strategy.build_watchlist_holding_strategy(
            {
                "stock_code": "159915",
                "short_name": "创业板ETF",
                "shares": 10000,
                "sellable_shares": 10000,
                "t1_blocked": False,
                "cost_price": 2.40,
                "t0_pullback_alert": t0_high,
            },
            exit_hold,
        )
        assert res_sellable["action"] == "先卖做T"
        assert res_sellable["t0_pullback_alert"]["triggered"] is True

        t0_blocked = evaluate_intraday_t0_pullback(
            stock_code="159915",
            short_name="创业板ETF",
            price=2.37,
            open_price=2.45,
            high_price=2.47,
            low_price=2.35,
            pre_close=2.41,
            vwap=2.439,
            shares=10000,
            sellable_shares=0,
            t1_blocked=True,
            trade_date="2026-12-04",
            as_of="14:30",
        )
        res_t1 = holding_strategy.build_watchlist_holding_strategy(
            {
                "stock_code": "159915",
                "short_name": "创业板ETF",
                "shares": 10000,
                "sellable_shares": 0,
                "t1_blocked": True,
                "cost_price": 2.40,
                "t0_pullback_alert": t0_blocked,
            },
            exit_hold,
        )
        assert res_t1["action"] != "先卖做T"

        summary = holding_strategy.summarize_watchlist_holding_strategies([res_sellable, res_t1])
        assert set(summary.keys()) == {
            "holding_count",
            "sell_count",
            "reduce_count",
            "hold_count",
            "wait_data_count",
            "urgent_count",
        }
        assert summary["holding_count"] == 2
        assert summary["hold_count"] == 2
    finally:
        eng.dispose()


def test_causal_trigger_timeline_price_ranges_buyback_and_direct_news(monkeypatch):
    from biz.intraday_alert import core as alert_core

    minute_bars = [
        {"time": "09:30", "price": 8.28, "avg_price": 8.28},
        {"time": "09:31", "price": 8.50, "avg_price": 8.39},
        {"time": "10:13", "price": 8.26, "avg_price": 8.35},
        {"time": "10:25", "price": 8.20, "avg_price": 8.30},
        {"time": "15:00", "price": 7.80, "avg_price": 8.129},
    ]
    pullback = evaluate_intraday_t0_pullback(
        stock_code="300133",
        short_name="华策影视",
        price=7.80,
        open_price=8.28,
        high_price=8.50,
        low_price=7.80,
        pre_close=8.28,
        vwap=8.129,
        shares=8300,
        sellable_shares=8300,
        trade_date="2026-12-04",
        as_of="2026-12-04 15:00",
        peak_time="09:31",
        minute_bars=minute_bars,
    )
    assert pullback["triggered"] is True
    assert pullback["first_trigger_time"] == "10:25"
    assert pullback["first_trigger_price"] == 8.2
    assert pullback["sell_price_range"] == "7.80–8.13 元"
    assert pullback["buyback_price_range"] == "7.61–7.80 元"
    assert pullback["buyback_triggered"] is False
    assert pullback["action_side"] == "SELL"
    assert "首触 10:25" in pullback["signal_time_label"]

    bounce_bars = [
        {"time": "09:30", "price": 10.10, "avg_price": 10.10},
        {"time": "09:40", "price": 10.35, "avg_price": 10.22},
        {"time": "10:30", "price": 9.85, "avg_price": 10.05},
        {"time": "13:30", "price": 9.80, "avg_price": 10.00},
        {"time": "14:15", "price": 9.95, "avg_price": 9.98},
        {"time": "14:35", "price": 10.02, "avg_price": 10.00},
    ]
    buyback_res = evaluate_intraday_t0_pullback(
        stock_code="300001",
        short_name="回稳股",
        price=10.02,
        open_price=10.10,
        high_price=10.35,
        low_price=9.80,
        pre_close=10.00,
        vwap=10.00,
        shares=2000,
        sellable_shares=2000,
        today_sell_shares=1000,
        today_avg_sell_price=10.25,
        trade_date="2026-12-04",
        as_of="2026-12-04 14:35",
        peak_time="09:40",
        minute_bars=bounce_bars,
    )
    assert buyback_res["buyback_triggered"] is True
    assert buyback_res["action_side"] == "BUY"
    assert buyback_res["buyback_shares"] == 1000
    assert buyback_res["buyback_time"] == "14:35"

    eng = _sqlite_engine()
    try:
        with eng.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE st_news_flash (source TEXT, title TEXT, content TEXT, publish_time TEXT, subjects TEXT, stocks TEXT)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE si_notice_eastmoney (stock_code TEXT, title TEXT, column_name TEXT, notice_date TEXT, display_time TEXT, detail_url TEXT)"
            )
            conn.execute(
                text(
                    "INSERT INTO st_news_flash VALUES ('cls', '华策影视收到监管警示函风险提示', '涉及减持及监管函', '2026-12-04 10:15:00', '[]', '[{\"code\": \"300133\", \"name\": \"华策影视\"}]')"
                )
            )
            conn.execute(
                text(
                    "INSERT INTO si_notice_eastmoney VALUES ('300115', '长盈精密获重要新能源项目订单', '重大合同', '2026-12-04', '2026-12-04 14:10', 'https://data.eastmoney.com/notices/detail/300115/1.html')"
                )
            )
        news_map = load_holding_live_news(
            eng,
            [
                {"stock_code": "300133", "short_name": "华策影视"},
                {"stock_code": "300115", "short_name": "长盈精密"},
            ],
            trade_date="2026-12-04",
        )
        assert news_map["300133"][0]["direction"] == "RISK"
        assert news_map["300115"][0]["direction"] == "CATALYST"

        md = format_holding_t0_wecom_markdown([buyback_res], trade_date="2026-12-04", as_of="14:35")
        assert "建议接回 1000 股" in md
        assert "价区" in md

        # Verify run_intraday_scan still executes holding T0 scan even when QMT snapshot gate fails.
        called = []
        monkeypatch.setattr(alert_core, "_is_trade_day", lambda *_a, **_k: True)
        monkeypatch.setattr(alert_core, "session_minute", lambda _now: 30)
        monkeypatch.setattr(alert_core, "ensure_intraday_alert_tables", lambda *_a, **_k: None)
        monkeypatch.setattr("biz.intraday_alert.research.expire_research_batches", lambda *_a, **_k: 0)
        monkeypatch.setattr(
            alert_core,
            "_load_validated_snapshot_with_retry",
            lambda *_a, **_k: (_ for _ in ()).throw(alert_core.QualityGateError("snapshot_stale", "stale")),
        )
        monkeypatch.setattr(
            alert_core,
            "scan_holding_t0_pullback_alerts",
            lambda *_a, **_k: called.append("ran") or {"checked": 1, "triggered": 1, "delivered": 0},
        )
        with pytest.raises(alert_core.QualityGateError):
            alert_core.run_intraday_scan(eng, eng, mode="shadow", now=datetime(2026, 12, 4, 10, 0))
        assert called == ["ran"]
    finally:
        eng.dispose()


def test_holding_fast_quotes_and_10s_wecom_dedup(monkeypatch):
    from datetime import datetime, timedelta
    from biz.intraday_alert import core as alert_core
    from server.common import holding_fast_monitor as fast_mon
    from server.trading_v2 import public_quote_failover as pqf

    class _FakeResp:
        def __init__(self, payload_text: str):
            self.text = payload_text
            self._payload_text = payload_text
            self.encoding = "utf-8"

        def raise_for_status(self):
            return None

        def json(self):
            import json as _json
            return _json.loads(self._payload_text)

    def _fake_get(url, **kwargs):
        if "qt.gtimg.cn" in url:
            fields = ["0"] * 55
            fields[1] = "华策影视"
            fields[2] = "300133"
            fields[3] = "7.80"
            fields[4] = "8.28"
            fields[5] = "8.28"
            fields[30] = "20261204101500"
            fields[31] = "-0.48"
            fields[32] = "-5.80"
            fields[33] = "8.50"
            fields[34] = "7.79"
            fields[36] = "10000"
            fields[37] = "812.9"
            fields[51] = "8.129"
            return _FakeResp('v_sz300133="' + "~".join(fields) + '";')
        return _FakeResp(
            '{"data":{"diff":[{"f12":"159915","f14":"创业板ETF","f2":2.37,"f3":-4.40,"f18":2.479,"f17":2.495,"f15":2.519,"f16":2.368,"f5":1000,"f6":2436000}]}}'
        )

    monkeypatch.setattr(pqf, "_get", _fake_get)
    quotes = fast_mon.fetch_holding_fast_quotes(["300133", "159915"])
    assert quotes["300133"]["vwap"] == pytest.approx(8.129)
    assert quotes["300133"]["open"] == pytest.approx(8.28)
    assert quotes["300133"]["high"] == pytest.approx(8.50)
    assert quotes["300133"]["provider"] == "tencent_10s"
    assert quotes["159915"]["price"] == pytest.approx(2.37)
    assert quotes["159915"]["provider"] == "eastmoney_10s"

    fast_mon.reset_fast_monitor_memory()
    eng = _sqlite_engine()
    try:
        with eng.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE st_intraday_alert_state ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, trade_date TEXT, event_key TEXT, "
                "cycle INT, event_type TEXT, subject_code TEXT, subject_name TEXT, direction TEXT, "
                "state TEXT, severity INT, hit_count INT, miss_count INT, "
                "first_seen_at TEXT, last_seen_at TEXT, last_sent_state TEXT, last_sent_at TEXT, "
                "cooldown_until TEXT, evidence_hash TEXT, evidence_json TEXT, updated_at TEXT, "
                "UNIQUE(trade_date, event_key))"
            )
            conn.exec_driver_sql(
                "CREATE TABLE st_user_portfolio ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code TEXT, short_name TEXT, "
                "cost_price REAL, shares INT, position_date TEXT)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE st_portfolio_trans_log ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code TEXT, trans_type TEXT, "
                "price REAL, shares INT, source TEXT, trans_date TEXT)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE sm_stock_minute ("
                "stock_code TEXT, trade_time TEXT, price REAL, avg_price REAL, volume REAL, amount REAL)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE sm_stock_snapshot (stock_code TEXT, industry TEXT)"
            )
            conn.exec_driver_sql(
                "INSERT INTO st_user_portfolio (stock_code, short_name, cost_price, shares, position_date) "
                "VALUES ('300133', '华策影视', 9.935, 8300, '2026-12-01')"
            )
            conn.exec_driver_sql("INSERT INTO sm_stock_snapshot VALUES ('300133', '影视院线')")
            for hhmm, px in (("09:30", 8.28), ("09:31", 8.50), ("09:35", 8.30)):
                conn.exec_driver_sql(
                    "INSERT INTO sm_stock_minute VALUES ('300133', ?, ?, 8.32, 1000, 8300)",
                    (f"2026-12-04 {hhmm}:00", px),
                )

        monkeypatch.setattr(alert_core, "_upsert_state", _sqlite_upsert_state)
        sent_payloads: list[str] = []
        monkeypatch.setattr("biz.intraday_alert.core.get_wecom_webhook", lambda *_a, **_k: "https://qyapi.weixin.qq.com/mock")
        monkeypatch.setattr("biz.intraday_alert.core.deliver_markdown", lambda _wh, body, **_k: sent_payloads.append(body) or True)

        t0 = datetime(2026, 12, 4, 10, 15, 0)
        r1 = fast_mon.run_holding_fast_cycle(
            eng,
            eng,
            now=t0,
            mode="live",
            quote_fetcher=lambda _codes: {
                "300133": {
                    "price": 8.30, "pre_close": 8.28, "open": 8.28, "high": 8.50, "low": 8.28,
                    "vwap": 8.36, "change_pct": 0.24, "amount": 50_000_000, "volume": 6_000_000,
                    "source_time": t0, "provider": "tencent_10s",
                }
            },
        )
        assert r1["triggered"] == 1
        assert r1["delivered"] == 1
        assert len(sent_payloads) == 1
        assert "华策影视（300133）" in sent_payloads[0]

        # 10 seconds later at same severity (WATCH): cooldown prevents duplicate WeCom push.
        t1 = t0 + timedelta(seconds=10)
        r2 = fast_mon.run_holding_fast_cycle(
            eng,
            eng,
            now=t1,
            mode="live",
            quote_fetcher=lambda _codes: {
                "300133": {
                    "price": 8.29, "pre_close": 8.28, "open": 8.28, "high": 8.50, "low": 8.28,
                    "vwap": 8.35, "change_pct": 0.12, "amount": 52_000_000, "volume": 6_200_000,
                    "source_time": t1, "provider": "tencent_10s",
                }
            },
        )
        assert r2["delivered"] == 0
        assert len(sent_payloads) == 1

        # 1-minute scheduler path shares st_intraday_alert_state lock/cooldown (no duplicate).
        with eng.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE st_public_quote_current_v2 ("
                "stock_code TEXT, trade_date TEXT, quality_status TEXT, source_count INT, "
                "price REAL, pre_close REAL, volume REAL, amount REAL, quote_at TEXT)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE st_portfolio_public_quote_v1 ("
                "stock_code TEXT, trade_date TEXT, quality_status TEXT, source_count INT, "
                "price REAL, pre_close REAL, volume REAL, amount REAL, quote_at TEXT)"
            )
            conn.exec_driver_sql(
                "INSERT INTO st_public_quote_current_v2 VALUES "
                "('300133', '2026-12-04', 'PASS', 2, 8.29, 8.28, 6200000, 51770000, '2026-12-04 10:15:10')"
            )
        r_1m = scan_holding_t0_pullback_alerts(eng, eng, mode="live", now=t1 + timedelta(seconds=5))
        assert r_1m["delivered"] == 0
        assert len(sent_payloads) == 1

        # Strong severity escalation still dispatches WeCom immediately.
        t2 = t0 + timedelta(seconds=20)
        r3 = fast_mon.run_holding_fast_cycle(
            eng,
            eng,
            now=t2,
            mode="live",
            quote_fetcher=lambda _codes: {
                "300133": {
                    "price": 7.75, "pre_close": 8.28, "open": 8.28, "high": 8.50, "low": 7.75,
                    "vwap": 8.12, "change_pct": -6.40, "amount": 60_000_000, "volume": 7_300_000,
                    "source_time": t2, "provider": "tencent_10s",
                }
            },
        )
        assert r3["delivered"] == 1
        assert len(sent_payloads) == 2

        comp = fast_mon.get_fast_portfolio_component("2026-12-04", now=t2 + timedelta(seconds=5))
        assert comp is not None
        assert comp["portfolio"]["fast_cycle_seconds"] == 10
        assert comp["portfolio"]["risks"][0]["cur_price"] == pytest.approx(7.75)
        ov = fast_mon.get_fast_portfolio_overlay("2026-12-04", now=t2 + timedelta(seconds=5))
        assert ov is not None
        assert ov["quotes"]["300133"]["source"] == "tencent_10s"

        # Expires after >30 seconds.
        assert fast_mon.get_fast_portfolio_component("2026-12-04", now=t2 + timedelta(seconds=31)) is None
        assert fast_mon.get_fast_portfolio_overlay("2026-12-04", now=t2 + timedelta(seconds=31)) is None
    finally:
        fast_mon.reset_fast_monitor_memory()
        eng.dispose()


def test_monitor_loop_imports_engines_and_runs_bounded_cycle(monkeypatch, tmp_path):
    import sys
    import types
    from datetime import datetime
    from server.api.routers import _engine as api_engine
    from server.common import holding_fast_monitor as fast_mon
    from server.common import kline_data

    fake_fcntl = types.SimpleNamespace(LOCK_EX=2, LOCK_NB=4, flock=lambda _fd, _flags: None)
    monkeypatch.setitem(sys.modules, "fcntl", fake_fcntl)
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))

    sentinel_main = object()
    sentinel_kline = object()
    monkeypatch.setattr(api_engine, "get_engine", lambda: sentinel_main)
    monkeypatch.setattr(kline_data, "get_kline_engine", lambda: sentinel_kline)
    monkeypatch.setattr("biz.intraday_alert.core.china_now", lambda: datetime(2026, 12, 4, 10, 15, 0))
    monkeypatch.setattr(fast_mon, "_is_trade_day_cached", lambda _eng, _d: True)

    seen_calls: list[tuple[object, object, str]] = []

    def _fake_cycle(main_eng, kline_eng, *, now=None, mode="live", **_kw):
        seen_calls.append((main_eng, kline_eng, mode))
        fast_mon._STOP_EVENT.set()
        return {"status": "ok"}

    monkeypatch.setattr(fast_mon, "run_holding_fast_cycle", _fake_cycle)
    fast_mon._STOP_EVENT.clear()
    try:
        fast_mon._monitor_loop()
    finally:
        fast_mon._STOP_EVENT.clear()

    assert seen_calls == [(sentinel_main, sentinel_kline, "live")]
    assert (tmp_path / "holding-fast-monitor.lock").exists()


def test_20261207_false_early_buyback_prevented_and_low_open_breakdown_triggered():
    # Regression 1 (2026-12-07 300115 09:46): session-wide 09:30 low (25.19) before peak (26.45)
    # must NOT falsely trigger buyback at 09:46 (26.03) above the sell price (25.85).
    early_bars = [
        {"time": "09:30", "price": 25.19, "avg_price": 25.19},
        {"time": "09:35", "price": 25.80, "avg_price": 25.55},
        {"time": "09:41", "price": 26.45, "avg_price": 25.95},
        {"time": "09:44", "price": 26.00, "avg_price": 26.02},
        {"time": "09:45", "price": 25.85, "avg_price": 26.03},
        {"time": "09:46", "price": 26.03, "avg_price": 26.00},
    ]
    res_0946 = evaluate_intraday_t0_pullback(
        stock_code="300115",
        short_name="长盈精密",
        price=26.03,
        open_price=25.19,
        high_price=26.45,
        low_price=25.19,
        pre_close=25.63,
        vwap=26.00,
        shares=3500,
        trade_date="2026-12-07",
        as_of="2026-12-07 09:46",
        minute_bars=early_bars,
    )
    assert res_0946["buyback_triggered"] is False

    # Regression 2 (2026-12-07 300115 11:07): small bounce to 25.75 (-0.39% vs 25.85 / above 25.60)
    # lacks >= 2.0% spread below sell anchor and must NOT trigger buyback.
    mid_bars = early_bars + [
        {"time": "09:50", "price": 25.60, "avg_price": 25.82},
        {"time": "10:08", "price": 25.45, "avg_price": 25.75},
        {"time": "10:40", "price": 25.58, "avg_price": 25.73},
        {"time": "11:07", "price": 25.75, "avg_price": 25.72},
    ]
    res_1107 = evaluate_intraday_t0_pullback(
        stock_code="300115",
        short_name="长盈精密",
        price=25.75,
        open_price=25.19,
        high_price=26.45,
        low_price=25.19,
        pre_close=25.63,
        vwap=25.72,
        shares=3500,
        trade_date="2026-12-07",
        as_of="2026-12-07 11:07",
        minute_bars=mid_bars,
    )
    assert res_1107["buyback_triggered"] is False

    # Genuine deep post-dump stabilization (>=2% below 25.60 sell trigger, bouncing >=1% off 24.75 low
    # and reclaiming VWAP 25.04) DOES trigger buyback.
    deep_bars = mid_bars + [
        {"time": "13:30", "price": 24.75, "avg_price": 25.25},
        {"time": "13:55", "price": 24.92, "avg_price": 25.10},
        {"time": "14:05", "price": 25.05, "avg_price": 25.04},
    ]
    res_1405 = evaluate_intraday_t0_pullback(
        stock_code="300115",
        short_name="长盈精密",
        price=25.05,
        open_price=25.19,
        high_price=26.45,
        low_price=24.75,
        pre_close=25.63,
        vwap=25.04,
        shares=3500,
        trade_date="2026-12-07",
        as_of="2026-12-07 14:05",
        minute_bars=deep_bars,
    )
    assert res_1405["buyback_triggered"] is True
    assert res_1405["buyback_time"] == "14:05"

    # Regression 3 (2026-12-07 300133 华策影视): low-open breakdown below open & VWAP triggers HIGH 破位转弱.
    res_300133 = evaluate_intraday_t0_pullback(
        stock_code="300133",
        short_name="华策影视",
        price=7.63,
        open_price=7.70,
        high_price=7.82,
        low_price=7.62,
        pre_close=7.80,
        vwap=7.71,
        shares=8300,
        trade_date="2026-12-07",
        as_of="2026-12-07 09:50",
    )
    assert res_300133["triggered"] is True
    assert res_300133["severity"] == "HIGH"
    assert res_300133["pattern_label"] == "破位转弱"
    assert res_300133["suggested_shares"] == 4100


def test_holding_t0_dedicated_wecom_channel_amount_first_premarket_and_eod(monkeypatch):
    from biz.intraday_alert import core as alert_core

    main_eng = _sqlite_engine()
    kline_eng = _sqlite_engine()
    try:
        with main_eng.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE st_intraday_alert_state ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, trade_date TEXT, event_key TEXT, "
                "cycle INT, event_type TEXT, subject_code TEXT, subject_name TEXT, direction TEXT, "
                "state TEXT, severity INT, hit_count INT, miss_count INT, "
                "first_seen_at TEXT, last_seen_at TEXT, last_sent_state TEXT, last_sent_at TEXT, "
                "cooldown_until TEXT, evidence_hash TEXT, evidence_json TEXT, updated_at TEXT, "
                "UNIQUE(trade_date, event_key))"
            )
            conn.exec_driver_sql(
                "CREATE TABLE st_user_portfolio ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code TEXT, short_name TEXT, "
                "cost_price REAL, shares INT, position_date TEXT)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE st_portfolio_trans_log ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code TEXT, trans_type TEXT, "
                "price REAL, shares INT, source TEXT, trans_date TEXT)"
            )
            conn.exec_driver_sql(
                "CREATE TABLE sm_etf_kline ("
                "etf_code TEXT, trade_date TEXT, k_type INT, adjust_type INT, "
                "open REAL, high REAL, low REAL, close REAL, volume REAL, amount REAL)"
            )
            conn.exec_driver_sql(
                "INSERT INTO st_user_portfolio (stock_code, short_name, cost_price, shares, position_date) "
                "VALUES ('300115', '长盈精密', 27.90, 3500, '2026-12-01'), "
                "('159915', '创业板ETF', 2.50, 10000, '2026-12-01')"
            )
            conn.exec_driver_sql(
                "INSERT INTO sm_etf_kline VALUES "
                "('159915', '2026-12-07', 1, 0, 2.40, 2.45, 2.38, 2.41, 100000, 241000)"
            )
        with kline_eng.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE sm_stock_kline ("
                "stock_code TEXT, trade_date TEXT, k_type INT, adjust_type INT, "
                "open REAL, high REAL, low REAL, close REAL, volume REAL, amount REAL)"
            )
            conn.exec_driver_sql(
                "INSERT INTO sm_stock_kline VALUES "
                "('300115', '2026-12-07', 1, 0, 25.19, 26.45, 24.66, 24.78, 100000, 2500000)"
            )

        monkeypatch.setattr(alert_core, "_upsert_state", _sqlite_upsert_state)
        requested_kinds: list[str] = []
        deliveries: list[tuple[str, str, dict]] = []

        def _fake_wh(kind="default", **_k):
            requested_kinds.append(kind)
            return "https://qyapi.weixin.qq.com/mock-holding-t0"

        def _fake_deliver(wh, body, **kw):
            deliveries.append((wh, body, kw))
            return True

        # 1) Pre-market 09:05 card: dual-engine lookup (stock in kline_eng, ETF in main_eng),
        #    price & amount strictly before shares, routed to holding_t0, idempotent.
        pm1 = alert_core.scan_holding_t0_premarket_plan(
            main_eng,
            kline_eng,
            mode="live",
            now=datetime(2026, 12, 8, 9, 5, 0),
            delivery_fn=_fake_deliver,
            webhook_getter=_fake_wh,
        )
        assert pm1["status"] == "ok"
        assert pm1["delivered"] == 1
        assert pm1["count"] == 2
        assert requested_kinds[-1] == "holding_t0"
        assert deliveries[-1][2]["webhook_kind"] == "holding_t0"
        pm_body = deliveries[-1][1]
        assert "长盈精密（300115）" in pm_body
        assert "昨收 24.78" in pm_body
        assert "创业板ETF（159915）" in pm_body
        assert "昨收 2.410" in pm_body
        assert pm_body.index("预计卖出") < pm_body.index("1700 股")

        pm2 = alert_core.scan_holding_t0_premarket_plan(
            main_eng,
            kline_eng,
            mode="live",
            now=datetime(2026, 12, 8, 9, 6, 0),
            delivery_fn=_fake_deliver,
            webhook_getter=_fake_wh,
        )
        assert pm2["status"] == "already_sent"
        assert pm2["delivered"] == 0
        assert len(deliveries) == 1

        # 2) Intraday sell trigger at 09:46 (25.85) + later cooldown refresh at 14:40 (24.90):
        #    routed to holding_t0, amount before shares, and preserves initial_sell_price=25.85.
        sell_0946 = evaluate_intraday_t0_pullback(
            stock_code="300115",
            short_name="长盈精密",
            price=25.85,
            open_price=26.05,
            high_price=26.60,
            low_price=25.80,
            pre_close=24.78,
            vwap=26.10,
            shares=3500,
            trade_date="2026-12-08",
            as_of="2026-12-08 09:46",
        )
        assert sell_0946["triggered"] is True
        assert sell_0946["severity"] == "HIGH"
        assert sell_0946["suggested_shares"] == 1700
        d1 = alert_core.dispatch_holding_alert_notifications(
            main_eng,
            [sell_0946],
            mode="live",
            now=datetime(2026, 12, 8, 9, 46, 0),
            delivery_fn=_fake_deliver,
            webhook_getter=_fake_wh,
        )
        assert d1 == 1
        assert requested_kinds[-1] == "holding_t0"
        assert deliveries[-1][2]["webhook_kind"] == "holding_t0"
        sell_body = deliveries[-1][1]
        assert sell_body.index("挂单价区") < sell_body.index("预计卖出") < sell_body.index("先卖 1700 股")

        # Later update at 14:40 at lower price 24.90 must NOT overwrite initial_sell_price (25.85).
        sell_1440 = evaluate_intraday_t0_pullback(
            stock_code="300115",
            short_name="长盈精密",
            price=24.90,
            open_price=25.95,
            high_price=26.60,
            low_price=24.85,
            pre_close=24.78,
            vwap=25.40,
            shares=3500,
            trade_date="2026-12-08",
            as_of="2026-12-08 14:40",
        )
        alert_core.dispatch_holding_alert_notifications(
            main_eng,
            [sell_1440],
            mode="live",
            now=datetime(2026, 12, 8, 14, 40, 0),
            delivery_fn=_fake_deliver,
            webhook_getter=_fake_wh,
        )

        # 3) 14:45 EOD buyback decision skips outside window, then fires once inside 14:45-14:55
        #    using preserved initial_sell_price=25.85 (profit +1,615 vs 24.90) with amount before shares.
        eod_early = alert_core.scan_holding_t0_eod_buyback_decision(
            main_eng,
            kline_eng,
            mode="live",
            now=datetime(2026, 12, 8, 14, 30, 0),
            live_quotes={"300115": {"price": 24.90}},
            delivery_fn=_fake_deliver,
            webhook_getter=_fake_wh,
        )
        assert eod_early["status"] == "skipped"

        eod1 = alert_core.scan_holding_t0_eod_buyback_decision(
            main_eng,
            kline_eng,
            mode="live",
            now=datetime(2026, 12, 8, 14, 46, 0),
            live_quotes={"300115": {"price": 24.90}},
            delivery_fn=_fake_deliver,
            webhook_getter=_fake_wh,
        )
        assert eod1["status"] == "ok"
        assert eod1["delivered"] == 1
        assert requested_kinds[-1] == "holding_t0"
        assert deliveries[-1][2]["webhook_kind"] == "holding_t0"
        eod_body = deliveries[-1][1]
        assert "卖参考 25.85 → 现价 **24.90 元**" in eod_body
        assert "+1,615 元" in eod_body
        assert eod_body.index("预计买入") < eod_body.index("买入 1700 股")

        # Strict idempotency: second call in 14:47 sends nothing.
        eod2 = alert_core.scan_holding_t0_eod_buyback_decision(
            main_eng,
            kline_eng,
            mode="live",
            now=datetime(2026, 12, 8, 14, 47, 0),
            live_quotes={"300115": {"price": 24.88}},
            delivery_fn=_fake_deliver,
            webhook_getter=_fake_wh,
        )
        assert eod2["status"] == "empty"
        assert eod2["delivered"] == 0
    finally:
        main_eng.dispose()
        kline_eng.dispose()


def test_dispatch_holding_news_long_title_varchar24_and_db_failure_fallback(monkeypatch):
    """Regression: long Chinese HOLDING_NEWS title must fit varchar(24) and never spam every 10s."""
    from biz.intraday_alert import core as alert_core

    eng = _sqlite_engine()
    try:
        with eng.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE st_intraday_alert_state ("
                "trade_date TEXT, event_key TEXT, cycle INT, event_type TEXT, "
                "subject_code TEXT, subject_name TEXT, direction TEXT, state TEXT, "
                "severity INT, hit_count INT, miss_count INT, first_seen_at TEXT, "
                "last_seen_at TEXT, last_sent_state TEXT, last_sent_at TEXT, "
                "cooldown_until TEXT, evidence_hash TEXT, evidence_json TEXT, updated_at TEXT, "
                "PRIMARY KEY (trade_date, event_key))"
            )

        written_states: list[tuple[str, str | None]] = []

        def _strict_varchar24_upsert(conn, td, st):
            st_val = str(st.get("state") or "")
            sent_val = st.get("last_sent_state")
            assert len(st_val) <= 24, f"state exceeds varchar(24): {st_val!r} ({len(st_val)})"
            assert sent_val is None or len(str(sent_val)) <= 24, (
                f"last_sent_state exceeds varchar(24): {sent_val!r} ({len(str(sent_val))})"
            )
            written_states.append((st_val, sent_val))
            _sqlite_upsert_state(conn, td, st)

        monkeypatch.setattr(alert_core, "_upsert_state", _strict_varchar24_upsert)

        sent: list[str] = []
        long_title = "中际旭创公告：关于公司股东减持计划暨重要业务合作进展的特别风险提示公告"
        assert len(f"RISK:{long_title[:32]}") > 24  # Reproduces the exact pre-fix overflow!

        alert_item = {
            "stock_code": "300308",
            "short_name": "中际旭创",
            "triggered": False,
            "buyback_triggered": False,
            "severity": "NONE",
            "news_hits": [{"direction": "RISK", "title": long_title, "published_at": "2026-12-22 09:37:00"}],
            "metrics": {"price": 150.0},
        }
        t0 = datetime(2026, 12, 22, 9, 37, 18)
        d1 = alert_core.dispatch_holding_alert_notifications(
            eng,
            [alert_item],
            mode="live",
            now=t0,
            delivery_fn=lambda wh, body, **kw: sent.append(body),
            webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
        )
        d2 = alert_core.dispatch_holding_alert_notifications(
            eng,
            [alert_item],
            mode="live",
            now=t0 + timedelta(seconds=10),
            delivery_fn=lambda wh, body, **kw: sent.append(body),
            webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
        )
        assert d1 == 1
        assert d2 == 0
        assert len(sent) == 1
        assert len(written_states) >= 1 and all(len(s) <= 17 for s, _ in written_states)

        # Even if DB upsert fails completely, in-process cooldown fallback MUST block 10s spam loop!
        eng2 = _sqlite_engine()
        try:
            with eng2.begin() as conn:
                conn.exec_driver_sql(
                    "CREATE TABLE st_intraday_alert_state ("
                    "trade_date TEXT, event_key TEXT, cycle INT, event_type TEXT, "
                    "subject_code TEXT, subject_name TEXT, direction TEXT, state TEXT, "
                    "severity INT, hit_count INT, miss_count INT, first_seen_at TEXT, "
                    "last_seen_at TEXT, last_sent_state TEXT, last_sent_at TEXT, "
                    "cooldown_until TEXT, evidence_hash TEXT, evidence_json TEXT, updated_at TEXT, "
                    "PRIMARY KEY (trade_date, event_key))"
                )

            def _failing_upsert(conn, td, st):
                raise RuntimeError("simulated MySQL write error")

            monkeypatch.setattr(alert_core, "_upsert_state", _failing_upsert)
            sent2: list[str] = []
            f1 = alert_core.dispatch_holding_alert_notifications(
                eng2,
                [alert_item],
                mode="live",
                now=t0,
                delivery_fn=lambda wh, body, **kw: sent2.append(body),
                webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
            )
            f2 = alert_core.dispatch_holding_alert_notifications(
                eng2,
                [alert_item],
                mode="live",
                now=t0 + timedelta(seconds=10),
                delivery_fn=lambda wh, body, **kw: sent2.append(body),
                webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
            )
            assert f1 == 1
            assert f2 == 0
            assert len(sent2) == 1
        finally:
            eng2.dispose()
    finally:
        eng.dispose()
