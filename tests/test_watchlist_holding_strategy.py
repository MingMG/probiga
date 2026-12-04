from datetime import datetime
from unittest.mock import patch

from sqlalchemy import create_engine, text

from server.api.routers import holding_strategy


def _daily_run(
    *,
    dominant_state="TREND_UP",
    risk_asset_cap=0.8,
    quality_status="PASS",
    status="COMPLETED",
):
    return {
        "run_uid": "daily-run-20260821",
        "status": status,
        "decision_integrity_verified": True,
        "requested_as_of": "2026-08-21",
        "trade_date": "2026-08-20",
        "decision_at": "2026-08-21 09:15:00",
        "dominant_regime": dominant_state,
        "regime": {
            "dominant_state": dominant_state,
            "risk_asset_cap": risk_asset_cap,
            "quality_status": quality_status,
        },
    }


def test_daily_market_context_reduces_risk_off_holdings():
    context = holding_strategy.build_daily_market_holding_context(
        _daily_run(dominant_state="RISK_OFF", risk_asset_cap=0.10),
        "2026-08-21",
    )

    assert context["status"] == "READY"
    assert context["market_action"] == "REDUCE"
    assert context["dominant_state"] == "RISK_OFF"
    assert context["risk_asset_cap"] == 0.10
    assert "不再死拿" in context["reason"]


def test_missing_daily_market_context_fails_closed():
    context = holding_strategy.build_daily_market_holding_context(
        None,
        "2026-08-21",
    )

    assert context["status"] == "BLOCKED"
    assert context["market_action"] == "WAIT_DATA"
    assert "DAILY_DECISION_RUN_MISSING" in context["blockers"]


def test_daily_market_risk_overrides_an_individual_hold(monkeypatch):
    def latest_row(_engine, **kwargs):
        if kwargs["table_name"] == "st_recommended_stocks":
            return {
                "pick_date": "2026-08-20",
                "signal_status": "WATCH",
                "main_wave_signal": "WATCH",
            }, ""
        return {
            "analysis_date": "2026-08-20",
            "event_risk_level": "LOW",
            "recommend_status": "HOLD",
        }, ""

    monkeypatch.setattr(holding_strategy, "_latest_pit_row", latest_row)
    monkeypatch.setattr(
        holding_strategy,
        "_daily_price_context",
        lambda *_args, **_kwargs: ({
            "latest_price": 10.5,
            "price_trade_date": "2026-08-21",
            "same_session": True,
            "ma20": 10.0,
        }, ""),
    )
    monkeypatch.setattr(
        holding_strategy,
        "_current_event_risk_overlay",
        lambda *_args, **_kwargs: {
            "status": "AVAILABLE",
            "event_risk_level": "LOW",
            "triggered_events": [],
        },
    )
    market_context = holding_strategy.build_daily_market_holding_context(
        _daily_run(dominant_state="RISK_OFF", risk_asset_cap=0.10),
        "2026-08-21",
    )

    decision = holding_strategy.evaluate_watchlist_holding_exit_at_cutoff(
        object(),
        "000001",
        "2026-08-21",
        "2026-08-21T10:00:00+08:00",
        cost_price=10.0,
        market_context=market_context,
    )

    assert decision["exit_intent"] == "REDUCE"
    assert decision["evidence"]["market_context"]["dominant_state"] == "RISK_OFF"
    assert "不再死拿" in decision["reason"]


def test_hard_stop_remains_authoritative_when_daily_context_is_blocked(monkeypatch):
    monkeypatch.setattr(
        holding_strategy,
        "_latest_pit_row",
        lambda *_args, **_kwargs: ({}, "missing"),
    )
    monkeypatch.setattr(
        holding_strategy,
        "_daily_price_context",
        lambda *_args, **_kwargs: ({
            "latest_price": 9.4,
            "price_trade_date": "2026-08-21",
            "same_session": True,
            "ma20": 10.0,
        }, ""),
    )
    market_context = holding_strategy.build_daily_market_holding_context(
        None,
        "2026-08-21",
    )

    decision = holding_strategy.evaluate_watchlist_holding_exit_at_cutoff(
        object(),
        "000001",
        "2026-08-21",
        "2026-08-21T10:00:00+08:00",
        cost_price=10.0,
        market_context=market_context,
    )

    assert decision["exit_intent"] == "SELL"
    assert "成本保护位" in decision["reason"]


def test_yak_technology_august_17_sell_alert_is_an_immediate_exit():
    recommendation = {
        "signal_status": "SELL_ALERT",
        "signal_reason": "主升结构转弱，退出持仓",
        "main_wave_signal": "REDUCE",
        "entry_price_low": 145.0,
        "entry_price_high": 148.0,
        "stop_loss_price": 149.0,
        "trend_stop_price": 151.0,
        "take_profit_1": 158.0,
        "take_profit_2": 162.0,
    }

    def latest_row(_engine, **kwargs):
        if kwargs["table_name"] == "st_recommended_stocks":
            return recommendation, ""
        return {"event_risk_level": "LOW", "recommend_status": "HOLD"}, ""

    with patch.object(holding_strategy, "_latest_pit_row", side_effect=latest_row), patch.object(
        holding_strategy,
        "_daily_price_context",
        return_value=({"latest_price": 153.69, "price_source": "cutoff_quote", "ma20": 154.0}, ""),
    ):
        decision = holding_strategy.evaluate_watchlist_holding_exit_at_cutoff(
            object(),
            "002409",
            "2026-08-17",
            "2026-08-17T10:00:00+08:00",
        )

    assert decision["exit_intent"] == "SELL"
    assert decision["knowledge_cutoff"] == "2026-08-17T10:00:00"
    assert decision["evidence"]["recommendation"]["signal_status"] == "SELL_ALERT"

    row = holding_strategy.build_watchlist_holding_strategy(
        {
            "stock_code": "002409",
            "display_name": "雅克科技",
            "cost_price": 147,
            "shares": 100,
            "sellable_shares": 100,
            "position_date": "2026-08-07",
        },
        decision,
    )

    assert row["action"] == "立即卖出"
    assert row["direct_exit"] is True
    assert row["position_date"] == "2026-08-07"
    assert row["pnl"] == 669.0
    assert row["pnl_pct"] == 4.55
    assert "下一交易日优先退出" in row["next_session_plan"]


def test_timezone_cutoff_is_always_interpreted_as_shanghai_time():
    parsed = holding_strategy._cutoff_datetime("2026-08-17T02:00:00+00:00")
    assert parsed == datetime(2026, 8, 17, 10, 0, 0)


def test_historical_holding_uses_validated_same_session_quote(monkeypatch):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE sm_stock_kline (stock_code TEXT, trade_date TEXT, "
            "close REAL, k_type INTEGER, adjust_type INTEGER, etl_sync_at TEXT)"
        ))
        connection.execute(
            text("INSERT INTO sm_stock_kline VALUES "
                 "('002165','2026-08-19',7.41,1,0,'2026-08-20 09:00:00')")
        )

    monkeypatch.setattr(
        holding_strategy,
        "_table_columns",
        lambda _engine, table: {
            "stock_code", "trade_date", "close", "k_type",
            "adjust_type", "etl_sync_at",
        } if table == "sm_stock_kline" else set(),
    )
    monkeypatch.setattr(
        holding_strategy,
        "_same_session_quote",
        lambda *_args, **_kwargs: ({
            "price": 7.79,
            "observed_at": "2026-08-20 15:00:00",
            "data_source": "gj_big_qmt_inner",
            "quality_status": "VALIDATED",
        }, ""),
    )

    price, error = holding_strategy._daily_price_context(
        engine,
        stock_code="002165",
        trade_date="2026-08-20",
        cutoff=datetime(2026, 8, 20, 15, 10),
        current_price=None,
    )

    assert error == ""
    assert price["latest_price"] == 7.79
    assert price["price_trade_date"] == "2026-08-20"
    assert price["latest_daily_trade_date"] == "2026-08-19"
    assert price["same_session"] is True
    assert price["price_source"] == "validated_same_session_quote"


def test_canonical_qmt_daily_precedes_stale_legacy_daily(monkeypatch):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE qmt_local_stock_kline (stock_code TEXT, trade_date TEXT, "
            "close REAL, period TEXT, k_type INTEGER, adjust_type INTEGER, "
            "quality_status TEXT, permission_status TEXT, received_at TEXT)"
        ))
        connection.execute(text(
            "CREATE TABLE sm_stock_kline (stock_code TEXT, trade_date TEXT, "
            "close REAL, k_type INTEGER, adjust_type INTEGER, etl_sync_at TEXT)"
        ))
        connection.execute(text(
            "INSERT INTO qmt_local_stock_kline VALUES "
            "('002165','2026-08-28',8.37,'1d',1,0,'VALIDATED','SUPPORTED',"
            "'2026-08-31 11:00:00')"
        ))
        connection.execute(text(
            "INSERT INTO sm_stock_kline VALUES "
            "('002165','2026-08-21',7.72,1,0,'2026-08-21 16:00:00')"
        ))

    table_columns = {
        "qmt_local_stock_kline": {
            "stock_code", "trade_date", "close", "period", "k_type",
            "adjust_type", "quality_status", "permission_status", "received_at",
        },
        "sm_stock_kline": {
            "stock_code", "trade_date", "close", "k_type", "adjust_type",
            "etl_sync_at",
        },
    }
    monkeypatch.setattr(
        holding_strategy,
        "_table_columns",
        lambda _engine, table: table_columns.get(table, set()),
    )
    monkeypatch.setattr(
        holding_strategy,
        "_same_session_quote",
        lambda *_args, **_kwargs: ({}, "no same-session quote"),
    )

    price, error = holding_strategy._daily_price_context(
        engine,
        stock_code="002165",
        trade_date="2026-08-28",
        cutoff=datetime(2026, 8, 31, 12, 0),
        current_price=None,
    )

    assert error == ""
    assert price["latest_price"] == 8.37
    assert price["price_trade_date"] == "2026-08-28"
    assert price["same_session"] is True
    assert price["price_source"] == "qmt_canonical_daily"
    assert price["daily_table"] == "qmt_local_stock_kline"


def test_stale_watch_signal_cannot_authorize_continued_holding(monkeypatch):
    def latest_row(_engine, **kwargs):
        if kwargs["table_name"] == "st_recommended_stocks":
            return {
                "pick_date": "2026-07-30",
                "signal_status": "WATCH",
                "main_wave_signal": "BUY_READY",
            }, ""
        return {
            "analysis_date": "2026-08-20",
            "event_risk_level": "LOW",
            "recommend_status": "HOLD",
        }, ""

    monkeypatch.setattr(holding_strategy, "_latest_pit_row", latest_row)
    monkeypatch.setattr(
        holding_strategy,
        "_daily_price_context",
        lambda *_args, **_kwargs: ({
            "latest_price": 6.05,
            "price_trade_date": "2026-08-20",
            "same_session": True,
            "ma20": 5.94,
        }, ""),
    )
    monkeypatch.setattr(
        holding_strategy,
        "_current_event_risk_overlay",
        lambda *_args, **_kwargs: {
            "status": "AVAILABLE",
            "event_risk_level": "LOW",
            "triggered_events": [],
        },
    )

    decision = holding_strategy.evaluate_watchlist_holding_exit_at_cutoff(
        object(),
        "601988",
        "2026-08-20",
        "2026-08-20T15:10:00+08:00",
    )

    assert decision["exit_intent"] == "WAIT_DATA"
    assert decision["evidence"]["freshness"]["recommendation_stale"] is True
    assert "已经过期" in decision["reason"]


def test_current_price_and_market_batch_can_hold_without_reusing_stale_analysis(monkeypatch):
    def latest_row(_engine, **kwargs):
        if kwargs["table_name"] == "st_recommended_stocks":
            return {
                "pick_date": "2026-08-28",
                "signal_status": "WATCH",
                "main_wave_signal": "WATCH",
            }, ""
        return {
            "analysis_date": "2026-08-21",
            "event_risk_level": "LOW",
            "recommend_status": "HOLD",
        }, ""

    price_engine = object()
    quote_engine = object()
    seen = {}

    def price_context(engine, **kwargs):
        seen["price_engine"] = engine
        seen["quote_engine"] = kwargs.get("quote_engine")
        return {
            "latest_price": 8.37,
            "price_trade_date": "2026-08-28",
            "same_session": True,
            "ma20": 7.42,
        }, ""

    monkeypatch.setattr(holding_strategy, "_latest_pit_row", latest_row)
    monkeypatch.setattr(holding_strategy, "_daily_price_context", price_context)
    monkeypatch.setattr(
        holding_strategy,
        "_current_event_risk_overlay",
        lambda *_args, **_kwargs: {
            "status": "AVAILABLE",
            "event_risk_level": "LOW",
            "triggered_events": [],
        },
    )

    decision = holding_strategy.evaluate_watchlist_holding_exit_at_cutoff(
        object(),
        "002165",
        "2026-08-28",
        "2026-08-28T23:59:59+08:00",
        cost_price=7.60,
        market_context={
            "status": "READY",
            "market_action": "HOLD",
            "data_date": "2026-08-28",
            "dominant_state": "HIGH_RANGE",
            "risk_asset_cap": 0.5,
        },
        price_engine=price_engine,
        quote_engine=quote_engine,
    )

    assert decision["exit_intent"] == "HOLD"
    assert decision["evidence"]["freshness"]["analysis_stale"] is True
    assert "当前价格和市场批次已核验" in decision["reason"]
    assert seen == {
        "price_engine": price_engine,
        "quote_engine": quote_engine,
    }


def test_same_day_sell_signal_becomes_next_session_t1_exit():
    decision = {
        "trade_date": "2026-08-17",
        "exit_intent": "SELL",
        "reason": "persisted strategy signal is SELL_ALERT",
        "evidence": {
            "recommendation": {"signal_status": "SELL_ALERT"},
            "price": {"latest_price": 153.69},
            "thresholds": {"trend_stop_price": 151.0},
        },
    }
    row = holding_strategy.build_watchlist_holding_strategy(
        {
            "stock_code": "002409",
            "display_name": "雅克科技",
            "cost_price": 153,
            "shares": 100,
            "position_date": "2026-08-17",
        },
        decision,
    )

    assert row["action"] == "明日优先卖出（T+1）"
    assert row["t1_blocked"] is True
    assert row["direct_exit"] is False
    assert row["sellable_shares"] == 0
    assert "下一交易日" in row["next_session_plan"]


def test_watchlist_holding_summary_separates_exit_actions():
    result = holding_strategy.summarize_watchlist_holding_strategies(
        [
            {"exit_intent": "SELL"},
            {"exit_intent": "REDUCE"},
            {"exit_intent": "HOLD"},
            {"exit_intent": "WAIT_DATA"},
        ]
    )

    assert result == {
        "holding_count": 4,
        "sell_count": 1,
        "reduce_count": 1,
        "hold_count": 1,
        "wait_data_count": 1,
        "urgent_count": 2,
    }


def test_table_columns_cache_avoids_repeated_information_schema_queries():
    holding_strategy._clear_table_columns_cache()
    queries = []

    class FakeResult:
        @staticmethod
        def fetchall():
            return [("stock_code",), ("close",)]

    class FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, statement, params):
            queries.append((str(statement), dict(params)))
            return FakeResult()

    class FakeEngine:
        def connect(self):
            return FakeConn()

    engine = FakeEngine()
    first = holding_strategy._table_columns(engine, "sm_stock_kline")
    first.add("mutated_locally")
    second = holding_strategy._table_columns(engine, "sm_stock_kline")

    assert second == {"stock_code", "close"}
    assert len(queries) == 1
    holding_strategy._clear_table_columns_cache()


def test_prefetch_same_session_quotes_returns_eligible_and_late_quotes_in_one_query(monkeypatch):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE sm_stock_current ("
            "stock_code TEXT, price REAL, snapshot_at TEXT, source_time TEXT, "
            "data_source TEXT, quality_status TEXT, permission_status TEXT, "
            "updated_at TEXT)"
        ))
        connection.execute(text(
            "INSERT INTO sm_stock_current VALUES "
            "('300115', 25.71, '2026-12-04 15:00:00', '2026-12-04 15:00:00', "
            "'gj_big_qmt_inner', 'VALIDATED', 'SUPPORTED', '2026-12-04 15:00:02'),"
            "('300133', 7.80, '2026-12-04 15:00:00', '2026-12-04 15:00:00', "
            "'gj_big_qmt_inner', 'VALIDATED', 'SUPPORTED', '2026-12-04 15:05:00'),"
            "('000001', 10.20, '2026-12-04 15:00:00', '2026-12-04 15:00:00', "
            "'gj_big_qmt_inner', 'REJECTED', 'SUPPORTED', '2026-12-04 15:00:01')"
        ))

    monkeypatch.setattr(
        holding_strategy,
        "_table_columns",
        lambda _engine, table: {
            "stock_code", "price", "snapshot_at", "source_time",
            "data_source", "quality_status", "permission_status", "updated_at",
        } if table == "sm_stock_current" else set(),
    )

    prefetched = holding_strategy.prefetch_same_session_quotes(
        engine,
        stock_codes=["300115", "300133", "000001", "159915"],
        trade_date="2026-12-04",
        knowledge_cutoff="2026-12-04T15:01:00+08:00",
    )

    q_ok, late_ok, err_ok = prefetched["300115"]
    assert err_ok == ""
    assert q_ok["price"] == 25.71
    assert late_ok == {}

    q_late, late_row, err_late = prefetched["300133"]
    assert q_late == {}
    assert late_row["price"] == 7.80
    assert "no cutoff-eligible" in err_late

    assert prefetched["000001"][0] == {}
    assert prefetched["000001"][1] == {}
    assert prefetched["159915"][0] == {}
    assert prefetched["159915"][1] == {}
    engine.dispose()


def test_daily_price_context_uses_bounded_recent_window_and_falls_back_on_long_suspension(monkeypatch):
    from datetime import date as _date, timedelta as _timedelta

    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE qmt_local_stock_kline ("
            "stock_code TEXT, trade_date TEXT, trade_time TEXT, close REAL, "
            "period TEXT, k_type INTEGER, adjust_type INTEGER, "
            "quality_status TEXT, permission_status TEXT, received_at TEXT)"
        ))
        start_day = _date(2026, 11, 1)
        for offset in range(25):
            day = (start_day + _timedelta(days=offset)).isoformat()
            connection.execute(
                text(
                    "INSERT INTO qmt_local_stock_kline VALUES "
                    "('300115', :d, :t, :c, '1d', 1, 0, 'VALIDATED', 'SUPPORTED', :r)"
                ),
                {"d": day, "t": f"{day} 15:00:00", "c": 20.0 + offset, "r": f"{day} 16:00:00"},
            )
        # Suspended stock whose last valid bar is > 150 days before target date.
        connection.execute(text(
            "INSERT INTO qmt_local_stock_kline VALUES "
            "('600000', '2026-04-01', '2026-04-01 15:00:00', 11.25, "
            "'1d', 1, 0, 'VALIDATED', 'SUPPORTED', '2026-04-01 16:00:00')"
        ))

    monkeypatch.setattr(
        holding_strategy,
        "_table_columns",
        lambda _engine, table: {
            "stock_code", "trade_date", "trade_time", "close",
            "period", "k_type", "adjust_type",
            "quality_status", "permission_status", "received_at",
        } if table == "qmt_local_stock_kline" else set(),
    )

    active, active_err = holding_strategy._daily_price_context(
        engine,
        stock_code="300115",
        trade_date="2026-11-25",
        cutoff=datetime(2026, 11, 25, 16, 30),
        current_price=None,
        prefetched_quote_pair=({}, {}, "no quote"),
    )
    assert active_err == ""
    assert active["latest_price"] == 44.0
    assert active["daily_session_count"] == 25
    assert active["ma20"] == round(sum(20.0 + i for i in range(5, 25)) / 20.0, 6)

    suspended, _ = holding_strategy._daily_price_context(
        engine,
        stock_code="600000",
        trade_date="2026-11-25",
        cutoff=datetime(2026, 11, 25, 16, 30),
        current_price=None,
        prefetched_quote_pair=({}, {}, "no quote"),
    )
    assert suspended["latest_price"] == 11.25
    assert suspended["latest_daily_trade_date"] == "2026-04-01"
    engine.dispose()


def test_latest_pit_row_breaks_same_date_ties_without_filesort(monkeypatch):
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE st_recommended_stocks ("
            "stock_code TEXT, pick_date TEXT, signal_status TEXT, updated_at TEXT)"
        ))
        connection.execute(text(
            "INSERT INTO st_recommended_stocks VALUES "
            "('300115', '2026-12-03', 'WATCH', '2026-12-03 18:00:00'),"
            "('300115', '2026-12-04', 'WATCH', '2026-12-04 09:00:00'),"
            "('300115', '2026-12-04', 'SELL_ALERT', '2026-12-04 14:30:00'),"
            "('300115', '2026-12-04', 'HOLD', '2026-12-04 18:00:00')"
        ))

    monkeypatch.setattr(
        holding_strategy,
        "_table_columns",
        lambda _engine, table: {
            "stock_code", "pick_date", "signal_status", "updated_at",
        } if table == "st_recommended_stocks" else set(),
    )

    row, err = holding_strategy._latest_pit_row(
        engine,
        table_name="st_recommended_stocks",
        date_column="pick_date",
        stock_code="300115",
        trade_date="2026-12-04",
        cutoff=datetime(2026, 12, 4, 15, 0),
        fields=("signal_status",),
    )

    assert err == ""
    assert row == {
        "stock_code": "300115",
        "pick_date": "2026-12-04",
        "signal_status": "SELL_ALERT",
    }
    engine.dispose()


def test_batched_event_overlay_calls_load_event_facts_once_for_all_holdings(monkeypatch):
    calls = []

    class FakeBatch:
        manifest_hash = "m" * 64
        facts = {"300115": [], "300133": []}

        @staticmethod
        def status_for(code):
            return "AVAILABLE" if code in {"300115", "300133"} else "NO_ROWS"

        @staticmethod
        def reason_for(code):
            return "" if code in {"300115", "300133"} else "PIT_EVENT_NO_ROWS"

    def fake_load_event_facts(_engine, *, codes, **_kwargs):
        calls.append(list(codes))
        return FakeBatch()

    monkeypatch.setattr(holding_strategy, "load_event_facts", fake_load_event_facts)
    monkeypatch.setattr(
        holding_strategy,
        "_latest_pit_row",
        lambda *_args, **_kwargs: ({"pick_date": "2026-12-04", "analysis_date": "2026-12-04", "signal_status": "WATCH"}, ""),
    )
    monkeypatch.setattr(
        holding_strategy,
        "_daily_price_context",
        lambda *_args, **_kwargs: ({"latest_price": 10.5, "price_trade_date": "2026-12-04", "same_session": True, "ma20": 10.0}, ""),
    )

    batch, batch_error = holding_strategy.load_watchlist_holding_event_batch(
        object(),
        stock_codes=["300115", "300133", "159915"],
        trade_date="2026-12-04",
        knowledge_cutoff="2026-12-04T15:10:00+08:00",
    )
    assert batch_error is None
    assert calls == [["159915", "300115", "300133"]]

    results = {
        code: holding_strategy.evaluate_watchlist_holding_exit_at_cutoff(
            object(),
            code,
            "2026-12-04",
            "2026-12-04T15:10:00+08:00",
            cost_price=10.0,
            event_batch=batch,
        )
        for code in ("300115", "300133", "159915")
    }
    assert len(calls) == 1
    assert results["300115"]["evidence"]["current_event_risk"]["status"] == "AVAILABLE"
    assert results["300133"]["evidence"]["current_event_risk"]["status"] == "AVAILABLE"
    assert results["159915"]["evidence"]["current_event_risk"]["status"] == "DATA_BLOCKED"
    assert results["159915"]["exit_intent"] == "WAIT_DATA"
