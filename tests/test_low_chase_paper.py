from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import json

import pytest
from sqlalchemy import create_engine, text

from server.trading_v2.domain import OrderSide
from server.trading_v2.execution import (
    _entry_min_price_wait_reason,
    _execution_buy_gate_decision,
    _paper_snapshot_quote,
)
from server.trading_v2.matcher import PaperSnapshotMatcher
from server.trading_v2.low_chase_paper import (
    LOW_CHASE_BUY_REASON_CODE,
    LOW_CHASE_STRATEGY_VERSION,
    MIDCAP_RELAY_BUY_REASON_CODE,
    MIDCAP_RELAY_STRATEGY_VERSION,
    stage_low_chase_paper_buy_orders,
    stage_low_chase_paper_exit_orders,
    stage_midcap_relay_paper_buy_orders,
)


def _setup_paper_db():
    engine = create_engine("sqlite:///:memory:", future=True)
    ddl = (
        """
        CREATE TABLE st_trade_account_v2 (
            account_id TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            initial_cash NUMERIC NOT NULL,
            cash_balance NUMERIC NOT NULL,
            real_trading_enabled INTEGER NOT NULL,
            fee_profile_version TEXT NOT NULL,
            instrument_rule_version TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE si_trade_calendar (
            trade_date DATE PRIMARY KEY,
            trade_status INTEGER NOT NULL
        )
        """,
        """
        CREATE TABLE st_screener_candidate_pool (
            as_of_date DATE NOT NULL,
            source TEXT NOT NULL,
            status TEXT NOT NULL,
            stock_code TEXT NOT NULL,
            stock_name TEXT NOT NULL,
            score NUMERIC NOT NULL,
            reason TEXT,
            payload_json TEXT
        )
        """,
        """
        CREATE TABLE st_quant_review_digest (
            review_date DATE NOT NULL,
            adjust_type INTEGER NOT NULL,
            factor_validation_json TEXT
        )
        """,
        """
        CREATE TABLE st_instrument_rule_v2 (
            stock_code TEXT NOT NULL,
            effective_from DATE NOT NULL,
            effective_to DATE,
            rule_version TEXT NOT NULL,
            fee_profile_version TEXT NOT NULL,
            permission_confirmed INTEGER NOT NULL,
            suspended INTEGER NOT NULL,
            buy_lot_size INTEGER NOT NULL,
            sell_lot_size INTEGER NOT NULL,
            tick_size NUMERIC NOT NULL
        )
        """,
        """
        CREATE TABLE st_trade_intent_v2 (
            intent_id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            decision_run_uid TEXT NOT NULL,
            strategy_version TEXT NOT NULL,
            stock_code TEXT NOT NULL,
            theme_code TEXT NOT NULL,
            action TEXT NOT NULL,
            current_quantity INTEGER NOT NULL,
            target_quantity INTEGER NOT NULL,
            target_weight NUMERIC NOT NULL,
            earliest_at DATETIME NOT NULL,
            expires_at DATETIME NOT NULL,
            limit_price NUMERIC NOT NULL,
            worst_price NUMERIC NOT NULL,
            initial_stop NUMERIC NOT NULL,
            protective_stop NUMERIC NOT NULL,
            invalidation_condition TEXT NOT NULL,
            reason_code TEXT NOT NULL,
            evidence_json TEXT NOT NULL,
            intent_version INTEGER NOT NULL,
            idempotency_key TEXT NOT NULL UNIQUE,
            created_at DATETIME NOT NULL
        )
        """,
        """
        CREATE TABLE st_risk_decision_v2 (
            intent_id TEXT PRIMARY KEY,
            decision_status TEXT NOT NULL,
            requested_quantity INTEGER NOT NULL,
            approved_quantity INTEGER NOT NULL,
            trade_risk NUMERIC NOT NULL,
            post_single_weight NUMERIC NOT NULL,
            post_total_weight NUMERIC NOT NULL,
            post_theme_weight NUMERIC NOT NULL,
            post_open_risk NUMERIC NOT NULL,
            post_cash NUMERIC NOT NULL,
            checks_json TEXT NOT NULL,
            first_failure TEXT,
            decision_hash TEXT NOT NULL,
            created_at DATETIME NOT NULL
        )
        """,
        """
        CREATE TABLE st_order_v2 (
            order_id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            intent_id TEXT NOT NULL,
            stock_code TEXT NOT NULL,
            side TEXT NOT NULL,
            order_type TEXT NOT NULL,
            limit_price NUMERIC NOT NULL,
            quantity INTEGER NOT NULL,
            filled_quantity INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            waiting_reason TEXT,
            earliest_at DATETIME NOT NULL,
            expires_at DATETIME NOT NULL,
            idempotency_key TEXT NOT NULL UNIQUE,
            created_at DATETIME NOT NULL,
            updated_at DATETIME NOT NULL
        )
        """,
        """
        CREATE TABLE st_position_lot_v2 (
            lot_id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            stock_code TEXT NOT NULL,
            strategy_version TEXT NOT NULL,
            remaining_quantity INTEGER NOT NULL,
            cost_price NUMERIC NOT NULL,
            opened_trade_date DATE NOT NULL,
            initial_stop NUMERIC NOT NULL,
            protective_stop NUMERIC NOT NULL
        )
        """,
        """
        CREATE TABLE sm_stock_current (
            stock_code TEXT PRIMARY KEY,
            price NUMERIC NOT NULL
        )
        """,
    )
    with engine.begin() as conn:
        for stmt in ddl:
            conn.exec_driver_sql(stmt)
        conn.execute(
            text(
                "INSERT INTO st_trade_account_v2 VALUES "
                "('paper-main-v2', 'ACTIVE', 200000, 200000, 0, 'guojin_fee_v2.0.0', 'paper_instrument_qmt_v2.1.0')"
            )
        )
        for d in ("2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22"):
            conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d})
        for code in ("300124", "600089", "600150", "601991", "000001"):
            conn.execute(
                text(
                    "INSERT INTO st_instrument_rule_v2 VALUES "
                    "(:c, '2026-01-01', NULL, 'paper_instrument_qmt_v2.1.0', 'guojin_fee_v2.0.0', 1, 0, 100, 1, 0.01)"
                ),
                {"c": code},
            )
        # Pool: 1 vetoed (highest score!), 2 approved/overflow PUBLISHED, 1 extra PUBLISHED, 1 BACKTEST_WATCH
        pool = [
            ("2026-12-14", "low_chase_coil_flow", "PUBLISHED", "601991", "大唐发电", 95.0, "高分但被否决", json.dumps({"close_price": 4.00})),
            ("2026-12-14", "low_chase_coil_flow", "PUBLISHED", "600150", "中国船舶", 88.0, "普通候选", json.dumps({"close_price": 35.00})),
            ("2026-12-14", "low_chase_coil_flow", "PUBLISHED", "600089", "特变电工", 82.0, "替补候选", json.dumps({"close_price": 15.00})),
            ("2026-12-14", "low_chase_coil_flow", "PUBLISHED", "300124", "汇川技术", 80.0, "复盘通过", json.dumps({"close_price": 56.00})),
            ("2026-12-14", "capacity_hugging_live", "BACKTEST_WATCH", "000001", "平安银行", 99.0, "回测失败", json.dumps({"close_price": 11.00})),
        ]
        for row in pool:
            conn.execute(
                text(
                    "INSERT INTO st_screener_candidate_pool VALUES (:d, :src, :st, :c, :n, :s, :r, :p)"
                ),
                {"d": row[0], "src": row[1], "st": row[2], "c": row[3], "n": row[4], "s": row[5], "r": row[6], "p": row[7]},
            )
        review_fv = {
            "tactical_review": {
                "status": "READY",
                "strategy_vetting": {
                    "approved_executable": [{"stock_code": "300124"}],
                    "watch_only_overflow": [{"stock_code": "600089"}],
                    "vetoed_by_review": [{"stock_code": "601991"}],
                },
            }
        }
        conn.execute(
            text("INSERT INTO st_quant_review_digest VALUES ('2026-12-14', 0, :fv)"),
            {"fv": json.dumps(review_fv)},
        )
    return engine


def test_stage_buy_respects_veto_priority_limits_idempotency_and_buy_gate():
    engine = _setup_paper_db()
    now = datetime(2026, 12, 15, 8, 30, 0)
    res = stage_low_chase_paper_buy_orders(engine, signal_date="2026-12-14", now=now)
    assert res["status"] == "ok"
    assert res["staged_count"] == 2
    assert res["automatic_real_order_submission"] is False
    # 601991 is vetoed; 000001 is BACKTEST_WATCH; 300124 (approved) + 600089 (overflow) must win over 600150!
    assert [o["stock_code"] for o in res["orders"]] == ["300124", "600089"]
    assert res["orders"][0]["limit_price"] == pytest.approx(57.12, abs=0.02)
    assert res["orders"][0]["initial_stop"] == pytest.approx(52.64, abs=0.02)
    assert res["orders"][0]["quantity"] == 300  # <= 20,000 / (57.12 * 1.005) => 3 lots

    # Idempotency check
    res2 = stage_low_chase_paper_buy_orders(engine, signal_date="2026-12-14", now=now)
    assert res2["staged_count"] == 0

    # Verify execution buy gate allows genuine order and rejects BACKTEST_WATCH / tampered order
    with engine.connect() as conn:
        order = dict(
            conn.execute(
                text(
                    "SELECT o.*, i.strategy_version FROM st_order_v2 o "
                    "JOIN st_trade_intent_v2 i ON i.intent_id = o.intent_id "
                    "WHERE o.stock_code = '300124' LIMIT 1"
                )
            ).mappings().one()
        )
        ok_gate = _execution_buy_gate_decision(conn, order=order, now=datetime(2026, 12, 15, 9, 35, 0))
        assert ok_gate.allowed is True

        tampered = dict(order)
        tampered["stock_code"] = "000001"  # only BACKTEST_WATCH!
        bad_gate = _execution_buy_gate_decision(conn, order=tampered, now=datetime(2026, 12, 15, 9, 35, 0))
        assert bad_gate.allowed is False
        assert bad_gate.reason_code == "LOW_CHASE_PAPER_TRIAL_INVALID"


def test_stage_buy_hard_refuses_real_trading_account():
    engine = _setup_paper_db()
    with engine.begin() as conn:
        conn.execute(text("UPDATE st_trade_account_v2 SET real_trading_enabled = 1 WHERE account_id = 'paper-main-v2'"))
    with pytest.raises(RuntimeError, match="real_trading_enabled"):
        stage_low_chase_paper_buy_orders(engine, signal_date="2026-12-14", now=datetime(2026, 12, 15, 8, 30, 0))


def test_stage_exit_enforces_t_plus_1_hard_stop_and_time_exit():
    engine = _setup_paper_db()
    with engine.begin() as conn:
        # Lot opened today (2026-12-15): T+1 must block exit even below stop!
        conn.execute(
            text(
                "INSERT INTO st_position_lot_v2 VALUES "
                "('lot-today', 'paper-main-v2', '300124', :sv, 300, 56.00, '2026-12-15', 52.64, 52.64)"
            ),
            {"sv": LOW_CHASE_STRATEGY_VERSION},
        )
        # Lot opened 2026-12-14: eligible on 2026-12-15 for HARD_STOP
        conn.execute(
            text(
                "INSERT INTO st_position_lot_v2 VALUES "
                "('lot-stop', 'paper-main-v2', '600089', :sv, 1200, 15.00, '2026-12-14', 14.10, 14.10)"
            ),
            {"sv": LOW_CHASE_STRATEGY_VERSION},
        )
        # Lot opened 2026-12-14: held 5 sessions by 2026-12-21 for TIME_EXIT
        conn.execute(
            text(
                "INSERT INTO st_position_lot_v2 VALUES "
                "('lot-time', 'paper-main-v2', '600150', :sv, 500, 35.00, '2026-12-14', 32.90, 32.90)"
            ),
            {"sv": LOW_CHASE_STRATEGY_VERSION},
        )
        conn.execute(text("INSERT INTO sm_stock_current VALUES ('300124', 50.00), ('600089', 14.00), ('600150', 36.50)"))

    res_d1 = stage_low_chase_paper_exit_orders(engine, now=datetime(2026, 12, 15, 10, 0, 0))
    assert res_d1["staged_exits"] == 1
    assert res_d1["orders"][0]["stock_code"] == "600089"
    assert res_d1["orders"][0]["reason"] == "HARD_STOP"

    # Re-run same day is idempotent
    assert stage_low_chase_paper_exit_orders(engine, now=datetime(2026, 12, 15, 10, 3, 0))["staged_exits"] == 0

    # Day 5 (2026-12-21): 600150 hits TIME_EXIT (5 sessions after 2026-12-14: 15,16,17,18,21)
    res_d5 = stage_low_chase_paper_exit_orders(engine, now=datetime(2026, 12, 21, 10, 0, 0))
    codes_reasons = {(o["stock_code"], o["reason"]) for o in res_d5["orders"]}
    assert ("600150", "TIME_EXIT") in codes_reasons


def test_paper_snapshot_quote_handles_production_sm_stock_current_without_pre_close():
    """Regression: production sm_stock_current omits pre_close and stores volume in lots."""
    engine = create_engine("sqlite:///:memory:", future=True)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            """
            CREATE TABLE sm_stock_current (
                stock_code TEXT PRIMARY KEY,
                price NUMERIC NOT NULL,
                "change" NUMERIC NOT NULL,
                change_pct NUMERIC NOT NULL,
                volume NUMERIC NOT NULL,
                amount NUMERIC NOT NULL,
                snapshot_at DATETIME NOT NULL,
                etl_sync_at DATETIME NOT NULL,
                data_source TEXT NOT NULL,
                source_time DATETIME NOT NULL,
                received_at DATETIME NOT NULL,
                batch_id TEXT NOT NULL
            )
            """
        )
        conn.exec_driver_sql(
            """
            CREATE TABLE st_quote_event_v2 (
                quote_event_id TEXT PRIMARY KEY,
                stock_code TEXT NOT NULL,
                quote_at DATETIME NOT NULL,
                received_at DATETIME NOT NULL,
                bid1 NUMERIC,
                bid1_volume INTEGER,
                ask1 NUMERIC,
                ask1_volume INTEGER,
                last_price NUMERIC,
                pre_close NUMERIC,
                upper_limit NUMERIC,
                lower_limit NUMERIC,
                suspended INTEGER NOT NULL DEFAULT 0,
                source_provider TEXT NOT NULL,
                source_batch_id TEXT NOT NULL,
                payload_hash TEXT NOT NULL,
                created_at DATETIME NOT NULL
            )
            """
        )
        now = datetime(2026, 12, 15, 10, 5, 0)
        # 50,000 lots = 5,000,000 shares => amount ~= 283,100,000 yuan
        conn.execute(
            text(
                """
                INSERT INTO sm_stock_current VALUES
                ('300124', 56.62, -0.48, -0.84, 50000, 283100000,
                 :t, :t, 'gj_big_qmt_inner', :t, :t, 'batch-1')
                """
            ),
            {"t": datetime(2026, 12, 15, 10, 4, 50)},
        )
        quote, liq, provider = _paper_snapshot_quote(
            conn,
            stock_code="300124",
            now=now,
            lot_size=100,
            already_filled_quantity=0,
        )
        assert quote is not None
        assert quote.last_price == Decimal("56.62")
        assert "paper_qmt_snapshot" in provider
        # 50,000 lots * 100 = 5,000,000 shares; 0.1% participation => 5,000 shares
        assert liq == 5000
        stored_pre = conn.execute(
            text("SELECT pre_close FROM st_quote_event_v2 WHERE quote_event_id = :id"),
            {"id": quote.event_id},
        ).scalar()
        assert float(stored_pre) == pytest.approx(57.10, abs=0.01)

        match = PaperSnapshotMatcher().match(
            side=OrderSide.BUY,
            remaining_quantity=300,
            approved_remaining_quantity=300,
            limit_price=Decimal("58.25"),
            quote=quote,
            now=now,
            tick_size=Decimal("0.01"),
            liquidity_quantity=liq,
        )
        assert match.status == "FILLED"
        assert match.fill_quantity == 300
        assert match.fill_price == Decimal("56.65")


def test_midcap_relay_staging_open_floor_gate_and_close_stop_ride_lu_exits():
    engine = _setup_paper_db()
    with engine.begin() as conn:
        for code in ("002555", "002666"):
            conn.execute(
                text(
                    "INSERT INTO st_instrument_rule_v2 VALUES "
                    "(:c, '2026-01-01', NULL, 'paper_instrument_qmt_v2.1.0', 'guojin_fee_v2.0.0', 1, 0, 100, 1, 0.01)"
                ),
                {"c": code},
            )
        conn.execute(
            text("INSERT INTO st_screener_candidate_pool VALUES ('2026-12-14', 'midcap_first_board_relay', 'PUBLISHED', '002555', '首板甲', 0.82, '首板', :p)"),
            {"p": json.dumps({"close_price": 20.00})},
        )
        conn.execute(
            text("INSERT INTO st_screener_candidate_pool VALUES ('2026-12-14', 'midcap_first_board_relay', 'PUBLISHED', '002666', '首板乙', 0.78, '首板', :p)"),
            {"p": json.dumps({"close_price": 10.00})},
        )

    now = datetime(2026, 12, 15, 8, 30, 0)
    res = stage_midcap_relay_paper_buy_orders(engine, signal_date="2026-12-14", now=now)
    assert res["status"] == "ok"
    assert res["staged_count"] == 2
    assert res["automatic_real_order_submission"] is False
    first = res["orders"][0]
    assert first["stock_code"] == "002555"
    assert first["min_entry_price"] == pytest.approx(20.10, abs=0.02)
    assert first["limit_price"] == pytest.approx(21.10, abs=0.02)
    assert first["initial_stop"] == pytest.approx(18.00, abs=0.02)

    # Idempotent & expires after 10:15 morning window
    assert stage_midcap_relay_paper_buy_orders(engine, signal_date="2026-12-14", now=now)["staged_count"] == 0
    expired = stage_midcap_relay_paper_buy_orders(engine, signal_date="2026-12-14", now=datetime(2026, 12, 15, 10, 20, 0))
    assert expired["reason"] == "EXECUTION_WINDOW_EXPIRED"

    # Buy gate approves genuine order, and min_entry_price floor blocks weak gap-down < +0.5%
    with engine.connect() as conn:
        order = dict(
            conn.execute(
                text(
                    "SELECT o.*, i.strategy_version FROM st_order_v2 o "
                    "JOIN st_trade_intent_v2 i ON i.intent_id = o.intent_id "
                    "WHERE o.stock_code = '002555' LIMIT 1"
                )
            ).mappings().one()
        )
        assert str(order["expires_at"]).endswith("10:15:00")
        assert _execution_buy_gate_decision(conn, order=order, now=datetime(2026, 12, 15, 9, 35, 0)).allowed is True
        assert _entry_min_price_wait_reason(conn, order=order, side=OrderSide.BUY, fill_price=Decimal("19.90")) == "MIDCAP_RELAY_BELOW_OPEN_FLOOR"
        assert _entry_min_price_wait_reason(conn, order=order, side=OrderSide.BUY, fill_price=Decimal("20.50")) == ""

    # Test midcap_relay exits: close-stop only >= 14:35, and Day-3 limit-up keeps riding!
    with engine.begin() as conn:
        conn.exec_driver_sql("ALTER TABLE sm_stock_current ADD COLUMN change_pct NUMERIC DEFAULT 0")
        # 002555: opened 2026-12-14, dipped -11% (below 18.00 stop)
        conn.execute(
            text(
                "INSERT INTO st_position_lot_v2 VALUES "
                "('lot-mc-stop', 'paper-main-v2', '002555', :sv, 900, 20.00, '2026-12-14', 18.00, 18.00)"
            ),
            {"sv": MIDCAP_RELAY_STRATEGY_VERSION},
        )
        # 002666: opened 2026-12-14, Day 3 (2026-12-17) sealed at limit-up +10.0%
        conn.execute(
            text(
                "INSERT INTO st_position_lot_v2 VALUES "
                "('lot-mc-lu', 'paper-main-v2', '002666', :sv, 1800, 10.00, '2026-12-14', 9.00, 9.00)"
            ),
            {"sv": MIDCAP_RELAY_STRATEGY_VERSION},
        )
        conn.execute(text("INSERT INTO sm_stock_current (stock_code, price, change_pct) VALUES ('002555', 17.80, -8.0), ('002666', 13.31, 10.0)"))

    # Morning 10:00 dip must NOT wash out midcap_relay before close window
    assert stage_low_chase_paper_exit_orders(engine, now=datetime(2026, 12, 15, 10, 0, 0))["staged_exits"] == 0
    # 14:40 close window triggers HARD_STOP on 002555
    res_stop = stage_low_chase_paper_exit_orders(engine, now=datetime(2026, 12, 15, 14, 40, 0))
    assert {(o["stock_code"], o["reason"]) for o in res_stop["orders"]} == {("002555", "HARD_STOP")}

    # Day 3 (2026-12-17 14:40): 002666 sealed at +10.0% -> rides limit-up (NO TIME_EXIT!)
    res_ride = stage_low_chase_paper_exit_orders(engine, now=datetime(2026, 12, 17, 14, 40, 0))
    assert not any(o["stock_code"] == "002666" for o in res_ride["orders"])

    # Day 4 (2026-12-18 14:40): 002666 breaks board (+2.0%) -> TIME_EXIT!
    with engine.begin() as conn:
        conn.execute(text("UPDATE sm_stock_current SET price = 13.58, change_pct = 2.0 WHERE stock_code = '002666'"))
    res_break = stage_low_chase_paper_exit_orders(engine, now=datetime(2026, 12, 18, 14, 40, 0))
    assert ("002666", "TIME_EXIT") in {(o["stock_code"], o["reason"]) for o in res_break["orders"]}


def test_review_veto_ignores_macro_only_ice_freeze_but_keeps_stock_specific_veto():
    """Macro-only ICE_FREEZE banner must not block OOS-verified paper strategies; stock vetoes still block."""
    engine = _setup_paper_db()
    review_fv = {
        "tactical_review": {
            "status": "READY",
            "strategy_vetting": {
                "approved_executable": [],
                "watch_only_overflow": [],
                "vetoed_by_review": [
                    {
                        "stock_code": "601991",
                        "veto_reason": "大盘处于退潮冰点防守期，关闭新增开仓；当日风险公告：股东减持",
                    },
                    {
                        "stock_code": "600089",
                        "veto_reason": "均线结构未走顺（空头压制）",
                    },
                    {
                        "stock_code": "300124",
                        "veto_reason": "大盘处于退潮冰点防守期，关闭新增开仓",
                    },
                    {
                        "stock_code": "600150",
                        "veto_reason": "大盘处于退潮冰点防守期，关闭新增开仓",
                    },
                ],
            },
        }
    }
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE st_quant_review_digest SET factor_validation_json = :fv WHERE review_date = '2026-12-14'"),
            {"fv": json.dumps(review_fv, ensure_ascii=False)},
        )

    res = stage_low_chase_paper_buy_orders(
        engine,
        signal_date="2026-12-14",
        now=datetime(2026, 12, 15, 8, 30, 0),
    )
    assert res["status"] == "ok"
    staged_codes = [o["stock_code"] for o in res["orders"]]
    # 601991 (combined risk notice) and 600089 (MA60 veto) stay blocked;
    # 600150 & 300124 (macro-only ICE_FREEZE) still stage in score order!
    assert staged_codes == ["600150", "300124"]


def test_reconcile_account_accepts_qmt_datadir_verified_and_rejects_untrusted_sources():
    """Reproduce 2026-12-15 production RECONCILIATION_BLOCKED caused by qmt_datadir/VERIFIED close bars."""
    import re
    from sqlalchemy import event
    from server.trading_v2.reconciliation import reconcile_account

    engine = create_engine("sqlite:///:memory:", future=True)

    @event.listens_for(engine, "connect")
    def _sqlite_compat(dbapi_conn, _rec):
        dbapi_conn.create_function("GREATEST", 2, lambda a, b: a if a >= b else b)

    @event.listens_for(engine, "before_cursor_execute", retval=True)
    def _rewrite_mysql_for_sqlite(_conn, _cursor, statement, parameters, context, executemany):
        sql = statement.replace(" FOR UPDATE", "")
        sql = re.sub(r"DATE_ADD\(\s*(\?)\s*,\s*INTERVAL\s+1\s+DAY\s*\)", r"date(\1, '+1 day')", sql)
        if isinstance(parameters, tuple):
            parameters = tuple(float(v) if isinstance(v, Decimal) else v for v in parameters)
        elif isinstance(parameters, list):
            parameters = [float(v) if isinstance(v, Decimal) else v for v in parameters]
        elif isinstance(parameters, dict):
            parameters = {k: (float(v) if isinstance(v, Decimal) else v) for k, v in parameters.items()}
        return sql, parameters

    ddl = (
        """
        CREATE TABLE st_trade_account_v2 (
            account_id TEXT PRIMARY KEY,
            initial_cash NUMERIC NOT NULL,
            cash_balance NUMERIC NOT NULL,
            peak_equity NUMERIC NOT NULL,
            status TEXT NOT NULL,
            fee_profile_version TEXT NOT NULL,
            instrument_rule_version TEXT NOT NULL,
            created_at DATETIME NOT NULL,
            updated_at DATETIME NOT NULL
        )
        """,
        """
        CREATE TABLE st_cash_ledger_v2 (
            cash_event_id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            amount NUMERIC NOT NULL,
            balance_after NUMERIC NOT NULL,
            occurred_at DATETIME NOT NULL
        )
        """,
        """
        CREATE TABLE st_position_lot_v2 (
            lot_id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            stock_code TEXT NOT NULL,
            remaining_quantity INTEGER NOT NULL
        )
        """,
        """
        CREATE TABLE st_order_v2 (
            order_id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            filled_quantity INTEGER NOT NULL,
            created_at DATETIME NOT NULL
        )
        """,
        """
        CREATE TABLE st_fill_v2 (
            fill_id TEXT PRIMARY KEY,
            account_id TEXT NOT NULL,
            order_id TEXT NOT NULL,
            stock_code TEXT NOT NULL,
            side TEXT NOT NULL,
            quantity INTEGER NOT NULL,
            idempotency_key TEXT NOT NULL,
            filled_at DATETIME NOT NULL
        )
        """,
        """
        CREATE TABLE st_instrument_rule_v2 (
            stock_code TEXT NOT NULL,
            security_type TEXT NOT NULL,
            effective_from DATE NOT NULL,
            effective_to DATE,
            rule_version TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE sm_stock_kline (
            stock_code TEXT NOT NULL,
            trade_date DATE NOT NULL,
            k_type INTEGER NOT NULL,
            adjust_type INTEGER NOT NULL,
            close NUMERIC NOT NULL,
            data_source TEXT,
            data_version TEXT,
            quality_status TEXT,
            received_at DATETIME
        )
        """,
        """
        CREATE TABLE st_reconciliation_v2 (
            account_id TEXT NOT NULL,
            trade_date DATE NOT NULL,
            version INTEGER NOT NULL,
            status TEXT NOT NULL,
            cash_difference NUMERIC NOT NULL,
            equity_difference NUMERIC NOT NULL,
            position_difference INTEGER NOT NULL,
            order_difference INTEGER NOT NULL,
            fill_difference INTEGER NOT NULL,
            checks_json TEXT NOT NULL,
            reconciliation_hash TEXT NOT NULL,
            created_at DATETIME NOT NULL
        )
        """,
        """
        CREATE TABLE st_equity_daily_v2 (
            account_id TEXT NOT NULL,
            trade_date DATE NOT NULL,
            cash_balance NUMERIC NOT NULL,
            market_value NUMERIC NOT NULL,
            receivables NUMERIC NOT NULL,
            payables NUMERIC NOT NULL,
            total_equity NUMERIC NOT NULL,
            peak_equity NUMERIC NOT NULL,
            drawdown NUMERIC NOT NULL,
            price_snapshot_hash TEXT NOT NULL,
            created_at DATETIME NOT NULL
        )
        """,
    )
    with engine.begin() as conn:
        for stmt in ddl:
            conn.exec_driver_sql(stmt)
        conn.exec_driver_sql(
            "INSERT INTO st_trade_account_v2 VALUES "
            "('paper-main-v2', 200000.00, 182988.00, 200000.00, 'RECONCILIATION_BLOCKED', "
            "'guojin_fee_v2.0.0', 'paper_instrument_qmt_v2.1.0', '2026-07-27 00:00:00', '2026-12-15 19:15:00')"
        )
        conn.exec_driver_sql(
            "INSERT INTO st_cash_ledger_v2 VALUES "
            "('c1', 'paper-main-v2', 200000.00, 200000.00, '2026-07-27 09:00:00'), "
            "('c2', 'paper-main-v2', -17012.00, 182988.00, '2026-12-15 09:31:00')"
        )
        conn.exec_driver_sql(
            "INSERT INTO st_order_v2 VALUES ('o1', 'paper-main-v2', 300, '2026-12-14 19:00:00')"
        )
        conn.exec_driver_sql(
            "INSERT INTO st_fill_v2 VALUES "
            "('f1', 'paper-main-v2', 'o1', '300124', 'BUY', 300, 'idem-1', '2026-12-15 09:31:00')"
        )
        conn.exec_driver_sql(
            "INSERT INTO st_position_lot_v2 VALUES ('lot-1', 'paper-main-v2', '300124', 300)"
        )
        conn.exec_driver_sql(
            "INSERT INTO st_instrument_rule_v2 VALUES "
            "('300124', 'STOCK', '2026-07-27', NULL, 'paper_instrument_qmt_v2.1.0')"
        )
        conn.exec_driver_sql(
            "INSERT INTO sm_stock_kline VALUES "
            "('300124', '2026-12-15', 1, 0, 56.42, 'qmt_datadir', 'deadbeef1234567890abcdef12345678', 'VERIFIED', '2026-12-15 16:05:00')"
        )

    res_ok = reconcile_account(engine, account_id="paper-main-v2", trade_date=date(2026, 12, 15))
    assert res_ok["status"] == "PASS"
    assert res_ok["checks"]["invalid_close_price_sources"] == []
    assert res_ok["checks"]["price_snapshot_complete"] is True
    with engine.connect() as conn:
        assert conn.execute(
            text("SELECT status FROM st_trade_account_v2 WHERE account_id = 'paper-main-v2'")
        ).scalar() == "ACTIVE"

    # Untrusted source (eastmoney) must STILL block reconciliation!
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE sm_stock_kline SET data_source = 'eastmoney' WHERE stock_code = '300124'")
    res_bad_src = reconcile_account(engine, account_id="paper-main-v2", trade_date=date(2026, 12, 15))
    assert res_bad_src["status"] == "RECONCILIATION_BLOCKED"
    assert res_bad_src["checks"]["invalid_close_price_sources"] == ["300124"]
    with engine.connect() as conn:
        assert conn.execute(
            text("SELECT status FROM st_trade_account_v2 WHERE account_id = 'paper-main-v2'")
        ).scalar() == "RECONCILIATION_BLOCKED"

    # Official source with unverified quality_status or empty data_version must STILL block!
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "UPDATE sm_stock_kline SET data_source = 'qmt_datadir', quality_status = 'PENDING' WHERE stock_code = '300124'"
        )
    res_bad_q = reconcile_account(engine, account_id="paper-main-v2", trade_date=date(2026, 12, 15))
    assert res_bad_q["status"] == "RECONCILIATION_BLOCKED"
    assert res_bad_q["checks"]["invalid_close_price_sources"] == ["300124"]

