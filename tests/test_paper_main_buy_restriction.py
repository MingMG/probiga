from datetime import datetime
from decimal import Decimal

from sqlalchemy import create_engine, event, text

from server.trading_v2.execution import _execution_buy_gate_decision
from server.trading_v2.execution_buy_gate import paper_buy_restricted
from server.trading_v2.low_chase_paper import stage_low_chase_paper_buy_orders
from server.trading_v2.position_monitor import _persist_add_chain
from server.trading_v3 import paper_execution
import test_dynamic_shadow_ledger as shadow
from test_low_chase_paper import _setup_paper_db


def test_main_paper_skips_ineligible_candidate_before_assigning_slots():
    engine = _setup_paper_db()
    with engine.begin() as db:
        for table in ("st_instrument_rule_v2", "st_screener_candidate_pool"):
            db.execute(text(f"UPDATE {table} SET stock_code='688001' WHERE stock_code='300124'"))
        db.execute(text("DELETE FROM st_quant_review_digest"))
        db.execute(text("UPDATE st_screener_candidate_pool SET score=100 WHERE stock_code='688001'"))
    result = stage_low_chase_paper_buy_orders(
        engine, signal_date="2026-12-14", now=datetime(2026, 12, 15, 8, 30)
    )
    assert result["staged_count"] == 2
    with engine.connect() as db:
        assert db.execute(text("SELECT COUNT(*) FROM st_order_v2 WHERE stock_code='688001'")).scalar() == 0


def test_only_buy_remainder_is_restricted_for_this_account():
    order = dict(account_id="paper-main-v2", stock_code="688001.SH", side="BUY")
    now = datetime(2026, 12, 15, 9, 35)
    with _setup_paper_db().connect() as db:
        result = _execution_buy_gate_decision(db, order=order, now=now)
        assert not result.allowed and result.reason_code == "PAPER_ACCOUNT_BUY_RESTRICTED"
        order["side"] = "SELL"
        assert _execution_buy_gate_decision(db, order=order, now=now).allowed
    assert not paper_buy_restricted("paper-v4-other", "688001")
    assert not paper_buy_restricted("paper-main-v2", "300124")


def test_restricted_holding_cannot_be_increased():
    now = datetime(2026, 12, 15, 9, 35)
    with _setup_paper_db().connect() as db:
        result = _persist_add_chain(
            db, account={"account_id": "paper-main-v2"}, trade_date=now.date(), run_uid="test",
            market_regime="NORMAL", strategy_version="test", stock_code="688001", theme_code="test",
            current_quantity=200, target_quantity=400, last_price=Decimal("10"),
            initial_stop=Decimal("9"), protective_stop=Decimal("9"), invalidation="stop",
            signal={"lifecycle_status": "PAPER_TRIAL"}, now=now,
        )
        assert result == {"status": "BLOCKED", "reason_code": "PAPER_ACCOUNT_BUY_RESTRICTED"}


def test_v3_shadow_bootstrap_blocks_restricted_new_order():
    with create_engine("sqlite://").begin() as db:
        shadow._schema(db)
        shadow._insert_bootstrap_prerequisites(db)
        plan = shadow._create_named_plan(db, 688001 - 600100)
        industry = dict(db.execute(text("SELECT * FROM st_strategy_industry_history")).mappings().one())
        industry.pop("row_hash")
        industry.update(stock_code="688001", source_fact_id="industry-688001-20260821")
        db.execute(text("UPDATE st_strategy_industry_history SET stock_code=:stock_code, "
                        "source_fact_id=:source_fact_id, row_hash=:digest"),
                   {**industry, "digest": shadow._digest(industry)})
        db.execute(text("UPDATE sm_stock_kline SET stock_code='688001'"))
        plans = [plan["plan_id"]]
        result = paper_execution.materialize_dynamic_shadow_bootstrap_orders(
            db, plan_ids=plans, governance_run_uid=shadow._persist_capacity_run(db, plans),
        )
        assert result["skipped"] == [{"plan_id": plans[0], "reason": "PAPER_ACCOUNT_BUY_RESTRICTED"}]
        assert not result["created"]
        assert db.execute(text("SELECT COUNT(*) FROM st_trade_intent_v2")).scalar() == 0


def test_v3_blocks_auction_approved_buy_but_queues_existing_position_exit(monkeypatch):
    engine = create_engine("sqlite://")

    @event.listens_for(engine, "before_cursor_execute", retval=True)
    def sqlite_dialect(conn, cursor, statement, parameters, context, executemany):
        sql = statement.replace("FOR UPDATE", "").replace("INSERT IGNORE", "INSERT OR IGNORE")
        return sql, tuple(str(p) if isinstance(p, Decimal) else p for p in parameters)

    with engine.begin() as db:
        shadow._schema(db)
        shadow._insert_bootstrap_prerequisites(db)
        db.exec_driver_sql("ALTER TABLE st_position_lot_v2 ADD COLUMN cost_price REAL")
        db.exec_driver_sql("ALTER TABLE st_position_lot_v2 ADD COLUMN theme_code TEXT")
        db.exec_driver_sql("CREATE TABLE st_position_state_v3 (account_id,stock_code,last_action,updated_at,average_cost)")
        db.exec_driver_sql("INSERT INTO st_position_lot_v2 VALUES ('lot','paper-main-v2','688002',200,9,10,'test')")
        db.exec_driver_sql("INSERT INTO st_position_state_v3 VALUES ('paper-main-v2','688002','SELL_ALL','2026-08-21',10)")
        db.exec_driver_sql("CREATE TABLE st_decision_run_v3 (run_uid,trade_date,status,lifecycle_status)")
        db.exec_driver_sql("INSERT INTO st_decision_run_v3 VALUES ('test','2026-08-21','COMPLETED','PAPER_ACTIVE')")
        db.exec_driver_sql("CREATE TABLE st_alpha_forecast_v3 (run_uid,stock_code,initial_stop_pct)")
        db.exec_driver_sql("CREATE TABLE st_target_portfolio_v3 (run_uid,stock_code,rank_no,target_quantity,target_value)")
        db.exec_driver_sql("INSERT INTO st_target_portfolio_v3 VALUES ('test','688001',1,400,8000)")

    truth = dict(run_status="COMPLETED", actionable_status="PAPER_ACTIONABLE",
                 paper_order_authority="V2_GATED", decision_scope="INTERNAL_PAPER_TRIAL")
    payload = {"decision_truth": truth, "decision_snapshot": {"valuation_prices": {"688002": 10}}}
    monkeypatch.setattr(paper_execution, "_verify_persisted_decision_truth",
                        lambda *a, **kw: (payload, 200000, True, None))
    monkeypatch.setattr(paper_execution, "_sync_v3_execution_plan_states", lambda *a, **kw: None)
    monkeypatch.setattr(paper_execution, "_cancel_superseded_v3_buys", lambda *a, **kw: {})
    result = paper_execution.materialize_internal_paper_orders(
        engine, run_uid="test", allowed_buy_codes={"688001"},
    )
    assert result["skipped"][0]["reason"] == "PAPER_ACCOUNT_BUY_RESTRICTED"
    assert result["paper_order_count"] == 1
    assert result["real_order_count"] == 0
    with engine.connect() as db:
        assert db.exec_driver_sql("SELECT stock_code,side,quantity FROM st_order_v2").all() == [("688002", "SELL", 200)]
        assert db.exec_driver_sql("SELECT remaining_quantity FROM st_position_lot_v2").scalar() == 200
        assert db.exec_driver_sql("SELECT stock_code FROM st_target_portfolio_v3").scalar() == "688001"
