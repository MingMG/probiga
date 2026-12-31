"""Exercise the complete manual ledger paths against a transactional database."""
from datetime import date

import pytest
from sqlalchemy import create_engine, text

from server.api.routers import hot_data as api

CODE = "600001"


@pytest.fixture()
def db(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        for ddl in (
            "si_all_code(stock_code,short_name)",
            "sm_stock_snapshot(stock_code,sort_order,is_holding)",
            "st_user_portfolio(stock_code TEXT PRIMARY KEY,short_name,cost_price,shares,position_source,"
            "position_date,add_date,sort_order,notes,is_holding,etl_sync_at)",
            "st_portfolio_trans_log(id INTEGER PRIMARY KEY,stock_code,trans_type,price,shares,source,"
            "trans_date,created_at)",
            "st_trade_flow(id INTEGER PRIMARY KEY,stock_code,short_name,flow_type,source,strategy_type,"
            "trade_mode,trans_type,price,shares,amount,fee,reason,ai_score,trans_date,trans_time)",
        ):
            conn.execute(text("CREATE TABLE " + ddl))
        conn.execute(text("INSERT INTO sm_stock_snapshot VALUES ('600001',0,0)"))
    monkeypatch.setattr(api, "get_engine", lambda: engine)
    monkeypatch.setattr(api, "_ensure_portfolio_position_columns", lambda: None)
    monkeypatch.setattr(api, "_invalidate_portfolio_snapshot_cache", lambda: None)
    def read(sql, params=None):
        with engine.connect() as conn:
            return conn.execute(text(sql), params or {}).mappings().all()
    monkeypatch.setattr(api, "_read_sql", read)
    yield engine
    engine.dispose()


def save(qty, cost=10):
    result = api.portfolio_add(api.PortfolioAdd(stock_code=CODE, shares=qty, cost_price=cost))
    assert result["status"] == "ok", result


def trade(key, qty=100, side="buy", price=10):
    return api.portfolio_transact(CODE, api.PortfolioTransact(
        request_id=f"{key:032x}", trans_type=side, price=price, shares=qty))


def statement(body, **kw):
    return api._portfolio_import_statement_sync(body.encode(), "statement.csv", **kw)


def test_save_import_and_clear_keep_full_baseline(db):
    save(200)
    assert trade(1)["shares"] == 300
    save(300)
    assert trade(2, price=12) == {"status": "ok", "shares": 400, "cost_price": 10.5}
    assert statement("证券代码,持仓数量,成本价\n600001,300,11")["status"] == "ok"
    assert trade(3, price=15)["cost_price"] == 12
    assert trade(3, price=15)["shares"] == 400
    assert trade(4, 400, "sell", 12)["shares"] == 0
    save(200, -3)
    assert trade(5, 200, price=9)["cost_price"] == 3
    assert trade(6, 500, "sell")["status"] == "error"
    assert trade(3, price=15)["shares"] == 400
    assert trade(3, price=14)["status"] == "error"
    assert len(api._read_sql("SELECT * FROM st_trade_flow")) == 5


def test_legacy_holding_and_partial_sell(db):
    save(300)
    with db.begin() as conn:
        conn.execute(text("DELETE FROM st_portfolio_trans_log"))
    assert trade(1, 200, "sell", 20)["cost_price"] == -10
    assert trade(2)["cost_price"] == 0


@pytest.mark.parametrize("target", ["st_portfolio_trans_log", "st_trade_flow", "st_user_portfolio", "sm_stock_snapshot"])
def test_rollback_and_retry(db, target):
    save(200)
    verb = "INSERT" if target in {"st_portfolio_trans_log", "st_trade_flow"} else "UPDATE"
    with db.begin() as conn:
        conn.exec_driver_sql(f"CREATE TRIGGER fail AFTER {verb} ON {target} BEGIN SELECT RAISE(ABORT,'stop'); END")
    assert trade(1)["status"] == "error"
    assert not api._read_sql("SELECT * FROM st_trade_flow")
    assert len(api._read_sql("SELECT * FROM st_portfolio_trans_log")) == 1
    assert api._read_sql("SELECT shares FROM st_user_portfolio")[0]["shares"] == 200
    with db.begin() as conn:
        conn.exec_driver_sql("DROP TRIGGER fail")
    assert trade(1)["shares"] == trade(1)["shares"] == 300
    assert len(api._read_sql("SELECT * FROM st_trade_flow")) == 1


HEADER = "证券代码,成交日期,成交时间,方向,成交数量,成交价格,合同编号\n"
FILL = "600001,20261012,09:52:01,买,100,10,A\n"


def test_split_and_overlapping_statement_counts(db):
    assert statement(HEADER + FILL)["imported"] == 1
    body = HEADER + FILL * 2 + FILL.replace("09:", "14:")
    assert statement(body, preview=True)["new_count"] == 2
    assert statement(body)["imported"] == 2
    assert statement(body)["imported"] == 0
    assert statement(body, preview=True)["new_count"] == 0
    assert trade(1)["shares"] == 400
    assert [r["trans_time"] for r in api._read_sql("SELECT * FROM st_trade_flow WHERE source='broker_import'")] == [
        "09:52:01", "09:52:01", "14:52:01"]


def test_no_fabricated_identity_or_quantity(db):
    for raw in (HEADER.replace("成交数量", "股份余额")+FILL, HEADER+FILL.replace("20261012", ""),
                HEADER+FILL.replace("20261012", "20260230"), HEADER+FILL.replace("09:52:01", "")):
        assert statement(raw)["status"] == "error"
    assert not api._read_sql("SELECT * FROM st_trade_flow")


def test_balance_reimport_does_not_override_newer_registration(db):
    raw = HEADER.replace("合同编号", "股份余额,成本价") + FILL.replace("A", "300,12")
    assert statement(raw)["reconciled_from_balance"] == 1
    assert trade(1)["shares"] == 400
    assert statement(raw)["imported"] == 0
    assert trade(2)["shares"] == 500
    historical = raw.replace("20261012", "20260101")
    assert statement(historical)["history_only"] == 1
    assert trade(3)["shares"] == 600


def test_old_same_day_balance_and_available_are_not_positions(db):
    header = HEADER.replace("合同编号", "股份余额,成本价")
    afternoon = FILL.replace("09:", "14:").replace("A", "300,12")
    morning = FILL.replace("A", "200,13")
    assert statement(header + afternoon)["reconciled_from_balance"] == 1
    assert statement(header + morning + afternoon)["history_only"] == 1
    assert statement("证券代码,可用余额,成本价\n600001,0,10")["status"] == "error"
    assert trade(1, price=12) == {"status": "ok", "cost_price": 12, "shares": 400}


def test_contradictory_fills_and_missing_cost_roll_back(db):
    assert statement(HEADER.replace("合同编号", "股份余额") + FILL.replace("A", "300"))["status"] == "error"
    assert not api._read_sql("SELECT * FROM st_trade_flow")
    assert statement(HEADER.replace("合同编号", "成交编号") + FILL)["imported"] == 1
    assert statement(HEADER + FILL)["status"] == "error"
    assert len(api._read_sql("SELECT * FROM st_trade_flow")) == 1


def test_day_snapshot_is_counted_once_and_remove_protects_open_position(db):
    for _ in range(2):
        assert api.portfolio_add(api.PortfolioAdd(stock_code=CODE, cost_price=10, shares=100,
                                                  is_today_buy=True))["status"] == "ok"
    assert api.portfolio_remove(CODE)["status"] == "error"
    assert trade(1)["shares"] == 200
    rows = api.portfolio_day_trades(api._read_sql("SELECT * FROM st_portfolio_trans_log ORDER BY id"))
    assert api._portfolio_today_trade_state(200, rows)["today_buy_shares"] == 200
    assert trade(2, 200, "sell")["shares"] == 0
    assert api.portfolio_remove(CODE)["status"] == "ok"
    assert not api._read_sql("SELECT * FROM st_user_portfolio")


def test_same_day_manual_snapshot_protects_against_historical_import(db):
    save(300)
    raw = HEADER + FILL.replace("20261012", date.today().isoformat()).replace("09:52:01", "00:00:01")
    assert statement(raw)["history_only"] == 1
    assert trade(1)["shares"] == 400


def test_same_second_as_snapshot_requires_reconciliation(db):
    save(300)
    with db.begin() as conn:
        conn.exec_driver_sql("UPDATE st_portfolio_trans_log SET created_at='2026-10-12 09:52:01'")
    result = statement(HEADER + FILL)
    assert result["status"] == "error" and "同一秒" in result["error"]
    assert not api._read_sql("SELECT * FROM st_trade_flow")
    assert trade(1)["shares"] == 400


def test_newer_verified_balance_supersedes_older_snapshot_tie(db):
    save(300)
    with db.begin() as conn:
        conn.exec_driver_sql("UPDATE st_portfolio_trans_log SET created_at='2026-10-12 09:52:01'")
    body = HEADER.replace("合同编号", "股份余额") + FILL.replace("09:", "14:").replace("A", "400")
    assert statement(body)["imported"] == 1
    assert statement(HEADER + FILL)["history_only"] == 1
    assert trade(1)["shares"] == 500
