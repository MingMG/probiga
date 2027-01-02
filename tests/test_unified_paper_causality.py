"""Synthetic exchange sessions exercise the real SQL reader and the paper ledger in SQLite."""
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, inspect, text

from server.common.qmt_index_minute_grid import CORE_GRID
from server.engine import solo_risk_guard as guard
from server.engine.verified_strategy import SELECTION_RULE_VERSION, VERIFIED_STRATEGY_VERSION

CAPS = {"effective_position_cap_pct": 100, "effective_single_cap_pct": 50}
DAY = "2026-12-22"
NEXT = "2026-12-23"


def seed_paper_minutes(engine, sessions):
    """Install complete, deterministic test bars. Each value is (pre_close, [09:31, 09:32, ..., close])."""
    with engine.begin() as conn:
        columns = {c["name"] for c in inspect(conn).get_columns("sm_stock_kline")}
        for col, spec in {"pre_close": "REAL", "data_source": "TEXT DEFAULT 'qmt_datadir'",
                          "quality_status": "TEXT DEFAULT 'VERIFIED'", "permission_status": "TEXT DEFAULT 'SUPPORTED'"}.items():
            if col not in columns:
                conn.execute(text(f"ALTER TABLE sm_stock_kline ADD COLUMN {col} {spec}"))
        conn.execute(text("UPDATE sm_stock_kline SET quality_status='VERIFIED' WHERE quality_status='VALIDATED'"))
        conn.execute(text("""CREATE TABLE IF NOT EXISTS sm_stock_minute (
            stock_code TEXT, trade_date TEXT, trade_time TEXT, source_time TEXT,
            price REAL, volume REAL, amount REAL, data_source TEXT, quality_status TEXT, permission_status TEXT)"""))
        conn.execute(text("CREATE TABLE IF NOT EXISTS si_trade_calendar(trade_date TEXT PRIMARY KEY,trade_status INT)"))
        conn.execute(text("""CREATE TABLE IF NOT EXISTS qmt_datadir_import_partition (
            dataset TEXT, trade_date TEXT, source_root TEXT, status TEXT, code_count INT, row_count INT,
            content_sha256 TEXT, run_id TEXT, started_at TEXT, finished_at TEXT, detail_json TEXT)"""))
        for (code, day), (previous, prices) in sessions.items():
            conn.execute(text("INSERT OR IGNORE INTO si_trade_calendar(trade_date,trade_status) VALUES (:day,1)"), {"day": day})
            values = {"code": code, "day": day, "pre": previous, "op": prices[0], "hi": max(prices),
                      "lo": min(prices), "cl": prices[-1]}
            if not conn.execute(text("SELECT 1 FROM sm_stock_kline WHERE stock_code=:code AND trade_date=:day"), values).first():
                conn.execute(text("""INSERT INTO sm_stock_kline
                    (stock_code, trade_date, k_type, adjust_type, open, high, low, close, volume, change_pct, quality_status)
                    VALUES (:code,:day,1,0,:op,:hi,:lo,:cl,200000,(:cl/:pre-1)*100,'VERIFIED')"""), values)
            conn.execute(text("UPDATE sm_stock_kline SET pre_close=:pre WHERE stock_code=:code AND trade_date=:day"), values)
            rows = [{"c": code, "d": day, "ts": day + " " + stamp,
                     "p": prices[min(max(i - 1, 0), len(prices) - 1)]} for i, stamp in enumerate(CORE_GRID)]
            conn.execute(text("""INSERT INTO sm_stock_minute VALUES
                (:c,:d,:ts,:ts,:p,1000,100000*:p,'qmt_datadir','VERIFIED','SUPPORTED')"""), rows)


def freeze_paper(engine, *, market_truth, action_pool, effective_caps, mode="auction", time="09:26:20"):
    assert mode == "auction"
    day = action_pool["execution_date"]
    action_pool = dict(action_pool)
    action_pool.setdefault("trade_date", market_truth["trade_date"])
    action_pool.setdefault("selection_rule_version", SELECTION_RULE_VERSION)
    action_pool.setdefault("stage", "AUCTION_CONFIRMED")
    action_pool.setdefault("auction_confirmed_at", f"{day} 09:26:10")
    with patch.object(guard, "_now_shanghai_str", return_value=f"{day} {time}"):
        return guard.sync_unified_paper_ledger(engine, market_truth=market_truth, action_pool=action_pool,
                                               effective_caps=effective_caps, mode=mode)


def review(engine, day):
    with patch.object(guard, "_now_shanghai_str", return_value=f"{day} 18:15:00"):
        return guard.sync_unified_paper_ledger(engine, market_truth={"trade_date": day},
                                               action_pool={"flat_items": []}, effective_caps=CAPS)


def auction(engine, code="600001", *, day=DAY, prev="2026-12-21", price=10, time="09:26:20", caps=CAPS):
    item = {"stock_code": code, "auction_status": "EXECUTABLE", "auction_open": price,
            "strategy_key": "domestic_mainline", "wallet": "main", "stock_name": "主线"}
    pool = {"verified_strategy_version": VERIFIED_STRATEGY_VERSION, "flat_items": [item],
            "decision": {"status": "TRADE"}, "execution_date": day, "trade_date": prev}
    return freeze_paper(engine, market_truth={"trade_date": prev}, action_pool=pool, effective_caps=caps, time=time)


@pytest.fixture
def book():
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("""CREATE TABLE st_strategy_center_config (
             strategy_key TEXT PRIMARY KEY,enabled INT,base_weight REAL,config_json TEXT,
             version INT,updated_by TEXT,updated_at TEXT)"""))
        conn.execute(text("""CREATE TABLE sm_stock_kline (
             stock_code TEXT,trade_date TEXT,k_type INT,adjust_type INT,open REAL,high REAL,low REAL,
             close REAL,volume REAL,change_pct REAL)"""))
    yield engine
    engine.dispose()


def test_buy_exclusion_precedes_slot_and_shadow_limits(book):
    from server.engine import arena_evolution as arena
    from server.engine.gj_live_broker import _kv_get

    codes = ["688001", "600001", "300001", "600002", "600003"]
    rows = [dict(stock_code=code, industry=code, wallet="main", auction_status="EXECUTABLE",
                 auction_open=10) for code in codes]
    pool = dict(flat_items=rows, decision={"status": "TRADE"}, execution_date=DAY)
    frozen = freeze_paper(book, market_truth={"trade_date": "2026-12-21"}, action_pool=pool,
                          effective_caps=CAPS)
    assert [o["stock_code"] for o in frozen["pending_orders"]] == codes[1:3]
    for key, spec in arena.CHALLENGER_SPECS.items():
        ledger = arena._default_book(key)
        assert arena._freeze_entries(ledger, rows, DAY + " 09:26:20", spec)
        assert [o["stock_code"] for o in ledger["pending_orders"]] == codes[1:1 + spec["slots"]]
    guard.record_shadow_snapshot(book, dict(trade_date=DAY, playbooks=dict(dragons=rows, pullbacks=rows)))
    with book.connect() as conn:
        shadow = _kv_get(conn, guard.KEY_SHADOW_LEDGER, [])
    assert len(shadow) == 6 and {r["stock_code"] for r in shadow} == set(codes[1:4])


def test_legacy_restricted_entry_archived_without_blocking_exits():
    from server.engine import arena_evolution as arena
    spec = arena.CHALLENGER_SPECS["challenger_fast_t2"]
    order = dict(stock_code="688001", shares=200, signal_at=DAY + " 09:26:20")
    ledger = dict(cash=1000, pending_orders=[order], closed_trades=[])
    guard._reject_restricted_buys(ledger)
    assert not ledger["pending_orders"] and ledger["unfilled_orders"] == [dict(order, reason="BUY_NOT_PERMITTED")]
    assert guard._paper_buy(ledger, order, {}, DAY) == "BUY_NOT_PERMITTED"
    assert arena._settle_entry(ledger, order, {}, DAY, spec) == "BUY_NOT_PERMITTED"
    assert ledger["cash"] == 1000
    bar = dict(limit_up=12., limit_down=8., suspended=False, minutes=[("09:31", 10., 10_000)])
    position = dict(order, entry_date=DAY, entry_price=10., cost_amount=2000.,
                    pending_exit=dict(signal_at=DAY + " 15:00:00", shares=200, reason="stop"))
    assert arena._position_day(ledger, dict(position), bar, NEXT, spec)
    assert guard._paper_sell(ledger, position, bar, NEXT + " 09:31:00", 10., 10_000)
    assert len(ledger["closed_trades"]) == 2


@pytest.mark.parametrize("timestamp", [None, "", DAY + " 09:25:59", DAY + " 09:26:21",
                                       DAY + " 09:26:1x", "2026-12-21 09:26:00"])
def test_no_unconfirmed_auction_fill_or_defense_day(book, timestamp):
    pool = {"stage": "AUCTION_CONFIRMED", "trade_date": "2026-12-21", "execution_date": DAY,
            "flat_items": [{"stock_code": "600001", "auction_status": "EXECUTABLE", "auction_open": 10}]}
    if timestamp is not None:
        pool["auction_confirmed_at"] = timestamp
    with patch.object(guard, "_now_shanghai_str", return_value=DAY + " 09:26:20"):
        snap = guard.sync_unified_paper_ledger(book, market_truth={"trade_date": "2026-12-21"},
                                               action_pool=pool, effective_caps=CAPS, mode="auction")
    assert not snap["pending_orders"] and not snap["last_auction_date"]
    settled = review(book, DAY)
    assert settled["auction_evidence"]["status"] == "BLOCKED"
    assert not settled["verified_validation_days"] and not settled["cash_defense_days"]
    assert not auction(book)["pending_orders"]


def test_auction_is_frozen_once_and_post_signal_minute_pays_all_costs(book):
    assert not auction(book, time="09:31:00")["pending_orders"]
    first = auction(book)
    assert not first["open_positions"] and first["cash"] == 50000 and not first["equity_curve"]
    assert first["pending_orders"] == auction(book, price=8)["pending_orders"]
    assert first["pending_orders"][0]["shares"] == 2400
    assert first["pending_orders"][0]["auction_confirmed_at"] == DAY + " 09:26:10"
    assert first["auction_frozen_at"] == DAY + " 09:26:20"
    seed_paper_minutes(book, {("600001", DAY): (10, [10.10, 9.45, 10]), ("600001", NEXT): (10, [9.33, 10])})
    settled = review(book, DAY)
    position = settled["open_positions"][0]
    assert position["entry_at"] == DAY + " 09:31:00" and position["entry_price"] == 10.10
    assert position["entry_volume_shares"] == 100000
    assert position["entry_fee"] == round(2400 * 10.10 * .00531, 2)
    assert position["pending_exit"]["signal_at"] == DAY + " 09:32:00"
    assert settled["intraday_max_drawdown_pct"] > settled["max_drawdown_pct"]
    assert settled["intraday_drawdown_at"] == DAY + " 09:32:00"
    assert settled == review(book, DAY)
    final = review(book, NEXT)
    trade = final["recent_closed_trades"][0]
    assert trade["exit_at"] == NEXT + " 09:31:00" and trade["exit_price"] == 9.33
    assert trade["exit_fee"] == round(2400 * 9.33 * .00581, 2)
    assert final["cash"] == round(50000 + trade["pnl_yuan"], 2)
    assert review(book, DAY) == final


@pytest.mark.parametrize("price,lots,reason", [
    (11, 1000, "LIMIT_UP"), (10, 100, "INSUFFICIENT_VOLUME"), (10.50, 1000, "BUDGET_EXCEEDED"),
])
def test_buy_rejections_never_fallback_to_auction_or_later_favorable_price(book, price, lots, reason):
    auction(book)
    seed_paper_minutes(book, {("600001", DAY): (10, [price, 10])})
    with book.begin() as conn:
        conn.execute(text("UPDATE sm_stock_minute SET volume=:v WHERE trade_time LIKE '%09:31:00'"), {"v": lots})
    settled = review(book, DAY)
    assert settled["cash"] == 50000 and not settled["open_positions"]
    assert settled["unfilled_orders"][0]["reason"] == reason


def test_partial_minute_coverage_blocks_and_resumes_once(book):
    frozen = auction(book)
    seed_paper_minutes(book, {("600001", DAY): (10, [10.1, 10.1])})
    with book.begin() as conn:
        conn.execute(text("UPDATE sm_stock_minute SET quality_status='BAD' WHERE trade_time LIKE '%09:31:00'"))
    blocked = review(book, DAY)
    assert blocked["review_status"] == "BLOCKED" and blocked["missing_quotes"] == ["600001"]
    assert blocked["pending_orders"] == frozen["pending_orders"] and not blocked["last_review_date"]
    with book.begin() as conn:
        conn.execute(text("UPDATE sm_stock_minute SET quality_status='VERIFIED'"))
    settled = review(book, DAY)
    assert settled["review_status"] == "COMPLETE" and settled["open_positions_count"] == 1
    assert not settled["pending_orders"] and review(book, DAY) == settled


def test_cannot_spend_cash_freed_after_open_and_stop_fills_after_trigger(book):
    caps = {"effective_position_cap_pct": 50, "effective_single_cap_pct": 50}
    auction(book, caps=caps)
    seed_paper_minutes(book, {("600001", DAY): (10, [10]), ("600001", NEXT): (10, [9.45, 9, 9.2, 10])})
    review(book, DAY)
    assert not auction(book, "600002", day=NEXT, prev=DAY, caps=caps)["pending_orders"]
    result = review(book, NEXT)
    trade = result["recent_closed_trades"][0]
    assert trade["exit_signal_at"] == NEXT + " 09:31:00"
    assert trade["exit_at"] == NEXT + " 09:33:00" and trade["exit_price"] == 9.2
    assert not result["open_positions"]


def test_resume_missed_review_in_order_including_locked_down(book):
    auction(book)
    seed_paper_minutes(book, {
        ("600001", DAY): (10, [10]),
        ("600001", NEXT): (10, [9.48, 9.30, 10.2]),
        ("600001", "2026-12-24"): (10.2, [10.30]),
    })
    result = review(book, "2026-12-24")
    assert not result["open_positions"]
    assert [p["trade_date"] for p in result["equity_curve"]] == [DAY, NEXT, "2026-12-24"]
    assert result["recent_closed_trades"][0]["exit_at"] == NEXT + " 09:32:00"
    assert result["recent_closed_trades"][0]["exit_price"] == 9.30


def test_fully_locked_stop_carries_and_discontinuous_reference_blocks(book):
    auction(book)
    seed_paper_minutes(book, {
        ("600001", DAY): (10, [10]),
        ("600001", NEXT): (10, [9]),
        ("600001", "2026-12-24"): (8.5, [8.7]),
    })
    review(book, DAY)
    held = review(book, NEXT)
    assert held["open_positions"][0]["pending_exit"]["last_rejection"] == "LIMIT_DOWN"
    bad = review(book, "2026-12-24")
    assert bad["blocked_reason"] == "UNVERIFIED_CORPORATE_ACTION"
    assert bad["last_review_date"] == NEXT and bad["cash"] == held["cash"]
    with book.begin() as conn:
        conn.execute(text("UPDATE sm_stock_kline SET pre_close=9 WHERE trade_date='2026-12-24'"))
    trade = review(book, "2026-12-24")["recent_closed_trades"][0]
    assert trade["exit_at"] == "2026-12-24 09:31:00" and trade["exit_price"] == 8.7


def test_shadow_snapshot_cannot_claim_signal_price_or_double_count_closed_trade(book):
    auction(book)
    seed_paper_minutes(book, {
        ("600001", DAY): (10, [10.1]), ("600001", NEXT): (10.1, [9.45, 9.55]),
    })
    item = {"stock_code": "600001", "stock_name": "主线", "close": 9.7, "auction_open": 10}
    with patch.object(guard, "_now_shanghai_str", return_value=DAY + " 09:26:30"):
        guard.record_shadow_snapshot(book, {"trade_date": "2026-12-21", "playbooks": {
            "dragons": [item, {**item, "stock_code": "600002"}], "pullbacks": [item]}})
    review(book, DAY)
    with book.connect() as conn:
        before = guard.get_shadow_and_deviation_summary(conn, DAY, {"600001"})
    assert before["settled_count"] == 0 and before["avg_ret_pct"] is None
    final = review(book, NEXT)
    with book.connect() as conn:
        after = guard.get_shadow_and_deviation_summary(conn, NEXT, {"600001"})
    assert after["settled_count"] == 1 and after["avg_ret_pct"] == final["recent_closed_trades"][0]["net_ret_pct"]
    assert {r["entry_px"] for r in after["recent"]} == {10.1, None}
