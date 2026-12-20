"""Unit tests for Guojin QMT semi-auto live broker triple-lock risk gate."""

from server.engine.gj_live_broker import evaluate_order_risk_gate


def test_risk_gate_blocks_when_switch_off():
    ok, reasons = evaluate_order_risk_gate(
        live_switch_enabled=False,
        stock_code="002368",
        side="BUY",
        quantity=100,
        limit_price=14.32,
        max_single_order_yuan=20000,
        max_daily_buy_yuan=50000,
        today_buy_yuan=0,
        max_daily_loss_pct=2.0,
        current_drawdown_pct=0.0,
        has_recent_duplicate=False,
    )
    assert not ok
    assert any("总开关未开启" in r for r in reasons)


def test_risk_gate_enforces_lot_size_caps_and_circuit_breaker():
    ok_lot, r_lot = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=150, limit_price=10.0,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=0,
        max_daily_loss_pct=2.0, current_drawdown_pct=0.0, has_recent_duplicate=False,
    )
    assert not ok_lot and any("100 股" in r for r in r_lot)

    ok_cap, r_cap = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=3000, limit_price=10.0,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=0,
        max_daily_loss_pct=2.0, current_drawdown_pct=0.0, has_recent_duplicate=False,
    )
    assert not ok_cap and any("单笔上限" in r for r in r_cap)

    ok_dd_buy, r_dd = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=100, limit_price=10.0,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=0,
        max_daily_loss_pct=2.0, current_drawdown_pct=2.5, has_recent_duplicate=False,
    )
    assert not ok_dd_buy and any("熔断" in r for r in r_dd)

    # Circuit breaker still permits SELL to cut losses!
    ok_dd_sell, _ = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="SELL", quantity=100, limit_price=10.0,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=0,
        max_daily_loss_pct=2.0, current_drawdown_pct=2.5, has_recent_duplicate=False,
    )
    assert ok_dd_sell


def test_risk_gate_passes_valid_buy_and_blocks_duplicate():
    ok, reasons = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=500, limit_price=14.32,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=10000,
        max_daily_loss_pct=2.0, current_drawdown_pct=0.5, has_recent_duplicate=False,
    )
    assert ok and reasons == []

    ok_dup, r_dup = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=500, limit_price=14.32,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=10000,
        max_daily_loss_pct=2.0, current_drawdown_pct=0.5, has_recent_duplicate=True,
    )
    assert not ok_dup and any("重复下单" in r for r in r_dup)


def test_match_stock_ai_themes_by_code_and_keyword():
    from server.engine.solo_cockpit import _match_stock_ai_themes

    themes = [
        {"name": "AI海外链、算力与光通信", "rank_tier": "S", "score": 91, "stock_codes": {"300308"}, "keywords": ["算力", "光通信"]},
        {"name": "消费、文旅与服务业", "rank_tier": "A", "score": 87, "stock_codes": set(), "keywords": ["消费", "社会服务", "餐饮"]},
    ]
    m1 = _match_stock_ai_themes("300308", "中际旭创", "通信", themes)
    assert len(m1) == 1 and m1[0]["rank_tier"] == "S"

    m2 = _match_stock_ai_themes("000721", "西安饮食", "社会服务", themes)
    assert len(m2) == 1 and m2[0]["name"] == "消费、文旅与服务业"

    m3 = _match_stock_ai_themes("600000", "浦发银行", "银行", themes)
    assert m3 == []
