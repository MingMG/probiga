# -*- coding: utf-8 -*-
"""Pure portfolio calculations shared by API handlers and tests."""

import math

PORTFOLIO_COMMISSION_RATE = 0.00025
PORTFOLIO_MIN_COMMISSION = 5.0
PORTFOLIO_STAMP_DUTY_RATE = 0.0005
PORTFOLIO_TRANSFER_FEE_RATE = 0.00001


def portfolio_should_preserve_existing_position(
    existing_row: dict | None,
    *,
    requested_cost: float,
    requested_shares: int,
    watchlist_only: bool,
) -> bool:
    """Never let a watchlist-only add silently erase an open position.

    Clearing an open position must go through a recorded sell transaction.  A
    duplicate "add to watchlist" request commonly carries zero cost/shares and
    therefore cannot be interpreted as a sell.
    """
    if not existing_row:
        return False
    current_shares = max(0, int(existing_row.get("shares") or 0))
    if watchlist_only:
        return True
    return bool(
        current_shares > 0
        and float(requested_cost or 0) <= 0
        and int(requested_shares or 0) <= 0
    )


def portfolio_day_trades(rows):
    """A same-day opening snapshot replaces earlier opening estimates."""
    for i in range(len(rows) - 1, -1, -1):
        if rows[i].get("source") == "position_add":
            return rows[i:]
    return rows


def portfolio_cost_profit(shares: int, cur_price: float, cost_price: float) -> float | None:
    """持仓盈亏：(现价 - 成本价) × 股数。成本价会随加减仓摊薄。"""
    sh = int(shares or 0)
    pr = float(cur_price or 0)
    if sh <= 0 or pr <= 0 or cost_price is None:
        return None
    cp = float(cost_price or 0)
    return round(sh * (pr - cp), 2)


def portfolio_trade_fee(trans_type: str, price: float, shares: int) -> float:
    amount = max(float(price or 0), 0) * max(int(shares or 0), 0)
    if amount <= 0:
        return 0.0

    commission = max(amount * PORTFOLIO_COMMISSION_RATE, PORTFOLIO_MIN_COMMISSION)
    transfer_fee = amount * PORTFOLIO_TRANSFER_FEE_RATE
    stamp_duty = amount * PORTFOLIO_STAMP_DUTY_RATE if str(trans_type or "").lower() == "sell" else 0.0
    return commission + transfer_fee + stamp_duty


def portfolio_calc_next_position(
    trans_type: str,
    old_cost: float,
    old_shares: int,
    price: float,
    shares: int,
) -> dict:
    t = str(trans_type or "").strip().lower()
    old_sh = max(0, int(old_shares or 0))
    qty = int(shares or 0)
    px = float(price or 0)
    if t not in ("buy", "sell"):
        return {"status": "error", "error": "交易类型无效"}
    if not math.isfinite(px) or px <= 0 or qty <= 0:
        return {"status": "error", "error": "请输入有效价格和股数"}
    if t == "sell" and old_sh <= 0:
        return {"status": "error", "error": "当前无持仓，不能卖出"}
    if t == "sell" and qty > old_sh:
        return {"status": "error", "error": f"减仓数量超出持仓，当前最多可登记 {old_sh} 股", "available_shares": old_sh}
    trade_shares = qty
    new_shares = (old_sh - trade_shares) if t == "sell" else (old_sh + trade_shares)
    return {
        "status": "ok",
        "trans_type": t,
        "trade_shares": trade_shares,
        "new_shares": new_shares,
    }


def portfolio_recalc_cost_from_history(
    stock_code: str,
    read_sql_fn,
) -> dict:
    """从交易流水表全量重算成本价（东财算法，忽略手续费）。

    成本价 = (累计买入总额 - 累计卖出总额) / 当前持仓
    当前持仓 = 累计买入股数 - 累计卖出股数

    read_sql_fn: callable(sql, params) -> list[dict]
    """
    rows = read_sql_fn(
        "SELECT trans_type, price, shares, source FROM st_portfolio_trans_log "
        "WHERE stock_code = :c ORDER BY created_at, id",
        {"c": stock_code},
    )
    # ``initial`` and ``position_add`` rows are authoritative position
    # snapshots.  A stock can be cleared and added again many times; carrying
    # transactions from an older cycle into the new position inflates shares
    # and can make a reduction appear to fail.  Start from the newest snapshot
    # while retaining the legacy all-history behaviour for rows that predate
    # the source column.
    reset_index = None
    for index, row in enumerate(rows):
        if str(row.get("source") or "").strip().lower() in {"initial", "position_add", "broker_balance"}:
            reset_index = index
    if reset_index is not None:
        rows = rows[reset_index:]
    total_buy_amount = 0.0
    total_sell_amount = 0.0
    total_buy_shares = 0
    total_sell_shares = 0
    for r in rows:
        tt = str(r.get("trans_type") or "").strip().lower()
        px = float(r.get("price") or 0)
        sh = int(r.get("shares") or 0)
        if tt == "buy":
            total_buy_amount += px * sh
            total_buy_shares += sh
        elif tt == "sell":
            total_sell_amount += px * sh
            total_sell_shares += sh

    current_shares = total_buy_shares - total_sell_shares
    if current_shares <= 0:
        return {
            "status": "ok",
            "new_shares": max(current_shares, 0),
            "new_cost": 0.0,
            "total_buy_amount": round(total_buy_amount, 2),
            "total_sell_amount": round(total_sell_amount, 2),
        }

    cost_price = (total_buy_amount - total_sell_amount) / current_shares
    return {
        "status": "ok",
        "new_shares": current_shares,
        "new_cost": round(cost_price, 4),
        "total_buy_amount": round(total_buy_amount, 2),
        "total_sell_amount": round(total_sell_amount, 2),
    }
