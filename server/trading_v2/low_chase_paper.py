# -*- coding: utf-8 -*-
"""Paper-only V2 order staging and exit management for validated ``low_chase_coil_flow``.

Connects ProBigA's 2026 OOS-positive ``low_chase_coil_flow`` strategy
(``PUBLISHED`` in ``st_screener_candidate_pool``) directly into the isolated
``paper-main-v2`` simulated account:
- Strict paper-only guard (``real_trading_enabled == 0``; zero real orders).
- Never stages ``BACKTEST_WATCH`` / OOS-failed strategies.
- Respects same-day ``tactical_review`` vetoes (pre-empted sector, risk notice,
  negative 5d flow, MA60 rejection) when available.
- Idempotent by deterministic ``idempotency_key`` so re-runs never duplicate orders.
- Enforces A-share T+1, -6% hard stop loss, and 5-trading-day time exit matching
  ``LOW_CHASE_COIL_SPEC``.
"""
from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal, ROUND_DOWN
import hashlib
import json
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from server.engine.short_term_strategies import (
    BACKTEST_AUDITS_2026,
    LOW_CHASE_COIL_SPEC,
)
from server.trading_v2.config import canonical_json_hash
from server.trading_v2.domain import OrderSide, adverse_price, decimal_value
from server.trading_v2.oms import order_idempotency_key

PAPER_ACCOUNT_ID = "paper-main-v2"
LOW_CHASE_STRATEGY_KEY = LOW_CHASE_COIL_SPEC.strategy_key
LOW_CHASE_STRATEGY_VERSION = f"{LOW_CHASE_STRATEGY_KEY}:v{LOW_CHASE_COIL_SPEC.version}"
LOW_CHASE_BUY_REASON_CODE = "LOW_CHASE_COIL_PAPER_TRIAL"
LOW_CHASE_EXIT_REASON_CODE = "LOW_CHASE_COIL_PAPER_EXIT"
_ACTIVE_STATUSES = ("RISK_APPROVED", "QUEUED", "PARTIALLY_FILLED")


def _to_date(value: date | str) -> date:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    return date.fromisoformat(str(value)[:10])


def _next_trade_day(conn: Connection, signal_date: date) -> date | None:
    val = conn.execute(
        text(
            "SELECT MIN(trade_date) FROM si_trade_calendar "
            "WHERE trade_status = 1 AND trade_date > :d"
        ),
        {"d": signal_date},
    ).scalar()
    if val is None:
        return None
    return _to_date(val)


def _load_review_vetting_order(
    conn: Connection, signal_date: date
) -> tuple[list[str], set[str]]:
    """Return (preferred_codes, vetoed_codes) from same-day tactical_review if present."""
    try:
        row = conn.execute(
            text(
                "SELECT factor_validation_json FROM st_quant_review_digest "
                "WHERE review_date = :d AND adjust_type = 0 LIMIT 1"
            ),
            {"d": signal_date},
        ).mappings().first()
    except Exception:
        return [], set()
    if not row or not row.get("factor_validation_json"):
        return [], set()
    try:
        fv = (
            json.loads(row["factor_validation_json"])
            if isinstance(row["factor_validation_json"], str)
            else dict(row["factor_validation_json"])
        )
        tr = fv.get("tactical_review") if isinstance(fv, dict) else None
        vet = tr.get("strategy_vetting") if isinstance(tr, dict) else None
        if not isinstance(vet, dict):
            return [], set()
        preferred = [
            str(x.get("stock_code") or "").strip().zfill(6)
            for group in ("approved_executable", "watch_only_overflow")
            for x in (vet.get(group) or [])
            if isinstance(x, dict) and str(x.get("stock_code") or "").strip()
        ]
        vetoed = {
            str(x.get("stock_code") or "").strip().zfill(6)
            for x in (vet.get("vetoed_by_review") or [])
            if isinstance(x, dict) and str(x.get("stock_code") or "").strip()
        }
        return preferred, vetoed
    except Exception:
        return [], set()


def _instrument_rule_for_paper(
    conn: Connection,
    *,
    stock_code: str,
    trade_date: date,
    rule_version: str,
    fee_profile_version: str,
) -> dict[str, Any] | None:
    row = conn.execute(
        text(
            "SELECT * FROM st_instrument_rule_v2 "
            "WHERE stock_code = :code "
            "  AND effective_from <= :d "
            "  AND (effective_to IS NULL OR effective_to >= :d) "
            "  AND rule_version = :rv "
            "ORDER BY effective_from DESC LIMIT 1"
        ),
        {"code": stock_code, "d": trade_date, "rv": rule_version},
    ).mappings().first()
    if not row:
        return None
    if not bool(row.get("permission_confirmed")) or bool(row.get("suspended")):
        return None
    if str(row.get("fee_profile_version") or "") != fee_profile_version:
        return None
    return dict(row)


def stage_low_chase_paper_buy_orders(
    engine: Engine,
    *,
    signal_date: date | str,
    account_id: str = PAPER_ACCOUNT_ID,
    max_daily_new: int = 2,
    max_open_lots: int = 4,
    single_weight: Decimal = Decimal("0.10"),
    now: datetime | None = None,
) -> dict[str, Any]:
    """Stage next-session idempotent paper BUY orders for validated ``low_chase_coil_flow`` hits."""
    sig_date = _to_date(signal_date)
    now = now or datetime.now()
    audit = BACKTEST_AUDITS_2026.get(LOW_CHASE_STRATEGY_KEY) or {}
    if not LOW_CHASE_COIL_SPEC.live_eligible or float(audit.get("oos_net_return_pct") or 0.0) <= 0.0:
        return {"status": "blocked", "reason": "STRATEGY_NOT_OOS_ELIGIBLE", "staged_count": 0}

    with engine.begin() as conn:
        account_row = conn.execute(
            text(
                "SELECT * FROM st_trade_account_v2 WHERE account_id = :aid"
            ),
            {"aid": account_id},
        ).mappings().first()
        if not account_row:
            return {"status": "skipped", "reason": "ACCOUNT_NOT_FOUND", "staged_count": 0}
        account = dict(account_row)
        if str(account.get("status") or "") != "ACTIVE":
            return {"status": "skipped", "reason": "ACCOUNT_NOT_ACTIVE", "staged_count": 0}
        if bool(account.get("real_trading_enabled")):
            raise RuntimeError("low_chase paper staging refuses accounts with real_trading_enabled=1")

        next_day = _next_trade_day(conn, sig_date)
        if next_day is None:
            return {"status": "skipped", "reason": "NO_NEXT_TRADE_DAY", "staged_count": 0}
        expires_at = datetime.combine(next_day, time(14, 45))
        if now >= expires_at:
            return {
                "status": "skipped",
                "reason": "EXECUTION_WINDOW_EXPIRED",
                "signal_date": sig_date.isoformat(),
                "execution_date": next_day.isoformat(),
                "staged_count": 0,
            }

        # Strictly read ONLY PUBLISHED low_chase_coil_flow rows (NEVER BACKTEST_WATCH!)
        pool_rows = conn.execute(
            text(
                "SELECT stock_code, stock_name, score, reason, payload_json "
                "FROM st_screener_candidate_pool "
                "WHERE as_of_date = :d AND source = :src AND status = 'PUBLISHED' "
                "ORDER BY score DESC, stock_code ASC"
            ),
            {"d": sig_date, "src": LOW_CHASE_STRATEGY_KEY},
        ).mappings().all()
        if not pool_rows:
            return {
                "status": "empty",
                "signal_date": sig_date.isoformat(),
                "execution_date": next_day.isoformat(),
                "staged_count": 0,
            }

        preferred_codes, vetoed_codes = _load_review_vetting_order(conn, sig_date)
        pref_rank = {code: idx for idx, code in enumerate(preferred_codes)}

        candidates: list[dict[str, Any]] = []
        for r in pool_rows:
            code = str(r.get("stock_code") or "").strip().zfill(6)
            if not code or code in vetoed_codes:
                continue
            payload = {}
            if r.get("payload_json"):
                try:
                    payload = json.loads(str(r["payload_json"]))
                except Exception:
                    payload = {}
            close_px = decimal_value(payload.get("close_price") or 0)
            if close_px <= 0:
                krow = conn.execute(
                    text(
                        "SELECT close FROM sm_stock_kline "
                        "WHERE stock_code = :c AND trade_date = :d AND k_type = 1 AND adjust_type = 0 LIMIT 1"
                    ),
                    {"c": code, "d": sig_date},
                ).scalar()
                close_px = decimal_value(krow or 0)
            if close_px <= 0:
                continue
            candidates.append(
                {
                    "stock_code": code,
                    "stock_name": str(r.get("stock_name") or code),
                    "score": float(r.get("score") or 0.0),
                    "reason": str(r.get("reason") or ""),
                    "close_price": close_px,
                    "pref_rank": pref_rank.get(code, 999),
                }
            )
        candidates.sort(key=lambda x: (x["pref_rank"], -x["score"], x["stock_code"]))

        # Inspect current open lots & active BUY orders for capacity and de-duplication
        open_lots = conn.execute(
            text(
                "SELECT stock_code, remaining_quantity, cost_price "
                "FROM st_position_lot_v2 "
                "WHERE account_id = :aid AND remaining_quantity > 0"
            ),
            {"aid": account_id},
        ).mappings().all()
        held_codes = {str(x["stock_code"]).strip().zfill(6) for x in open_lots}
        open_lot_count = len(open_lots)
        held_value = sum(
            (decimal_value(x["cost_price"]) * int(x["remaining_quantity"]) for x in open_lots),
            Decimal("0"),
        )

        active_buys = conn.execute(
            text(
                "SELECT stock_code, quantity, limit_price "
                "FROM st_order_v2 "
                "WHERE account_id = :aid AND side = 'BUY' "
                "  AND status IN ('RISK_APPROVED', 'QUEUED', 'PARTIALLY_FILLED') "
                "  AND expires_at > :now"
            ),
            {"aid": account_id, "now": now},
        ).mappings().all()
        pending_buy_codes = {str(x["stock_code"]).strip().zfill(6) for x in active_buys}
        reserved_cash = sum(
            (decimal_value(x["limit_price"]) * int(x["quantity"]) for x in active_buys),
            Decimal("0"),
        )

        cash_balance = decimal_value(account.get("cash_balance") or 0)
        available_cash = max(Decimal("0"), cash_balance - reserved_cash)
        equity = max(cash_balance + held_value, decimal_value(account.get("initial_cash") or 200000))
        fee_ver = str(account.get("fee_profile_version") or "")
        rule_ver = str(account.get("instrument_rule_version") or "")
        earliest_at = datetime.combine(next_day, time(9, 31))
        run_uid = hashlib.sha256(
            f"{LOW_CHASE_BUY_REASON_CODE}|{account_id}|{sig_date.isoformat()}".encode("utf-8")
        ).hexdigest()[:32]

        already_staged_for_signal = int(
            conn.execute(
                text(
                    "SELECT COUNT(*) FROM st_trade_intent_v2 "
                    "WHERE account_id = :aid AND decision_run_uid = :ru AND reason_code = :rc"
                ),
                {"aid": account_id, "ru": run_uid, "rc": LOW_CHASE_BUY_REASON_CODE},
            ).scalar()
            or 0
        )

        staged: list[dict[str, Any]] = []
        skipped_existing = 0
        daily_remaining = max(0, max_daily_new - already_staged_for_signal)
        slots_left = max(0, min(daily_remaining, max_open_lots - open_lot_count - len(active_buys)))

        for cand in candidates:
            if slots_left <= 0:
                break
            code = cand["stock_code"]
            if code in held_codes or code in pending_buy_codes:
                skipped_existing += 1
                continue

            intent_key = hashlib.sha256(
                f"{LOW_CHASE_BUY_REASON_CODE}|{account_id}|{sig_date.isoformat()}|{code}".encode("utf-8")
            ).hexdigest()
            exists = conn.execute(
                text("SELECT intent_id FROM st_trade_intent_v2 WHERE idempotency_key = :k LIMIT 1"),
                {"k": intent_key},
            ).scalar()
            if exists:
                skipped_existing += 1
                continue

            rule = _instrument_rule_for_paper(
                conn,
                stock_code=code,
                trade_date=next_day,
                rule_version=rule_ver,
                fee_profile_version=fee_ver,
            )
            if rule is None:
                continue

            tick = decimal_value(rule.get("tick_size") or "0.01")
            lot_size = max(100, int(rule.get("buy_lot_size") or 100))
            close_px = cand["close_price"]
            limit_price = adverse_price(
                close_px * Decimal(str(LOW_CHASE_COIL_SPEC.open_max_ratio)),
                tick,
                side=OrderSide.BUY,
            )
            initial_stop = adverse_price(
                close_px * (Decimal("1") - Decimal(str(LOW_CHASE_COIL_SPEC.stop_loss_pct)) / Decimal("100")),
                tick,
                side=OrderSide.SELL,
            )
            target_notional = min(equity * single_weight, available_cash)
            raw_lots = int(
                (target_notional / (limit_price * Decimal("1.005") * Decimal(lot_size))).to_integral_value(
                    rounding=ROUND_DOWN
                )
            )
            quantity = raw_lots * lot_size
            if quantity < lot_size:
                continue

            order_notional = (limit_price * Decimal(quantity)).quantize(Decimal("0.01"))
            post_cash = max(Decimal("0.00"), (available_cash - order_notional).quantize(Decimal("0.01")))
            post_single_w = (order_notional / equity).quantize(Decimal("0.000001")) if equity > 0 else Decimal("0")
            post_total_w = ((held_value + reserved_cash + order_notional) / equity).quantize(Decimal("0.000001")) if equity > 0 else Decimal("0")
            trade_risk = max(Decimal("0.00"), ((limit_price - initial_stop) * Decimal(quantity)).quantize(Decimal("0.01")))

            intent_id = intent_key[:32]
            evidence_obj = {
                "source": LOW_CHASE_BUY_REASON_CODE,
                "strategy_key": LOW_CHASE_STRATEGY_KEY,
                "strategy_version": LOW_CHASE_STRATEGY_VERSION,
                "signal_date": sig_date.isoformat(),
                "execution_date": next_day.isoformat(),
                "stock_code": code,
                "stock_name": cand["stock_name"],
                "signal_close": str(close_px),
                "score": cand["score"],
                "oos_net_return_pct": audit.get("oos_net_return_pct"),
                "oos_profit_factor": audit.get("oos_profit_factor"),
                "oos_max_drawdown_pct": audit.get("oos_max_drawdown_pct"),
                "max_holding_days": LOW_CHASE_COIL_SPEC.max_holding_days,
                "stop_loss_pct": LOW_CHASE_COIL_SPEC.stop_loss_pct,
                "automatic_real_order_submission": False,
                "real_order_authority": False,
                "real_trading_enabled": False,
            }

            conn.execute(
                text(
                    """
                    INSERT INTO st_trade_intent_v2
                    (intent_id, account_id, decision_run_uid, strategy_version,
                     stock_code, theme_code, action, current_quantity, target_quantity,
                     target_weight, earliest_at, expires_at, limit_price,
                     worst_price, initial_stop, protective_stop,
                     invalidation_condition, reason_code, evidence_json,
                     intent_version, idempotency_key, created_at)
                    VALUES
                    (:intent_id, :account_id, :run_uid, :strategy_version,
                     :stock_code, :theme_code, 'OPEN', 0, :target_quantity,
                     :target_weight, :earliest_at, :expires_at, :limit_price,
                     :worst_price, :initial_stop, :protective_stop,
                     :invalidation, :reason_code, :evidence,
                     1, :idempotency_key, :created_at)
                    """
                ),
                {
                    "intent_id": intent_id,
                    "account_id": account_id,
                    "run_uid": run_uid,
                    "strategy_version": LOW_CHASE_STRATEGY_VERSION,
                    "stock_code": code,
                    "theme_code": "low_chase_coil_flow",
                    "target_quantity": quantity,
                    "target_weight": str(post_single_w),
                    "earliest_at": earliest_at,
                    "expires_at": expires_at,
                    "limit_price": str(limit_price),
                    "worst_price": str(limit_price),
                    "initial_stop": str(initial_stop),
                    "protective_stop": str(initial_stop),
                    "invalidation": f"硬止损-{LOW_CHASE_COIL_SPEC.stop_loss_pct:.0f}%({initial_stop})或持有满{LOW_CHASE_COIL_SPEC.max_holding_days}个交易日退出",
                    "reason_code": LOW_CHASE_BUY_REASON_CODE,
                    "evidence": json.dumps(evidence_obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                    "idempotency_key": intent_key,
                    "created_at": now,
                },
            )

            risk_payload = {
                "status": "APPROVED",
                "requested_quantity": quantity,
                "approved_quantity": quantity,
                "strategy_key": LOW_CHASE_STRATEGY_KEY,
                "single_weight": str(post_single_w),
                "total_weight": str(post_total_w),
                "post_cash": str(post_cash),
            }
            conn.execute(
                text(
                    """
                    INSERT INTO st_risk_decision_v2
                    (intent_id, decision_status, requested_quantity,
                     approved_quantity, trade_risk, post_single_weight,
                     post_total_weight, post_theme_weight, post_open_risk,
                     post_cash, checks_json, first_failure,
                     decision_hash, created_at)
                    VALUES
                    (:intent_id, 'APPROVED', :requested, :approved, :trade_risk,
                     :single_weight, :total_weight, :theme_weight, :open_risk,
                     :post_cash, :checks, NULL, :decision_hash, :created_at)
                    """
                ),
                {
                    "intent_id": intent_id,
                    "requested": quantity,
                    "approved": quantity,
                    "trade_risk": str(trade_risk),
                    "single_weight": str(post_single_w),
                    "total_weight": str(post_total_w),
                    "theme_weight": str(post_single_w),
                    "open_risk": str(trade_risk),
                    "post_cash": str(post_cash),
                    "checks": json.dumps([{"name": "low_chase_paper_trial", "passed": True}], separators=(",", ":")),
                    "decision_hash": canonical_json_hash(risk_payload),
                    "created_at": now,
                },
            )

            order_key = order_idempotency_key(
                account_id=account_id,
                decision_run_uid=run_uid,
                intent_id=intent_id,
                stock_code=code,
                side="BUY",
                target_quantity=quantity,
                intent_version=1,
            )
            order_id = order_key[:32]
            conn.execute(
                text(
                    """
                    INSERT INTO st_order_v2
                    (order_id, account_id, intent_id, stock_code, side,
                     order_type, limit_price, quantity, filled_quantity,
                     status, earliest_at, expires_at, idempotency_key,
                     created_at, updated_at)
                    VALUES
                    (:order_id, :account_id, :intent_id, :stock_code, 'BUY',
                     'LIMIT', :limit_price, :quantity, 0, 'RISK_APPROVED',
                     :earliest_at, :expires_at, :idempotency_key,
                     :created_at, :created_at)
                    """
                ),
                {
                    "order_id": order_id,
                    "account_id": account_id,
                    "intent_id": intent_id,
                    "stock_code": code,
                    "limit_price": str(limit_price),
                    "quantity": quantity,
                    "earliest_at": earliest_at,
                    "expires_at": expires_at,
                    "idempotency_key": order_key,
                    "created_at": now,
                },
            )

            available_cash = post_cash
            reserved_cash += order_notional
            pending_buy_codes.add(code)
            slots_left -= 1
            staged.append(
                {
                    "order_id": order_id,
                    "stock_code": code,
                    "stock_name": cand["stock_name"],
                    "quantity": quantity,
                    "limit_price": float(limit_price),
                    "initial_stop": float(initial_stop),
                    "estimated_amount_yuan": round(float(order_notional), 2),
                }
            )

    return {
        "status": "ok",
        "account_id": account_id,
        "signal_date": sig_date.isoformat(),
        "execution_date": next_day.isoformat(),
        "staged_count": len(staged),
        "skipped_existing": skipped_existing,
        "orders": staged,
        "automatic_real_order_submission": False,
    }


def stage_low_chase_paper_exit_orders(
    engine: Engine,
    *,
    now: datetime | None = None,
    account_id: str = PAPER_ACCOUNT_ID,
) -> dict[str, Any]:
    """Create T+1 hard-stop (-6%) or 5-day time-exit SELL orders for open low_chase lots."""
    now = now or datetime.now()
    today = now.date()
    staged_exits: list[dict[str, Any]] = []

    with engine.begin() as conn:
        account_row = conn.execute(
            text("SELECT * FROM st_trade_account_v2 WHERE account_id = :aid"),
            {"aid": account_id},
        ).mappings().first()
        if not account_row or str(account_row.get("status") or "") != "ACTIVE" or bool(account_row.get("real_trading_enabled")):
            return {"status": "skipped", "staged_exits": 0}

        lots = conn.execute(
            text(
                "SELECT lot_id, stock_code, remaining_quantity, cost_price, "
                "       opened_trade_date, initial_stop, protective_stop "
                "FROM st_position_lot_v2 "
                "WHERE account_id = :aid "
                "  AND strategy_version = :sv "
                "  AND remaining_quantity > 0 "
                "  AND opened_trade_date < :today"
            ),
            {"aid": account_id, "sv": LOW_CHASE_STRATEGY_VERSION, "today": today},
        ).mappings().all()
        if not lots:
            return {"status": "idle", "staged_exits": 0}

        rule_ver = str(account_row.get("instrument_rule_version") or "")
        fee_ver = str(account_row.get("fee_profile_version") or "")
        by_code: dict[str, list[dict[str, Any]]] = {}
        for lot in lots:
            by_code.setdefault(str(lot["stock_code"]).strip().zfill(6), []).append(dict(lot))

        for code, code_lots in by_code.items():
            existing_sell = conn.execute(
                text(
                    "SELECT order_id FROM st_order_v2 "
                    "WHERE account_id = :aid AND stock_code = :code AND side = 'SELL' "
                    "  AND status IN ('RISK_APPROVED', 'QUEUED', 'PARTIALLY_FILLED') "
                    "  AND expires_at > :now LIMIT 1"
                ),
                {"aid": account_id, "code": code, "now": now},
            ).scalar()
            if existing_sell:
                continue

            cur_px_raw = conn.execute(
                text("SELECT price FROM sm_stock_current WHERE stock_code = :c LIMIT 1"),
                {"c": code},
            ).scalar()
            cur_px = decimal_value(cur_px_raw or 0)
            if cur_px <= 0:
                continue

            earliest_open = min(_to_date(x["opened_trade_date"]) for x in code_lots)
            sessions_held = int(
                conn.execute(
                    text(
                        "SELECT COUNT(*) FROM si_trade_calendar "
                        "WHERE trade_status = 1 AND trade_date > :open_d AND trade_date <= :today"
                    ),
                    {"open_d": earliest_open, "today": today},
                ).scalar()
                or 0
            )
            stop_px = max(decimal_value(x.get("protective_stop") or x.get("initial_stop") or 0) for x in code_lots)
            exit_reason = ""
            if stop_px > 0 and cur_px <= stop_px:
                exit_reason = "HARD_STOP"
            elif sessions_held >= LOW_CHASE_COIL_SPEC.max_holding_days:
                exit_reason = "TIME_EXIT"
            if not exit_reason:
                continue

            total_qty = sum(int(x["remaining_quantity"]) for x in code_lots)
            if total_qty <= 0:
                continue
            rule = _instrument_rule_for_paper(
                conn,
                stock_code=code,
                trade_date=today,
                rule_version=rule_ver,
                fee_profile_version=fee_ver,
            )
            tick = decimal_value((rule or {}).get("tick_size") or "0.01")
            limit_price = adverse_price(cur_px * Decimal("0.985"), tick, side=OrderSide.SELL)
            run_uid = hashlib.sha256(
                f"{LOW_CHASE_EXIT_REASON_CODE}|{account_id}|{today.isoformat()}".encode("utf-8")
            ).hexdigest()[:32]
            intent_key = hashlib.sha256(
                f"{LOW_CHASE_EXIT_REASON_CODE}|{account_id}|{today.isoformat()}|{code}|{exit_reason}".encode("utf-8")
            ).hexdigest()
            if conn.execute(
                text("SELECT intent_id FROM st_trade_intent_v2 WHERE idempotency_key = :k LIMIT 1"),
                {"k": intent_key},
            ).scalar():
                continue

            intent_id = intent_key[:32]
            expires_at = datetime.combine(today, time(14, 55))
            evidence_obj = {
                "source": LOW_CHASE_EXIT_REASON_CODE,
                "strategy_key": LOW_CHASE_STRATEGY_KEY,
                "strategy_version": LOW_CHASE_STRATEGY_VERSION,
                "exit_reason": exit_reason,
                "sessions_held": sessions_held,
                "trigger_price": str(cur_px),
                "stop_price": str(stop_px),
                "automatic_real_order_submission": False,
                "real_order_authority": False,
                "real_trading_enabled": False,
            }
            conn.execute(
                text(
                    """
                    INSERT INTO st_trade_intent_v2
                    (intent_id, account_id, decision_run_uid, strategy_version,
                     stock_code, theme_code, action, current_quantity, target_quantity,
                     target_weight, earliest_at, expires_at, limit_price,
                     worst_price, initial_stop, protective_stop,
                     invalidation_condition, reason_code, evidence_json,
                     intent_version, idempotency_key, created_at)
                    VALUES
                    (:intent_id, :account_id, :run_uid, :strategy_version,
                     :stock_code, 'low_chase_coil_flow', 'CLOSE', :cur_qty, 0,
                     0, :earliest_at, :expires_at, :limit_price,
                     :worst_price, :stop_px, :stop_px,
                     :invalidation, :reason_code, :evidence,
                     1, :idempotency_key, :created_at)
                    """
                ),
                {
                    "intent_id": intent_id,
                    "account_id": account_id,
                    "run_uid": run_uid,
                    "strategy_version": LOW_CHASE_STRATEGY_VERSION,
                    "stock_code": code,
                    "cur_qty": total_qty,
                    "earliest_at": now,
                    "expires_at": expires_at,
                    "limit_price": str(limit_price),
                    "worst_price": str(limit_price),
                    "stop_px": str(stop_px),
                    "invalidation": f"low_chase退出:{exit_reason}(持有{sessions_held}天)",
                    "reason_code": LOW_CHASE_EXIT_REASON_CODE,
                    "evidence": json.dumps(evidence_obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                    "idempotency_key": intent_key,
                    "created_at": now,
                },
            )
            conn.execute(
                text(
                    """
                    INSERT INTO st_risk_decision_v2
                    (intent_id, decision_status, requested_quantity,
                     approved_quantity, trade_risk, post_single_weight,
                     post_total_weight, post_theme_weight, post_open_risk,
                     post_cash, checks_json, first_failure,
                     decision_hash, created_at)
                    VALUES
                    (:intent_id, 'APPROVED', :qty, :qty, 0, 0, 0, 0, 0,
                     :cash, :checks, NULL, :decision_hash, :created_at)
                    """
                ),
                {
                    "intent_id": intent_id,
                    "qty": total_qty,
                    "cash": str(decimal_value(account_row.get("cash_balance") or 0).quantize(Decimal("0.01"))),
                    "checks": json.dumps([{"name": "sell_always_allowed", "passed": True}], separators=(",", ":")),
                    "decision_hash": canonical_json_hash({"exit_reason": exit_reason, "qty": total_qty}),
                    "created_at": now,
                },
            )
            order_key = order_idempotency_key(
                account_id=account_id,
                decision_run_uid=run_uid,
                intent_id=intent_id,
                stock_code=code,
                side="SELL",
                target_quantity=total_qty,
                intent_version=1,
            )
            order_id = order_key[:32]
            conn.execute(
                text(
                    """
                    INSERT INTO st_order_v2
                    (order_id, account_id, intent_id, stock_code, side,
                     order_type, limit_price, quantity, filled_quantity,
                     status, earliest_at, expires_at, idempotency_key,
                     created_at, updated_at)
                    VALUES
                    (:order_id, :account_id, :intent_id, :stock_code, 'SELL',
                     'LIMIT', :limit_price, :quantity, 0, 'RISK_APPROVED',
                     :earliest_at, :expires_at, :idempotency_key,
                     :created_at, :created_at)
                    """
                ),
                {
                    "order_id": order_id,
                    "account_id": account_id,
                    "intent_id": intent_id,
                    "stock_code": code,
                    "limit_price": str(limit_price),
                    "quantity": total_qty,
                    "earliest_at": now,
                    "expires_at": expires_at,
                    "idempotency_key": order_key,
                    "created_at": now,
                },
            )
            staged_exits.append({"order_id": order_id, "stock_code": code, "quantity": total_qty, "reason": exit_reason})

    return {"status": "ok", "staged_exits": len(staged_exits), "orders": staged_exits}
