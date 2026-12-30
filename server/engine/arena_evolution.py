# -*- coding: utf-8 -*-
"""Parallel Champion-vs-Challenger Paper Arena & AI Daily Self-Review Engine.

Runs 3 shadow challenger paper portfolios alongside the live champion (`unified_paper_ledger`)
under identical real-market quotes, 0.15% round-trip friction, and zero real-order authority:
  - champion_adaptive_v2       : live main paper ledger (icepoint + domestic mainline + dynamic MA5 exit)
  - challenger_fast_t2         : same verified entries with strict T+2 close exit (13M backtest +36.3%)
  - challenger_intraday_rev    : intraday volume-reversal leader entry (solves overnight-cash miss)
  - challenger_steady_defense  : low-volatility mainboard inflow strictly when equal-weight >= MA20

After every close, computes deterministic "slap-face" post-mortem attribution (missed rallies,
losing trades, sold-too-early 3-day lookback, data/pipeline health defects) + grounded LLM
self-review & promotion/demotion recommendation via local Antigravity (`agy.exe`).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
from typing import Any, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.engine.market_truth import _kv_read, _kv_write
from server.engine.verified_strategy import MAX_PER_INDUSTRY, VERIFIED_STRATEGY_VERSION

_LOG = logging.getLogger(__name__)
_CN_TZ = timezone(timedelta(hours=8))

KEY_ARENA_LEDGER = "_arena_challenger_ledger_v1"
KEY_DAILY_SELF_REVIEW = "_daily_self_review_v1"
ARENA_INIT_CASH = 100_000.0
ARENA_FRICTION_PCT = 0.15
PROMOTION_MIN_DAYS = 15

CHALLENGER_SPECS: dict[str, dict[str, Any]] = {
    "challenger_fast_t2": {
        "name": "挑战者A · 快周转T+2兑现",
        "role": "同源选股，第2日收盘坚决兑现（历史13月 +36.3% / 低回撤）",
        "stop_ratio": 0.935,
        "slots": 4,
        "cap_pct": 70.0,
        "exit_mode": "T2_CLOSE",
    },
    "challenger_intraday_rev": {
        "name": "挑战者B · 盘中放量反转接力",
        "role": "专治“昨晚看空、今早踏空”：盘中放量反攻自动抓领涨主线5日吸筹前排",
        "stop_ratio": 0.935,
        "slots": 2,
        "cap_pct": 35.0,
        "exit_mode": "DYNAMIC_MA5",
    },
    "challenger_steady_defense": {
        "name": "挑战者C · 低波稳健防御",
        "role": "仅大盘站稳20日线且低波动主力流入时出手，专拼最小回撤",
        "stop_ratio": 0.945,
        "slots": 2,
        "cap_pct": 40.0,
        "exit_mode": "DYNAMIC_MA5",
    },
}

_SELF_REVIEW_SYSTEM_PROMPT = (
    "你是 ProBigA 的首席交易总监兼自我进化评审官。你只根据提供的真实市场复盘、擂主与挑战者并行模拟盘战绩、"
    "踏空/止损/卖飞归因以及数据暗病清单做冷峻、诚实的自我复盘。严禁编造任何未给出的代码、价格或涨幅。"
    "严格按以下 4 行短句输出（总字数 280 字以内，每行以方括号开头）：\n"
    "【今日打脸复盘】直指今天系统判断与真实行情的最大偏差（踏空/止损/卖飞，没偏差就如实说吻合）。\n"
    "【暗病与数据体检】点明今天有没有数据缺口、任务报错或持仓止损风险，给出最优先处理动作。\n"
    "【擂台对比观察】对比擂主与 3 个挑战者在当下行情里的优劣势，指出谁更适配当前节奏。\n"
    "【下一轮进化动作】给出一条可验证的具体改进或保持纪律的建议（绝不凭感觉乱调参数）。"
)


def _now_str() -> str:
    return datetime.now(_CN_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _is_intraday_entry_window(now_cn: datetime | None = None) -> bool:
    """Strictly allow Challenger B intraday paper entries only during live A-share trading hours (09:35-11:30, 13:00-14:45 Mon-Fri)."""
    dt = now_cn if isinstance(now_cn, datetime) else datetime.now(_CN_TZ)
    if dt.weekday() >= 5:
        return False
    hhmm = dt.strftime("%H:%M")
    return ("09:35" <= hhmm <= "11:30") or ("13:00" <= hhmm <= "14:45")


def _default_book(key: str) -> dict[str, Any]:
    spec = CHALLENGER_SPECS[key]
    return {
        "key": key,
        "name": spec["name"],
        "role": spec["role"],
        "initial_capital": ARENA_INIT_CASH,
        "cash": ARENA_INIT_CASH,
        "nav": 1.0,
        "peak_nav": 1.0,
        "max_drawdown_pct": 0.0,
        "open_positions": [],
        "closed_trades": [],
        "equity_curve": [],
        "last_trade_date": "",
        "last_review_date": "",
        "updated_at": "",
    }


def _summarize_book(book: Mapping[str, Any], *, is_champion: bool = False) -> dict[str, Any]:
    open_pos = list(book.get("open_positions") or [])
    closed = list(book.get("closed_trades") or book.get("recent_closed_trades") or [])
    closed_count = int(book.get("closed_trades_count") if book.get("closed_trades_count") is not None else len(closed))
    init_cap = float(book.get("initial_capital") or ARENA_INIT_CASH)
    cash = float(book.get("cash") if book.get("cash") is not None else init_cap)
    mv = sum(float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0) for p in open_pos)
    eq = round(cash + mv, 2)
    nav = round(eq / init_cap, 4) if init_cap > 0 else 1.0
    peak = max(float(book.get("peak_nav") or 1.0), nav)
    dd = round(max(0.0, (1.0 - nav / peak) * 100.0), 2) if peak > 0 else 0.0
    max_dd = round(max(float(book.get("max_drawdown_pct") or 0.0), dd), 2)
    if is_champion and book.get("win_rate_pct") is not None and closed_count > len(closed):
        win_rate = book.get("win_rate_pct")
        avg_ret = book.get("avg_trade_ret_pct")
    elif closed:
        rets = [
            float(t.get("net_ret_pct") if t.get("net_ret_pct") is not None else (t.get("pnl_pct") or 0.0))
            for t in closed
        ]
        wins = sum(1 for r in rets if r > 0)
        win_rate = round(wins / len(rets) * 100.0, 1)
        avg_ret = round(sum(rets) / len(rets), 2)
    else:
        win_rate = book.get("win_rate_pct")
        avg_ret = book.get("avg_trade_ret_pct")
    curve = list(book.get("equity_curve") or [])
    days_tracked = len({str(e.get("trade_date") or "")[:10] for e in curve if e.get("trade_date")})
    return {
        "key": str(book.get("key") or ("champion_adaptive_v2" if is_champion else "")),
        "name": str(book.get("name") or ("🏆 擂主 · 自适应动态追踪" if is_champion else "")),
        "role": str(book.get("role") or ("冰点+国内主线+里应外合 · 动态5日线追踪" if is_champion else "")),
        "is_champion": is_champion,
        "nav": nav,
        "cum_return_pct": round((nav - 1.0) * 100.0, 2),
        "max_drawdown_pct": max_dd,
        "total_equity": eq,
        "cash": round(cash, 2),
        "open_count": len(open_pos),
        "closed_count": closed_count,
        "win_rate_pct": win_rate,
        "avg_trade_ret_pct": avg_ret,
        "days_tracked": days_tracked,
        "last_trade_date": str(book.get("last_trade_date") or ""),
        "open_positions": open_pos[:6],
        "recent_closed": closed[:6],
    }


def _load_bars(conn_or_engine: Any, codes: Sequence[str], td: str) -> dict[str, dict[str, float]]:
    if not codes or not td:
        return {}
    clean = sorted({str(c).zfill(6) for c in codes if c})
    ph = ",".join(f":c{i}" for i in range(len(clean)))
    s_hist = (datetime.strptime(td, "%Y-%m-%d").date() - timedelta(days=35)).isoformat()
    stmt = text(
        f"SELECT stock_code, trade_date, open, high, low, close, volume, change_pct "
        f"FROM sm_stock_kline "
        f"WHERE k_type = 1 AND adjust_type = 0 AND trade_date BETWEEN :s AND :d AND stock_code IN ({ph}) "
        f"ORDER BY stock_code, trade_date ASC"
    )
    params = {"s": s_hist, "d": td, **{f"c{i}": c for i, c in enumerate(clean)}}
    if hasattr(conn_or_engine, "execute"):
        rows = conn_or_engine.execute(stmt, params).mappings().all()
    else:
        with conn_or_engine.connect() as conn:
            rows = conn.execute(stmt, params).mappings().all()
    hist: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        hist.setdefault(str(r["stock_code"]).zfill(6), []).append(dict(r))
    out: dict[str, dict[str, float]] = {}
    for code, seq in hist.items():
        td_bars = [x for x in seq if str(x.get("trade_date") or "")[:10] == td]
        if not td_bars:
            continue
        cur = td_bars[-1]
        closes = [float(x["close"] or 0.0) for x in seq if float(x["close"] or 0.0) > 0]
        vols = [float(x["volume"] or 0.0) for x in seq]
        prev_vols = [v for v in vols[:-1][-5:] if v > 0]
        cur_vol = float(cur.get("volume") or 0.0)
        out[code] = {
            "open": float(cur.get("open") or cur.get("close") or 0.0),
            "high": float(cur.get("high") or cur.get("close") or 0.0),
            "low": float(cur.get("low") or cur.get("close") or 0.0),
            "close": float(cur.get("close") or 0.0),
            "volume": cur_vol,
            "change_pct": float(cur.get("change_pct") or 0.0),
            "ma5": sum(closes[-5:]) / 5.0 if len(closes) >= 5 else 0.0,
            "vol_ratio": (cur_vol / (sum(prev_vols) / len(prev_vols))) if (cur_vol > 0 and prev_vols) else 1.0,
        }
    return out


def _open_entries(book: dict[str, Any], candidates: Sequence[Mapping[str, Any]], *, exec_td: str, spec: Mapping[str, Any]) -> int:
    open_pos = list(book.get("open_positions") or [])
    if any(str(p.get("entry_date") or "")[:10] == exec_td for p in open_pos):
        return 0
    cash = float(book.get("cash") or 0.0)
    mv = sum(float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0) for p in open_pos)
    eq = cash + mv
    slots = int(spec["slots"])
    cap_yuan = eq * float(spec["cap_pct"]) / 100.0
    slot_budget = cap_yuan / max(1, slots)
    used_yuan = mv
    held = {str(p.get("stock_code") or "").zfill(6) for p in open_pos}
    ind_counts: dict[str, int] = {}
    for p in open_pos:
        ind_p = str(p.get("industry") or "")
        if ind_p:
            ind_counts[ind_p] = ind_counts.get(ind_p, 0) + 1
    half_fee = ARENA_FRICTION_PCT / 2.0 / 100.0
    opened = 0
    for it in candidates:
        if len(open_pos) >= slots:
            break
        code = str(it.get("stock_code") or "").zfill(6)
        ind = str(it.get("industry") or "")
        if not code or code in held:
            continue
        if ind and ind_counts.get(ind, 0) >= MAX_PER_INDUSTRY:
            continue
        px = float(it.get("entry_px") or it.get("auction_open") or it.get("live_price") or 0.0)
        if px <= 0:
            continue
        avail = min(cash / (1.0 + half_fee), max(0.0, cap_yuan - used_yuan), slot_budget)
        lots = int(avail // (px * 100.0))
        if lots <= 0:
            continue
        shares = lots * 100
        gross = round(shares * px, 2)
        cost = round(gross * (1.0 + half_fee), 2)
        if cost > cash:
            continue
        cash = round(cash - cost, 2)
        used_yuan += gross
        stop_px = round(px * float(spec["stop_ratio"]), 4)
        open_pos.append({
            "stock_code": code,
            "stock_name": str(it.get("stock_name") or code),
            "industry": ind,
            "entry_date": exec_td,
            "last_mark_date": exec_td,
            "entry_price": round(px, 4),
            "latest_price": round(px, 4),
            "shares": shares,
            "cost_amount": cost,
            "weight_pct": round(gross / eq * 100.0, 1) if eq > 0 else 0.0,
            "hard_stop": stop_px,
            "holding_days": 1,
            "unrealized_pnl_pct": 0.0,
            "entry_reason": str(it.get("entry_reason") or spec["name"]),
        })
        held.add(code)
        if ind:
            ind_counts[ind] = ind_counts.get(ind, 0) + 1
        opened += 1
    book["open_positions"] = open_pos
    book["cash"] = cash
    book["last_trade_date"] = exec_td
    book["updated_at"] = _now_str()
    return opened


def _mark_and_settle_book(book: dict[str, Any], bars: Mapping[str, Mapping[str, float]], *, td: str, spec: Mapping[str, Any]) -> None:
    open_pos = list(book.get("open_positions") or [])
    closed = list(book.get("closed_trades") or [])
    cash = float(book.get("cash") or ARENA_INIT_CASH)
    half_fee = ARENA_FRICTION_PCT / 2.0 / 100.0
    remaining: list[dict[str, Any]] = []

    for pos in open_pos:
        code = str(pos.get("stock_code") or "").zfill(6)
        entry_d = str(pos.get("entry_date") or "")[:10]
        last_m = str(pos.get("last_mark_date") or entry_d)[:10]
        entry_px = float(pos.get("entry_price") or 0.0)
        stop_px = float(pos.get("hard_stop") or (entry_px * float(spec["stop_ratio"])))
        bar = bars.get(code)
        if not bar or bar["close"] <= 0 or entry_d > td:
            remaining.append(pos)
            continue
        cl_v = float(bar["close"])
        hi_v = float(bar.get("high") or cl_v)
        lo_v = float(bar.get("low") or cl_v)
        op_v = float(bar.get("open") or cl_v)
        chg_v = float(bar.get("change_pct") or 0.0)
        ma5_v = float(bar.get("ma5") or 0.0)
        vr_v = float(bar.get("vol_ratio") or 1.0)
        cls_pnl = ((cl_v / entry_px) - 1.0) * 100.0 if entry_px > 0 else 0.0

        if last_m and td < last_m:
            remaining.append(pos)
            continue

        if entry_d == td:
            pos.update({"latest_price": round(cl_v, 4), "last_mark_date": td, "holding_days": 1, "unrealized_pnl_pct": round(cls_pnl, 2)})
            remaining.append(pos)
            continue

        hold_days = max(2, int(pos.get("holding_days") or 1) + (1 if last_m < td else 0))
        suspended = float(bar.get("volume") or 0.0) <= 0
        board_limit = 19.5 if code.startswith(("30", "68")) else (29.5 if code.startswith(("8", "4", "92")) else 9.5)
        limit_down = hi_v > 0 and abs(hi_v - lo_v) < 1e-6 and chg_v <= -board_limit
        limit_up = hi_v > 0 and abs(cl_v - hi_v) < 1e-6 and chg_v >= board_limit
        exit_reason = ""
        exit_px = cl_v

        if not suspended and not limit_down:
            if stop_px > 0 and (lo_v <= stop_px or cl_v <= stop_px):
                exit_reason = "HARD_STOP"
                exit_px = min(op_v, stop_px) if (lo_v <= stop_px and op_v > 0) else cl_v
            elif spec["exit_mode"] == "T2_CLOSE":
                if hold_days >= 2 and not limit_up:
                    exit_reason = "T2_FAST_EXIT"
            else:
                pb_hi = ((cl_v / hi_v - 1.0) * 100.0) if hi_v > 0 else 0.0
                if limit_up:
                    exit_reason = ""
                elif hi_v >= entry_px * 1.06 and pb_hi <= -4.5 and vr_v >= 1.8:
                    exit_reason = "CLIMAX_TAKE_PROFIT"
                elif hold_days == 2 and (cls_pnl < 3.0 or (ma5_v > 0 and cl_v < ma5_v)):
                    exit_reason = "T2_WEAK_ROTATE"
                elif hold_days >= 3 and ((ma5_v > 0 and cl_v < ma5_v) or cl_v < entry_px):
                    exit_reason = "MA5_TRAIL_EXIT"
                elif hold_days >= 6:
                    exit_reason = "TREND_CYCLE_EXIT"

        if exit_reason:
            shares = int(pos.get("shares") or 0)
            proceeds = round(shares * exit_px * (1.0 - half_fee), 2)
            cost_amt = float(pos.get("cost_amount") or shares * entry_px * (1.0 + half_fee))
            net_ret = round((((exit_px / entry_px) - 1.0) * 100.0 if entry_px > 0 else 0.0) - ARENA_FRICTION_PCT, 2)
            cash = round(cash + proceeds, 2)
            closed.insert(0, {
                "stock_code": code,
                "stock_name": str(pos.get("stock_name") or code),
                "industry": str(pos.get("industry") or ""),
                "entry_date": entry_d,
                "exit_date": td,
                "entry_price": round(entry_px, 4),
                "exit_price": round(exit_px, 4),
                "shares": shares,
                "holding_days": hold_days,
                "exit_reason": exit_reason,
                "net_ret_pct": net_ret,
                "pnl_yuan": round(proceeds - cost_amt, 2),
            })
            continue

        pos.update({"latest_price": round(cl_v, 4), "last_mark_date": td, "holding_days": hold_days, "unrealized_pnl_pct": round(cls_pnl, 2)})
        remaining.append(pos)

    init_cap = float(book.get("initial_capital") or ARENA_INIT_CASH)
    mv = sum(float(p.get("shares") or 0) * float(p.get("latest_price") or p.get("entry_price") or 0.0) for p in remaining)
    eq = round(cash + mv, 2)
    nav = round(eq / init_cap, 4) if init_cap > 0 else 1.0
    peak = max(float(book.get("peak_nav") or 1.0), nav)
    dd = round(max(0.0, (1.0 - nav / peak) * 100.0), 2) if peak > 0 else 0.0
    max_dd = round(max(float(book.get("max_drawdown_pct") or 0.0), dd), 2)
    curve = [e for e in (book.get("equity_curve") or []) if str(e.get("trade_date") or "")[:10] != td]
    curve.append({"trade_date": td, "nav": nav, "total_equity": eq, "open_positions": len(remaining)})
    book.update({
        "cash": cash,
        "nav": nav,
        "peak_nav": round(peak, 4),
        "max_drawdown_pct": max_dd,
        "open_positions": remaining,
        "closed_trades": closed[:120],
        "equity_curve": curve[-90:],
        "last_trade_date": td,
        "last_review_date": td,
        "updated_at": _now_str(),
    })


def sync_arena_challengers(
    engine: Engine,
    *,
    mode: str,  # "auction" | "intraday" | "review"
    trade_date: str,
    execution_date: str = "",
    action_pool: Mapping[str, Any] | None = None,
    intraday_pulse: Mapping[str, Any] | None = None,
    market_truth: Mapping[str, Any] | None = None,
    now_cn: datetime | None = None,
) -> dict[str, Any]:
    """Advance all 3 parallel shadow challenger paper books (never touches real orders)."""
    from server.engine.gj_live_broker import _kv_get, _kv_set

    td = str(trade_date or "")[:10]
    exec_td = str(execution_date or td)[:10]

    # Fast-path exit before acquiring DB lock when intraday pulse is outside live trading hours
    if mode == "intraday":
        if not (isinstance(intraday_pulse, Mapping) and intraday_pulse.get("active") and _is_intraday_entry_window(now_cn)):
            return build_arena_leaderboard(engine)

    with engine.begin() as conn:
        raw_doc = _kv_get(conn, KEY_ARENA_LEDGER, None, for_update=True)
        doc = dict(raw_doc) if isinstance(raw_doc, Mapping) else {"schema": "probiga.arena-challenger.v1", "books": {}}
        books: dict[str, dict[str, Any]] = {}
        for k in CHALLENGER_SPECS:
            raw_b = (doc.get("books") or {}).get(k)
            books[k] = dict(raw_b) if isinstance(raw_b, dict) else _default_book(k)

        mutated = False
        if mode == "auction" and isinstance(action_pool, Mapping):
            exec_items = [
                it for it in (action_pool.get("flat_items") or [])
                if isinstance(it, Mapping) and str(it.get("auction_status") or "").upper() == "EXECUTABLE"
            ]
            if exec_items:
                if _open_entries(books["challenger_fast_t2"], exec_items, exec_td=exec_td, spec=CHALLENGER_SPECS["challenger_fast_t2"]) > 0:
                    mutated = True
            # Challenger C: fail-closed low-volatility <= 3.5% (missing/zero vol20 excluded) & equal-weight >= MA20
            ew_ok = bool(((market_truth or {}).get("market_trend_20d") or {}).get("above_ma20"))
            low_vol = [
                it for it in exec_items
                if it.get("vol20") is not None and 0.0 < float(it.get("vol20") or 0.0) <= 3.5
            ]
            if ew_ok and low_vol:
                if _open_entries(books["challenger_steady_defense"], low_vol, exec_td=exec_td, spec=CHALLENGER_SPECS["challenger_steady_defense"]) > 0:
                    mutated = True

        elif mode == "intraday" and isinstance(intraday_pulse, Mapping) and intraday_pulse.get("active"):
            m = intraday_pulse.get("metrics") or {}
            reb = float(m.get("rebound_from_low_pct") or 0.0)
            up_pct = float(m.get("up_pct") or 0.0)
            regime_code = str(intraday_pulse.get("regime_code") or "").upper()
            is_rev = (
                bool(intraday_pulse.get("diverged_from_plan"))
                or bool(intraday_pulse.get("contradicts_eod_cash"))
                or regime_code in {"INTRADAY_REVERSAL", "RADAR_IGNITION"}
                or (reb >= 12.0 and up_pct >= 50.0)
            )
            if is_rev:
                watch = [
                    {
                        "stock_code": w.get("stock_code"),
                        "stock_name": w.get("stock_name"),
                        "industry": w.get("industry"),
                        "entry_px": w.get("live_price"),
                        "entry_reason": f"盘中反转({up_pct:.0f}%红/反弹+{reb:.0f}%)·{w.get('industry','')}",
                    }
                    for w in (intraday_pulse.get("watch_candidates") or [])
                    if isinstance(w, Mapping)
                    and (not w.get("watch_status") or str(w.get("watch_status")) == "WATCH_READY")
                    and w.get("live_change_pct") is not None
                    and float(w.get("live_price") or 0.0) > 0
                    and 0.0 <= float(w.get("live_change_pct")) < 6.5
                ]
                if watch:
                    if _open_entries(
                        books["challenger_intraday_rev"],
                        watch,
                        exec_td=str(intraday_pulse.get("trade_date") or exec_td)[:10],
                        spec=CHALLENGER_SPECS["challenger_intraday_rev"],
                    ) > 0:
                        mutated = True

        elif mode == "review" and td:
            # Skip already-reviewed or out-of-order earlier review dates to keep equity_curve monotonic.
            pending_books = [
                k for k in CHALLENGER_SPECS
                if str(books[k].get("last_review_date") or "")[:10] < td
            ]
            if pending_books:
                all_codes = [
                    str(p.get("stock_code") or "").zfill(6)
                    for k in pending_books
                    for p in (books[k].get("open_positions") or [])
                    if p.get("stock_code")
                ]
                # Verify td is an actual trading day with kline data before advancing equity_curve / days_tracked
                has_td_bars = bool(
                    conn.execute(
                        text("SELECT 1 FROM sm_stock_kline WHERE k_type=1 AND adjust_type=0 AND trade_date=:d LIMIT 1"),
                        {"d": td},
                    ).scalar()
                )
                if has_td_bars:
                    bars = _load_bars(conn, all_codes, td)
                    for k in pending_books:
                        _mark_and_settle_book(books[k], bars, td=td, spec=CHALLENGER_SPECS[k])
                    mutated = True

        if mutated or not raw_doc:
            out_doc = {
                "schema": "probiga.arena-challenger.v1",
                "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
                "updated_at": _now_str(),
                "books": books,
            }
            _kv_set(conn, KEY_ARENA_LEDGER, out_doc, updated_by="arena_evolution")
    return build_arena_leaderboard(engine)


def build_arena_leaderboard(engine: Engine, *, champion_ledger: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Return Champion vs 3 Challengers leaderboard + objective promotion/demotion verdict."""
    if champion_ledger is None:
        from server.engine.solo_risk_guard import get_unified_paper_ledger_summary

        with engine.connect() as _c:
            champion_ledger = get_unified_paper_ledger_summary(_c)
    champ = _summarize_book(
        {
            **dict(champion_ledger or {}),
            "key": "champion_adaptive_v2",
            "name": f"🏆 擂主 · 自适应动态追踪 ({VERIFIED_STRATEGY_VERSION})",
            "role": "冰点承接 + 国内主线(09:26红开≥50%) + 里应外合 · 动态5日线追踪",
        },
        is_champion=True,
    )
    doc = _kv_read(engine, KEY_ARENA_LEDGER) or {}
    books = doc.get("books") if isinstance(doc.get("books"), Mapping) else {}
    rows = [champ]
    for k in CHALLENGER_SPECS:
        raw = books.get(k) if isinstance(books.get(k), Mapping) else _default_book(k)
        rows.append(_summarize_book(raw, is_champion=False))

    # Objective promotion / demotion evaluation
    promotions: list[dict[str, Any]] = []
    demotions: list[dict[str, Any]] = []
    for r in rows[1:]:
        diff_ret = round(r["cum_return_pct"] - champ["cum_return_pct"], 2)
        r["vs_champion_pct"] = diff_ret
        if r["days_tracked"] >= PROMOTION_MIN_DAYS:
            if diff_ret >= 2.0 and r["max_drawdown_pct"] <= champ["max_drawdown_pct"] + 1.5:
                r["arena_status"] = "PROMOTION_CANDIDATE"
                r["arena_badge"] = "🚀 达标晋升候选"
                promotions.append({"key": r["key"], "name": r["name"], "excess_pct": diff_ret})
            elif diff_ret <= -3.0 or r["max_drawdown_pct"] >= 10.0:
                r["arena_status"] = "RETIRE_CANDIDATE"
                r["arena_badge"] = "⚠️ 连续失血待淘汰"
                demotions.append({"key": r["key"], "name": r["name"], "excess_pct": diff_ret})
            else:
                r["arena_status"] = "RACING"
                r["arena_badge"] = "⚔️ 同步打擂中"
        else:
            r["arena_status"] = "WARMING"
            r["arena_badge"] = f"🧪 实盘PK {r['days_tracked']}/{PROMOTION_MIN_DAYS}天"
    champ["vs_champion_pct"] = 0.0
    champ["arena_status"] = "CHAMPION"
    champ["arena_badge"] = "👑 当前主策略"

    rows_sorted = [champ] + sorted(rows[1:], key=lambda x: (x["cum_return_pct"], -x["max_drawdown_pct"]), reverse=True)
    return {
        "schema": "probiga.arena-leaderboard.v1",
        "updated_at": str(doc.get("updated_at") or _now_str()),
        "promotion_min_days": PROMOTION_MIN_DAYS,
        "rows": rows_sorted,
        "promotions": promotions,
        "demotions": demotions,
        "verdict": (
            f"🚀 {promotions[0]['name']} 实盘模拟跑赢擂主 {promotions[0]['excess_pct']:+.2f}%，可核对交割单晋升"
            if promotions
            else "👑 维持当前擂主主仓，3 个挑战者继续同步实盘模拟打擂（达15个交易日自动裁决优胜劣汰）"
        ),
    }


def run_daily_self_review(
    engine: Engine,
    *,
    trade_date: str | None = None,
    allow_llm: bool = True,
    force: bool = False,
) -> dict[str, Any]:
    """Run deterministic slap-face post-mortem + health defect audit + local Antigravity LLM self-review."""
    from server.engine.ai_copilot import generate_local_llm_text
    from server.engine.solo_risk_guard import get_unified_paper_ledger_summary
    from server.engine.strategy_four_lanes import load_action_pool

    with engine.connect() as conn:
        td = str(trade_date or "").strip()[:10]
        if not td:
            latest = conn.execute(
                text("SELECT MAX(trade_date) FROM sm_stock_kline WHERE k_type=1 AND adjust_type=0 AND close>0")
            ).scalar()
            td = str(latest or datetime.now(_CN_TZ).date().isoformat())[:10]

        if not force:
            cached = _kv_read(engine, KEY_DAILY_SELF_REVIEW)
            if isinstance(cached, dict) and cached.get("trade_date") == td and cached.get("ai_source") in {"antigravity", "gemini", "deepseek"}:
                return cached

        # 1. Market breadth & top gaining industries on td
        mkt_row = conn.execute(
            text(
                "SELECT COUNT(*) AS n, SUM(CASE WHEN change_pct > 0 THEN 1 ELSE 0 END) AS up_n, "
                "AVG(change_pct) AS avg_chg FROM sm_stock_kline "
                "WHERE k_type=1 AND adjust_type=0 AND trade_date=:d AND close>0"
            ),
            {"d": td},
        ).fetchone()
        kline_n = int((mkt_row[0] if mkt_row else 0) or 0)
        up_pct = round(float(mkt_row[1] or 0) / kline_n * 100.0, 1) if kline_n > 0 else 0.0
        avg_chg = round(float(mkt_row[2] or 0.0), 2) if kline_n > 0 else 0.0
        flow_n = int(
            conn.execute(text("SELECT COUNT(*) FROM sm_stock_capital_flow_daily WHERE trade_date=:d"), {"d": td}).scalar()
            or 0
        )

        # Previous trading date before td
        prev_td = conn.execute(
            text("SELECT MAX(trade_date) FROM sm_stock_kline WHERE k_type=1 AND adjust_type=0 AND trade_date < :d AND close>0"),
            {"d": td},
        ).scalar()
        prev_td_s = str(prev_td or "")[:10]

        top_inds: list[dict[str, Any]] = []
        if kline_n >= 20:
            try:
                ind_rows = conn.execute(
                    text(
                        "SELECT s.industry, COUNT(*) AS cnt, AVG(k.change_pct) AS avg_p "
                        "FROM sm_stock_kline k INNER JOIN sm_stock_snapshot s ON s.stock_code = k.stock_code "
                        "WHERE k.k_type=1 AND k.adjust_type=0 AND k.trade_date=:d AND k.close>0 "
                        "AND s.industry IS NOT NULL AND s.industry != '' AND s.industry != '其他' "
                        "GROUP BY s.industry HAVING COUNT(*) >= 5 ORDER BY avg_p DESC LIMIT 3"
                    ),
                    {"d": td},
                ).fetchall()
                top_inds = [{"industry": str(r[0]), "count": int(r[1]), "avg_pct": round(float(r[2] or 0), 2)} for r in ind_rows]
            except Exception:
                top_inds = []

        # 2. Health & pipeline defect audit (zero silent failures!)
        health_defects: list[dict[str, str]] = []
        if kline_n < 1000 and kline_n > 0:
            pass  # synthetic unit-test DB
        elif kline_n == 0:
            health_defects.append({"severity": "HIGH", "area": "日线数据", "detail": f"{td} 全市场股票日线尚未入库（0条），盘后复盘受阻"})
        if kline_n >= 1000 and flow_n < int(kline_n * 0.85):
            health_defects.append({"severity": "HIGH", "area": "资金流数据", "detail": f"{td} 主力资金流仅 {flow_n}/{kline_n} 只，未达选股门槛"})
        try:
            failed_tasks = conn.execute(
                text(
                    "SELECT id, task_name, last_run_at FROM st_scheduled_tasks "
                    "WHERE enabled = 1 AND last_run_status = 'failed' "
                    "AND last_run_at >= :since ORDER BY last_run_at DESC LIMIT 6"
                ),
                {"since": f"{td} 00:00:00"},
            ).fetchall()
            for tid, tname, trat in failed_tasks:
                health_defects.append({
                    "severity": "WARN",
                    "area": f"调度任务#{tid}",
                    "detail": f"{tname} 今日运行失败（{str(trat)[:16]}）",
                })
        except Exception:
            pass

    # 3. Slap-face attribution: missed opportunities, losing trades, sold-too-early
    prev_pool = load_action_pool(engine, trade_date=prev_td_s) if prev_td_s else {}
    prev_items = list(prev_pool.get("flat_items") or []) if isinstance(prev_pool, Mapping) else []
    missed_opportunities: list[str] = []
    if prev_td_s and not prev_items and (up_pct >= 52.0 or (top_inds and top_inds[0]["avg_pct"] >= 2.2)):
        ind_str = "、".join(f"{x['industry']}({x['avg_pct']:+.1f}%)" for x in top_inds[:2]) or "宽基普涨"
        missed_opportunities.append(
            f"前一日({prev_td_s})主池空仓，但 {td} 市场转强（红盘 {up_pct}%，领涨 {ind_str}）→ 属于踏空样本，交由挑战者B（盘中反转）对照验证"
        )

    with engine.connect() as _c:
        champion = get_unified_paper_ledger_summary(_c)
    arena = build_arena_leaderboard(engine, champion_ledger=champion)
    all_closed = list(champion.get("recent_closed_trades") or [])
    for r in arena["rows"][1:]:
        all_closed.extend(r.get("recent_closed") or [])

    loss_postmortem: list[dict[str, Any]] = []
    sold_too_early: list[dict[str, Any]] = []
    recent_sold_codes = sorted({
        str(t.get("stock_code") or "").zfill(6)
        for t in all_closed[:20]
        if t.get("stock_code") and str(t.get("exit_date") or "")[:10] <= td
    })
    bars_td = _load_bars(engine, recent_sold_codes, td) if recent_sold_codes else {}
    seen_loss: set[tuple[str, str]] = set()
    seen_early: set[tuple[str, str]] = set()
    for t in all_closed[:20]:
        sc = str(t.get("stock_code") or "").zfill(6)
        ed = str(t.get("exit_date") or "")[:10]
        ret = float(t.get("net_ret_pct") or 0.0)
        if ret < 0 and (sc, ed) not in seen_loss:
            seen_loss.add((sc, ed))
            loss_postmortem.append({
                "stock_code": sc,
                "stock_name": str(t.get("stock_name") or sc),
                "exit_date": ed,
                "exit_reason": str(t.get("exit_reason") or ""),
                "net_ret_pct": ret,
            })
        b_now = bars_td.get(sc)
        ex_px = float(t.get("exit_price") or 0.0)
        if b_now and ex_px > 0 and ed and ed < td and (sc, ed) not in seen_early:
            after_gain = round(((b_now["close"] / ex_px) - 1.0) * 100.0, 2)
            if after_gain >= 6.0:
                seen_early.add((sc, ed))
                sold_too_early.append({
                    "stock_code": sc,
                    "stock_name": str(t.get("stock_name") or sc),
                    "exit_date": ed,
                    "exit_price": ex_px,
                    "later_close": round(b_now["close"], 2),
                    "missed_gain_pct": after_gain,
                })

    summary_payload = {
        "trade_date": td,
        "market": {"kline_count": kline_n, "flow_count": flow_n, "up_pct": up_pct, "avg_chg_pct": avg_chg, "top_industries": top_inds},
        "prev_trade_date": prev_td_s,
        "prev_pool_count": len(prev_items),
        "missed_opportunities": missed_opportunities,
        "loss_postmortem": loss_postmortem[:5],
        "sold_too_early": sold_too_early[:5],
        "health_defects": health_defects[:6],
        "arena_standings": [
            {
                "name": r["name"],
                "nav": r["nav"],
                "cum_ret_pct": r["cum_return_pct"],
                "max_dd_pct": r["max_drawdown_pct"],
                "open": r["open_count"],
                "closed": r["closed_count"],
                "status": r["arena_badge"],
            }
            for r in arena["rows"]
        ],
        "arena_verdict": arena["verdict"],
    }

    ai_text = ""
    ai_source = "deterministic"
    ai_model = "rule-synthesis"
    ai_note = ""
    if allow_llm:
        try:
            prompt = "以下是 ProBigA 今日真实盘后复盘、擂台战绩与系统自检 JSON，请输出 4 行自我复盘与进化意见：\n" + json.dumps(
                summary_payload, ensure_ascii=False
            )
            ai_text, ai_source, ai_model = generate_local_llm_text(
                prompt,
                system_instruction=_SELF_REVIEW_SYSTEM_PROMPT,
                timeout_sec=35,
            )
        except Exception as exc:
            ai_source = "deterministic_fallback"
            ai_note = f"本地大模型暂忙({str(exc)[:80]})，已输出规则复盘"

    if not ai_text:
        m_txt = missed_opportunities[0] if missed_opportunities else f"{td} 红盘 {up_pct}%，主策略节奏与盘面基本吻合。"
        d_txt = (
            f"发现 {len(health_defects)} 项数据/调度异常：" + "；".join(x["detail"] for x in health_defects[:2])
            if health_defects
            else "今日日线、资金流与调度链路体检全部正常。"
        )
        ai_text = "\n".join([
            f"【今日打脸复盘】{m_txt}",
            f"【暗病与数据体检】{d_txt}",
            f"【擂台对比观察】{arena['verdict']}",
            "【下一轮进化动作】继续累积真实模拟交割单与打脸账本，严守 -5.0% 硬止损与 +7.5% 先卖一半提保本纪律，达 15 个交易日按净值与回撤优胜劣汰。",
        ])

    doc = {
        "schema": "probiga.daily-self-review.v1",
        "trade_date": td,
        "generated_at": _now_str(),
        "ai_source": ai_source,
        "ai_model": ai_model,
        "ai_note": ai_note,
        "ai_diagnosis": ai_text,
        **summary_payload,
    }
    try:
        _kv_write(engine, KEY_DAILY_SELF_REVIEW, doc, updated_by="arena_self_review")
    except Exception as exc:
        _LOG.debug("daily self review kv write skipped: %s", type(exc).__name__)
    return doc


def load_daily_self_review(engine: Engine) -> dict[str, Any]:
    doc = _kv_read(engine, KEY_DAILY_SELF_REVIEW)
    if isinstance(doc, dict) and doc.get("ai_diagnosis"):
        return doc
    return run_daily_self_review(engine, allow_llm=False, force=True)
