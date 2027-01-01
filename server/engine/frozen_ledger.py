"""Durable snapshots for one isolated simulation. Only the scheduler advances it."""
from __future__ import annotations

import csv
from datetime import datetime, time, timedelta, timezone
from hashlib import sha256
import inspect
import io
import json
from pathlib import Path
from uuid import uuid4

from sqlalchemy import text

from server.engine import frozen_forward as strategy, frozen_inputs
from server.engine.market_truth import _kv_write

CN = timezone(timedelta(hours=8))
KEY = "_frozen_forward_2027"
TASK = "frozen_forward"
INDUSTRY_SHA = "bf7e24a56cb63af8a34d494eed6619553fb53f10c06bdfba3c15a35e5d1e7fda"
CLOSE = time(16, 10)


def rule_digest():
    h = sha256(INDUSTRY_SHA.encode())
    for module in ("frozen_forward", "frozen_b", "frozen_pullback", "frozen_cost"):
        h.update(Path(__file__).with_name(module + ".py").read_bytes().replace(b"\r\n", b"\n"))
    # Include the shared rules we actually call, without pinning unrelated research.
    from server.engine import causal_replay as replay
    shared = (strategy.b.can_buy, strategy.pb.budget_fraction, replay._positive,
              replay._hit_stop, replay._hit_target, replay._trigger, replay._limit_ratio,
              replay._execution_fee, replay._stock_rule, replay.entry_quantity,
              replay.daily_limits, replay.fill_reason, replay.cash_dividend)
    for fn in shared:
        h.update(inspect.getsource(fn).encode())
    h.update(json.dumps([strategy.pb._POLICY, replay.ACCOUNT, strategy.CLOCK], sort_keys=True).encode())
    return h.hexdigest()


def read(engine):
    # Unlike optional dashboard caches, a missing or unreadable ledger is never a fresh account.
    with engine.connect() as conn:
        raw = conn.execute(text("SELECT config_json FROM st_strategy_center_config "
                                "WHERE strategy_key=:k"), {"k": KEY}).scalar_one_or_none()
    if raw is None:
        return None
    book = json.loads(raw)
    if book["version"] != strategy.VERSION or book["initial_cash"] != strategy.INITIAL:
        raise ValueError("冻结组合版本或初始资金不一致，已停止推进")
    return book


def _commit(engine, book):
    encoded = json.dumps(book, ensure_ascii=False, allow_nan=False, default=lambda v: v.item())
    payload = json.loads(encoded)
    _kv_write(engine, KEY, payload, updated_by=TASK)
    if read(engine) != payload:
        raise RuntimeError("冻结账本写入后核对未通过")


def register(engine, archive):
    from server.common.scheduler_tasks import upsert_scheduler_task
    raw = Path(archive).read_bytes()
    if sha256(raw).hexdigest() != INDUSTRY_SHA:
        raise ValueError("B 行业快照不匹配")
    members = {x["code"]: x["industry"] for x in csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))}
    book = read(engine)
    if book is None:
        days = frozen_inputs.sessions(engine)
        book = dict(version=strategy.VERSION, rules=rule_digest(), initial_cash=strategy.INITIAL,
                    registered_at=datetime.now(CN).isoformat(timespec="seconds"), industry=members,
                    sessions=[d for d in days if d >= strategy.FIRST], state=strategy.initial(),
                    days={}, pending=None)
        _commit(engine, book)
    if book["rules"] != rule_digest() or book["industry"] != members:
        raise ValueError("冻结版本已存在且口径不同，禁止覆盖")
    spec = dict(task_type=TASK, task_name="2027 冻结组合模拟结算", group_name="策略研究",
                script_path="tools/run_frozen_forward.py", script_args="--settle", date_param="",
                interval_minutes=30, cron_time="", enabled=1,
                description="收盘后核算五万元 B、平稳回踩和创业板 ETF 模拟账，缺证按日续接，不下单")
    upsert_scheduler_task(engine, spec, lookup_where="task_type=:t", lookup_params={"t": TASK},
                          update_exclude=set(spec))
    with engine.connect() as conn:
        slot = conn.execute(text("SELECT id,enabled,script_path,script_args,interval_minutes FROM "
                                 "st_scheduled_tasks WHERE task_type=:t"), {"t": TASK}).one()
    if not (slot.enabled and slot.script_path == spec["script_path"] and slot.script_args == "--settle"
            and slot.interval_minutes == 30):
        raise ValueError("既有调度与冻结组合任务不一致，请检查调度设置")
    return dict(task_id=slot.id, version=book["version"], dates=len(book["sessions"]),
                records=len(book["days"]), rules=book["rules"])


def due(book, now):
    stamp = now.date().isoformat()
    return next((d for d in book["sessions"] if d not in book["days"]
                 and (d < stamp or d == stamp and now.time() >= CLOSE)), None)


def advance(engine, now):
    book = read(engine)
    if not book or book["rules"] != rule_digest():
        raise ValueError("冻结组合尚未登记或策略文件已变化，保留原账等待核查")
    dates = frozen_inputs.sessions(engine)
    schedule = [d for d in dates if d >= strategy.FIRST]
    if schedule != book["sessions"] or sorted(book["days"]) != schedule[:len(book["days"])]:
        raise ValueError("交易日历与已存断点不一致，请核对交易日")
    day = due(book, now)
    if not day:
        return dict(status="COMPLETE" if book["days"] else "NOT_STARTED",
                    latest=max(book["days"], default=None), next_date=next(
                        (d for d in schedule if d not in book["days"]), None), written=0)
    # Settle one contiguous partition, never skip an earlier unverified session.
    prior = book.get("pending") or {}
    attempts = prior.get("attempts", 0) if prior.get("attempt_date") == now.date().isoformat() else 0
    if attempts >= 14:
        return dict(status="BLOCKED", date=day, message="今日补核已到上限，保留断点次日恢复", written=0)
    run_id = uuid4().hex
    try:
        daily, minutes, signals, remaining, proof = frozen_inputs.inputs(
            engine, dates, day, book["industry"], book["state"])
        state, result = strategy.settle(day, book["state"], daily, minutes, signals, remaining)
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ValueError) and any("\u4e00" <= c <= "\u9fff" for c in str(exc)) else (
            "行情读取或结算失败，请查看调度记录，下一轮从本日恢复")
        book["pending"] = dict(status="BLOCKED", trade_date=day, message=reason[:180],
                               updated_at=now.isoformat(timespec="seconds"), run_id=run_id,
                               attempts=attempts+1, attempt_date=now.date().isoformat())
        _commit(engine, book)
        raise
    result.update(updated_at=datetime.now(CN).isoformat(timespec="seconds"), run_id=run_id,
                  evidence=proof, status="COMPLETE")
    book["days"][day] = result
    book.update(state=state, pending=None)
    _commit(engine, book)
    return dict(status="COMPLETE", written=1, date=day, run_id=run_id,
                picks=len(result["picks"]), fills=len(result["trades"]), equity=result["equity"])


def snapshot(book, requested=None, now=None):
    now = now or datetime.now(CN)
    if not book:
        return dict(status="BLOCKED", message="组合尚未登记，请查看独立调度器", history=[], dates=[])
    entries = book["days"]
    dates = sorted(entries, reverse=True)
    latest = dates[0] if dates else None
    pending = book.get("pending")
    target = requested or due(book, now) or latest
    info = dict(version=book["version"], first_date=strategy.FIRST, initial_cash=book["initial_cash"] / 100,
                latest_date=latest, dates=dates, history=[], trade_date=target)
    for day in dates:
        v = entries[day]
        buys = sum(t["side"] == "买入" for t in v["trades"])
        info["history"].append(dict(date=day, equity=v["equity"], daily_pnl=v["daily_pnl"],
                                    total_pnl=v["total_pnl"], buys=buys, sells=len(v["trades"])-buys))
    if target in entries:
        info.update({k: v for k, v in entries[target].items() if k != "evidence"})
    elif pending and target == pending["trade_date"]:
        info.update(pending)
    elif target and target == due(book, now):
        info.update(status="BLOCKED", message="该日尚未结算，等待独立调度器核对收盘行情。")
    else:
        msg = ("这一天不在组合跟踪的交易日内。" if requested and requested not in book["sessions"]
               else "首个交易日为 2027 年 1 月 4 日。收盘后 16:10 起，每半小时检查一次行情，数据齐备后结算。"
               if not dates else "尚未到该交易日的收盘结算时间。")
        info.update(status="NOT_STARTED", message=msg)
    return info
