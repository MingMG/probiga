"""Atomic paired paper snapshots, advancing one verified session at a time."""
from __future__ import annotations

from datetime import datetime, time, timedelta, timezone
from hashlib import sha256
import json
from uuid import uuid4

from sqlalchemy import text

from server.engine import planb_auction as sim
from server.engine.market_truth import _kv_write

KEY = "_planb_mainline_pair_2027"
TASK = "planb_auction_pair"
CN = timezone(timedelta(hours=8))
FIRST = "2027-01-04"
START = time(16, 10)


def _raw(conn, key):
    raw = conn.execute(text("SELECT config_json FROM st_strategy_center_config WHERE strategy_key=:k"),
                       dict(k=key)).scalar_one_or_none()
    return json.loads(raw) if raw else None


def read(engine):
    with engine.connect() as conn:
        return _raw(conn, KEY)


def commit(engine, book):
    doc = json.loads(json.dumps(book, ensure_ascii=False, allow_nan=False))
    _kv_write(engine, KEY, doc, updated_by=TASK)
    if read(engine) != doc:
        raise ValueError("双账写入后读回不一致，需检查账本")


def calendar(engine):
    with engine.connect() as conn:
        dates = [str(t)[:10] for t in conn.execute(text(
            "SELECT trade_date FROM si_trade_calendar WHERE trade_status=1 AND "
            "trade_date BETWEEN '2026-12-31' AND '2027-12-31' ORDER BY trade_date")).scalars()]
    if (len(dates) != 244 or dates != sorted(set(dates)) or dates[:2] != ["2026-12-31", FIRST]
            or dates[-1] != "2027-12-31"):
        raise ValueError("交易日历不完整")
    return dates


def register(engine):
    from server.common.scheduler_tasks import upsert_scheduler_task
    days = calendar(engine)
    book = read(engine)
    if book is None:
        book = dict(version=sim.VERSION, dates=days, registered_at=datetime.now(CN).isoformat(timespec="seconds"),
                    states={side: sim.initial() for side in sim.SIDES}, days={}, pending=None)
        commit(engine, book)
    if book["dates"] != days or book["version"] != sim.VERSION:
        raise ValueError("已有对照口径不一致，未覆盖")
    spec = dict(task_type=TASK, task_name="Plan B 国内主线竞价对照", group_name="策略研究",
                script_path="tools/run_planb_pair.py", script_args="--settle", date_param="",
                interval_minutes=30, cron_time="", enabled=1,
                description="盘后使用同一份盘前候选，对照保留与取消市场高开比例过滤。仅模拟。")
    upsert_scheduler_task(engine, spec, lookup_where="task_type=:t", lookup_params={"t": TASK},
                          update_exclude=set(spec))
    with engine.connect() as conn:
        task = conn.execute(text("SELECT id,enabled,script_path,script_args,interval_minutes FROM "
                                 "st_scheduled_tasks WHERE task_type=:t"), dict(t=TASK)).one()
    if tuple(task)[1:] != (1, spec["script_path"], "--settle", 30):
        raise ValueError("既有对照调度配置不一致，请检查调度设置")
    return dict(task_id=task.id, version=sim.VERSION, sessions=len(days)-1, records=len(book["days"]))


def premarket(doc, signal, day):
    edition = ((doc or {}).get("by_date", {}).get(signal, {}).get("editions") or {}).get("premarket")
    if (not edition or edition.get("status") != "READY" or edition.get("trade_date") != signal
            or edition.get("applicable_trade_date") != day or edition.get("edition") != "premarket"
            or edition.get("verified_strategy_version") != sim.VERSION
            or edition.get("selection_rule_version") != sim.plan.SELECTION_RULE_VERSION
            or not day+" 00:00:00" <= str(edition.get("observed_at")) < day+" 09:26:00"
            or not isinstance(edition.get("flat_items"), list)):
        raise ValueError("缺少当日竞价前的原版 Plan B 名单，等待核验盘前任务")
    decision = (edition.get("decision") or {}).get("status")
    if decision not in ("CASH", "TRADE"):
        raise ValueError("盘前策略未给出可核验的交易或空仓状态")
    items = []
    if decision == "TRADE" and not edition.get("no_trade"):
        for it in edition["flat_items"]:
            if it.get("strategy_key") != "domestic_mainline" or it.get("watch_only"):
                continue
            vp = it["verified_plan"]
            if vp.get("buy_date") != day or vp.get("signal_date") != signal:
                raise ValueError("主线计划日期不一致")
            items.append(it)
    return edition, items


def opening(conn, day, edition, items):
    # Preserve the actual morning breadth when available. A missing capture is
    # explicitly represented by a matched 09:30 reconstruction, never a 09:26 fill.
    stamp = edition.get("auction_confirmed_at")
    pct = edition.get("market_open_up_pct")
    if (isinstance(pct, (int, float)) and 0 <= pct <= 100 and stamp
            and edition.get("stage") == "AUCTION_CONFIRMED" and sim.paper._auction_time_valid(stamp, stamp, day)
            and all(it.get("auction_status") in ("EXECUTABLE", "INVALIDATED")
                    and (it.get("auction_open") or 0) > 0 for it in items)):
        return float(pct), {it["stock_code"]: float(it["auction_open"]) for it in items}, dict(
            source="竞价确认记录", observed_at=stamp)
    receipt = conn.execute(text("""
        SELECT actual_traded_count, manifest_hash FROM qmt_history_coverage_manifest WHERE trade_date=:d
          AND dataset='stock_daily' AND status='EXACT' AND strategy_eligible=1
          AND actual_traded_count=expected_traded_count AND entity_count=expected_entity_count
          ORDER BY created_at DESC LIMIT 1
    """), {"d": day}).one_or_none()
    if not receipt:
        raise ValueError("等待当日完整日线回执")
    members = set(conn.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(4000) */ stock_code FROM qmt_history_coverage_entity
        WHERE manifest_hash=:key AND classification='TRADED'
    """), {"key": receipt.manifest_hash}).scalars())
    rows = conn.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(12000) */ k.stock_code,k.pre_close,m.price,m.volume
          FROM sm_stock_kline k LEFT JOIN sm_stock_minute m
            ON m.stock_code=k.stock_code AND m.trade_date=k.trade_date AND m.trade_time=:stamp
            AND m.source_time=m.trade_time AND m.data_source='qmt_datadir'
            AND m.quality_status='VERIFIED' AND m.permission_status='SUPPORTED'
          WHERE k.trade_date=:d AND k.k_type=1 AND k.adjust_type=0 AND k.volume>0
            AND k.quality_status='VERIFIED' AND k.permission_status='SUPPORTED'
    """), dict(d=day, stamp=day+" 09:30:00")).all()
    if len(rows) != receipt.actual_traded_count or len(members) != len(rows) or {r[0] for r in rows} != members:
        raise ValueError("竞价全市场名单与行情回执不匹配")
    market = [(c, ref, op, vol) for c, ref, op, vol in rows if c.startswith(("00","30","60","68"))]
    if len(market) < 1000 or any(not ref or ref <= 0 or not op or op <= 0 or vol is None or vol < 0 for _, ref, op, vol in market):
        raise ValueError("09:30 竞价记录不齐，保留断点")
    prints = {c: float(op) for c, _, op, vol in market if vol > 0}
    up = sum(op > ref for _, ref, op, vol in market if vol > 0)
    if len(prints) < 1000:
        raise ValueError("有成交的竞价样本过少")
    return 100*up/len(prints), prints, dict(source="09:30 竞价成交重建", up=up, count=len(prints))


def inputs(conn, signal, day, states):
    edition, items = premarket(_raw(conn, "_daily_action_pool"), signal, day)
    breadth, prints, proof = opening(conn, day, edition, items)
    names = {p["stock_code"]: p["stock_name"] for state in states.values() for p in state["open_positions"]}
    names.update({x["stock_code"]: x["stock_name"] for x in items})
    bars = sim.paper._paper_quotes(conn, day, names)
    if names.keys() != bars.keys():
        raise ValueError("等待核对日线、停牌及分钟行情：" + "、".join(sorted(names.keys()-bars.keys())))
    for x in items:
        code = x["stock_code"]
        bars[code]["auction_open"] = prints.get(code)
    proof.update(signal=signal, selection_rule_version=edition["selection_rule_version"],
                 premarket_at=edition["observed_at"], digest=sha256(
        json.dumps(edition, sort_keys=True, ensure_ascii=False).encode()).hexdigest())
    return items, breadth, bars, proof


def next_day(book):
    return next((d for d in book["dates"][1:] if d not in book["days"]), None)


def due(book, now):
    d = next_day(book)
    today = now.date().isoformat()
    return d if d and (d < today or d == today and now.time() >= START) else None


def advance(engine, now):
    book = read(engine)
    if (not book or book["version"] != sim.VERSION or sim.plan.VERIFIED_STRATEGY_VERSION != sim.VERSION
            or calendar(engine) != book["dates"] or sorted(book["days"]) != book["dates"][1:1+len(book["days"])]):
        raise ValueError("对照登记、策略版本或账本日期不一致")
    d = due(book, now)
    if not d:
        return dict(status="COMPLETE" if book["days"] else "NOT_STARTED", written=0, next_date=next_day(book))
    prior = book.get("pending") or {}
    attempts = prior.get("attempts", 0) if prior.get("updated_at", "")[:10] == str(now.date()) else 0
    if attempts >= 14:
        return dict(status="BLOCKED", date=d, written=0, message="已保留断点，次日继续核对")
    signal = book["dates"][book["dates"].index(d)-1]
    meta = dict(trade_date=d, updated_at=now.isoformat(timespec="seconds"), run_id=uuid4().hex)
    try:
        with engine.connect() as conn:
            items, breadth, bars, proof = inputs(conn, signal, d, book["states"])
        states = {}
        result = dict(meta, status="COMPLETE", breadth=breadth, evidence=proof,
                      message="高开比例来源为" + proof["source"] + "。按 09:31 分钟收盘价模拟买入，保留限价和费用。")
        for side in sim.SIDES:
            states[side], result[side] = sim.settle(book["states"][side], d, signal, items, breadth, bars,
                                                  filtered=side == "filtered")
    except Exception as exc:
        msg = str(exc) if isinstance(exc, ValueError) and any("\u4e00" <= c <= "\u9fff" for c in str(exc)) else (
            "行情或双账核对未完成，请检查调度记录。下轮从本日恢复。")
        book["pending"] = dict(meta, status="BLOCKED", message=msg[:180], attempts=attempts+1)
        commit(engine, book)
        raise
    book["days"][d] = result
    book.update(states=states, pending=None)
    commit(engine, book)
    return dict(meta, status="COMPLETE", written=1, picks=len(items), source=proof["source"])


def snapshot(book, requested=None, now=None):
    if not book:
        return dict(status="BLOCKED", history=[], message="尚未登记，请查看对照调度")
    history = [dict(date=d, breadth=r["breadth"], source=r["evidence"]["source"],
                    selection_rule_version=r["evidence"].get("selection_rule_version"),
                    **{s: r[s]["equity"] for s in sim.SIDES})
               for d, r in sorted(book["days"].items(), reverse=True)]
    latest = history[0]["date"] if history else None
    waiting = due(book, now or datetime.now(CN))
    target = requested or waiting or latest
    result = dict(trade_date=target, initial_cash=sim.INITIAL, first_date=FIRST, latest_date=latest, history=history)
    if target in book["days"]:
        result.update({k: v for k,v in book["days"][target].items() if k != "evidence"})
        result["selection_rule_version"] = book["days"][target]["evidence"].get("selection_rule_version")
    elif waiting and target == waiting:
        result.update(book["pending"] or dict(status="BLOCKED", message="等待收盘行情和调度核对，两账同步结算。"))
    else:
        result.update(status="NOT_STARTED", message="尚无该日结算。交易日 16:10 起每半小时核对，缺数不填零。")
    return result
