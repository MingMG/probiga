"""Point-in-time inputs for the isolated 2027 close ledger."""
from __future__ import annotations

import hashlib

from sqlalchemy import bindparam, text

from server.engine.frozen_forward import FIRST, FUNDS, ETF, required, select


def sessions(engine):
    with engine.connect() as conn:
        days = [str(v)[:10] for v in conn.execute(text(
            "SELECT /*+ MAX_EXECUTION_TIME(3000) */ trade_date FROM si_trade_calendar "
            "WHERE trade_date BETWEEN '2026-10-01' AND '2027-12-31' AND trade_status=1 ORDER BY trade_date"
        )).scalars()]
    if (days != sorted(set(days)) or FIRST not in days or days[-1] != "2027-12-31"
            or days.index(FIRST) < 60 or sum(d >= FIRST for d in days) != 243):
        raise ValueError("2027 交易日历不完整，请在数据源检查交易日历")
    return days


def _stock_history(conn, dates, industry):
    history = {d: {} for d in dates}
    for offset in range(0, len(dates), 10):
        batch = dates[offset:offset + 10]
        result = conn.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(12000) */ trade_date,stock_code,short_name,
              open, high, low, close, pre_close, amount, volume, quality_status,permission_status,data_source
            FROM sm_stock_kline WHERE k_type=1 AND adjust_type=0 AND trade_date BETWEEN :a AND :b
              AND LEFT(stock_code,2) IN ('00','30','60','68')
        """), dict(a=batch[0], b=batch[-1]))
        for stamp, code, name, op, hi, lo, close, ref, amt, vol, quality, permission, source in result:
            d = str(stamp)[:10]
            if d not in history:
                continue
            if quality == "SUSPENDED" and permission == "NO_TRADE":
                continue
            if (quality not in ("VERIFIED", "QMT_ATTESTED", "SOURCE_VERIFIED") or permission != "SUPPORTED"
                    or not source or code in history[d] or not all((op, hi, lo, close, ref, amt, vol))
                    or not 0 < lo <= min(op, close) <= max(op, close) <= hi
                    or min(ref, amt, vol) <= 0 or (not name and d >= dates[-6])):
                raise ValueError(f"{d} {code} 日线或风控资料不完整")
            row = dict(open=float(op), high=float(hi), low=float(lo), close=float(close),
                       pre_close=float(ref), amount=float(amt))
            if d >= dates[-6]:
                row.update(name=name, industry=industry.get(code), volume=int(vol),
                           is_st="ST" in name.upper() or "退" in name)
            history[d][code] = row
    for d, rows in history.items():
        if len(rows) < 5000:
            raise ValueError(f"{d} 沪深日线仅有 {len(rows)} 只，等待行情核验")
    return list(history.values())


def _funds(conn, days):
    data = {d: {} for d in days}
    for code, d, name, op, high, low, close, ref, vol, amt in conn.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(5000) */ etf_code, trade_date, short_name, open, high, low,
               close, pre_close, volume, amount
        FROM sm_etf_kline WHERE etf_code IN :codes AND k_type=1 AND adjust_type=0
          AND trade_date BETWEEN :a AND :b AND data_source='gj_big_qmt_inner'
          AND permission_status='SUPPORTED' AND quality_status='validated' AND validation_status='passed'
    """).bindparams(bindparam("codes", expanding=True)), dict(a=days[0], b=days[-1], codes=FUNDS)):
        day = str(d)[:10]
        if day not in data or code in data[day] or not all((op, high, low, close, ref, vol, amt)):
            raise ValueError(f"{code} 基金日线日期或格式异常")
        if not 0 < low <= min(op, close) <= max(op, close) <= high or min(ref, vol, amt) <= 0:
            raise ValueError(f"{code} 基金日线价量异常")
        data[day][code] = dict(open=float(op), high=float(high), low=float(low), close=float(close),
                               pre_close=float(ref), volume=int(vol), amount=float(amt), name=name or code)
    for day, values in data.items():
        if set(values) != set(FUNDS):
            raise ValueError(f"{day} 缺少 {'、'.join(sorted(set(FUNDS)-set(values)))} 基金日线")
    return list(data.values())


def _covered(conn, day, current):
    manifest = conn.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(3000) */ manifest_hash FROM qmt_history_coverage_manifest
          WHERE trade_date=:d AND dataset='stock_daily' AND strategy_eligible=1 AND status='EXACT'
            AND actual_traded_count=expected_traded_count AND entity_count=expected_entity_count
          ORDER BY created_at DESC LIMIT 1
    """), {"d": day}).scalar()
    if not manifest:
        raise ValueError(f"{day} 全市场日线尚无完整回执")
    members = dict(conn.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(4000) */ stock_code,classification FROM qmt_history_coverage_entity
          WHERE manifest_hash=:m AND LEFT(stock_code,2) IN ('00','30','60','68')
    """), {"m": manifest}).all())
    if {c for c, v in members.items() if v == "TRADED"} != current.keys():
        raise ValueError(f"{day} 日线清单与正式回执不一致")
    for c, status in members.items():
        if status == "NO_TRADE":
            current[c] = {"suspended": True}
    return manifest


class _Openings(dict):
    """Only expose eligibility, reference and the verified 09:30 print to stock selectors."""
    def get(self, code, default=None):
        row = super().get(code, default)
        if row and row.get("disputed"):
            raise ValueError(f"{code} 竞价开盘凭证与当日日线不一致，请核实分钟行情")
        return row


def _openings(conn, day, daily):
    public = _Openings()
    for code, row in daily.items():
        if row.get("suspended"):
            public[code] = dict(suspended=True)
        else:
            public[code] = dict(name=row["name"], pre_close=row["pre_close"], is_st=row["is_st"])
    result = conn.execute(text("""
        SELECT /*+ MAX_EXECUTION_TIME(12000) */ stock_code, price, volume FROM sm_stock_minute
         WHERE trade_date=:d AND data_source='qmt_datadir' AND trade_time=:t AND trade_time=source_time
           AND quality_status='VERIFIED' AND permission_status='SUPPORTED'
    """), dict(d=day, t=day + " 09:30:00"))
    for code, price, volume in result:
        if code not in public or public[code].get("suspended"):
            continue
        if "open" in public[code]:
            raise ValueError(f"{code} 开盘记录重复")
        if price and volume and volume > 0:
            public[code].update(open=float(price), disputed=abs(float(price)-daily[code]["open"]) > .0005)
    if not any("open" in v for v in public.values()):
        raise ValueError(f"{day} 等待当日分钟行情和开盘凭证")
    return public


def inputs(engine, days, day, industry, state):
    from server.engine.frozen_minutes import read_minutes
    from server.engine.replay_actions import load_actions

    i = days.index(day)
    remaining = len(days) - 1 - i
    with engine.connect() as conn:
        hist = _stock_history(conn, days[i-60:i+1], industry)
        current = hist.pop()
        manifest = _covered(conn, day, current)
        today = _openings(conn, day, current)
        funds = _funds(conn, days[i-21:i+1])
    chosen = select(hist, today, funds[:-1])
    current[ETF] = funds[-1][ETF]
    for action in load_actions(engine, day, day):
        if action["code"] in current:
            current[action["code"]]["dividend"] = action
    targets = required(state, chosen, remaining)
    missing = targets - current.keys()
    if missing:
        raise ValueError("所需证券缺当日状态：" + "、".join(sorted(missing)))
    codes = {c for c in targets if not current[c].get("suspended")}
    minute = read_minutes(day, current, codes) if codes else {}
    proof = dict(daily=manifest, signal_day=days[i-1], first_input=days[i-60],
                 minutes={c: hashlib.sha256(a.tobytes()).hexdigest() for c, a in minute.items()})
    return current, minute, chosen, remaining, proof
