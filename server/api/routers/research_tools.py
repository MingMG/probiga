"""Read-only reconstructions of the research tools demonstrated in the video."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
import hashlib
import math
from statistics import mean, median
from time import monotonic
import json
import re
import requests

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from server.api.routers._engine import get_engine
from server.api.routers.market_home import SHANGHAI, _daily_source_valid, VERIFIED_DAILY
from server.common.kline_data import get_kline_engine
from server.common.formal_analysis_store import FormalAnalysisStore, FormalAnalysisStoreError
from server.common.qmt_attestation_contract import canonical_digest
from server.common.qmt_datadir_daily_coverage import (
    MANIFEST_TABLE, NATIVE_EVIDENCE_DATASET, load_daily_native_evidence, load_daily_manifest_completion,
)
from server.common.qmt_announcement_pit import _live_announcement_reply_budget
from server.common.verified_daily_market_truth import VERIFIED_FREE_DAILY_ROW_SOURCES
from integrations.bigqmt.reference import PROVIDER_ID
from server.engine.strategy_industry_history import (
    IndustrySnapshotNotReady,
    L1_INDUSTRY_TYPES,
    _exact_snapshot_contract,
    select_industry_history_source,
)

router = APIRouter(tags=["research-tools"])


def _read(factory, sql, params, *, deadline, limit=20000, stage="research-tools"):
    if monotonic() >= deadline:
        raise TimeoutError("research read deadline exceeded")
    with factory().connect() as connection:
        with _live_announcement_reply_budget(connection, deadline=deadline, stage=stage):
            rows = [dict(row) for row in connection.execute(text(sql), params).mappings()]
    if len(rows) > limit:
        raise ValueError("research result exceeds its row bound")
    return rows


def _scope(day, deadline, count=40):
    if date.fromisoformat(day).isoformat() != day:
        raise ValueError("invalid research date")
    now = datetime.now(SHANGHAI)
    today = now.date().isoformat()
    if day > today:
        raise ValueError("所选交易日尚未收盘")
    unclosed_today = day == today and now.hour < 15
    op = "<" if unclosed_today else "<="
    rows = _read(get_engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(2000) */ trade_date FROM si_trade_calendar
        WHERE trade_status=1 AND trade_date{op}:day ORDER BY trade_date DESC LIMIT :count
    """, {"day": day, "count": count}, deadline=deadline, limit=count, stage="research-calendar")
    sessions = sorted({str(row["trade_date"])[:10] for row in rows})
    if not sessions or (not unclosed_today and sessions[-1] != day):
        raise ValueError("所选日期不是已发布的交易日")
    return now.replace(tzinfo=None), sessions


def _bindings(values, prefix):
    params = {f"{prefix}{i}": value for i, value in enumerate(values)}
    return ",".join(":" + key for key in params), params


def _quality(params):
    qmt, qm = _bindings(sorted(VERIFIED_DAILY), "qmt")
    free, fm = _bindings(sorted(VERIFIED_FREE_DAILY_ROW_SOURCES), "free")
    params.update(qm | fm)
    return ("permission_status='SUPPORTED' AND ((data_source IN (" + qmt +
            ") AND quality_status IN ('VERIFIED','QMT_ATTESTED')) OR (data_source IN (" + free +
            ") AND quality_status='SOURCE_VERIFIED'))")


def _membership(day, deadline):
    with get_engine().connect() as connection:
        with _live_announcement_reply_budget(connection, deadline=deadline, stage="research-industry-membership"):
            try:
                source_date, fallback_reason = select_industry_history_source(
                    connection, trade_date=day,
                )
            except IndustrySnapshotNotReady:
                day_end = datetime.combine(date.fromisoformat(day) + timedelta(days=1), datetime.min.time())
                prior = connection.execute(text("""
                    SELECT /*+ MAX_EXECUTION_TIME(2000) */ snapshot_date
                    FROM qmt_membership_snapshot_run
                    WHERE snapshot_date < :target
                      AND source = :source
                      AND quality_status = 'QMT_VALIDATED'
                      AND capture_mode = 'qmt_close_full_refresh'
                      AND captured_at < :day_end
                    ORDER BY snapshot_date DESC, captured_at DESC
                    LIMIT 1
                """), {"target": day, "source": PROVIDER_ID, "day_end": day_end}).scalar()
                if not prior:
                    raise
                source_date = date.fromisoformat(str(prior)[:10]).isoformat()
                fallback_reason = "RETROSPECTIVE_RESEARCH_LAST_KNOWN_QMT_SNAPSHOT"
            run, members = _exact_snapshot_contract(connection, trade_date=source_date)
    return {**run, "fallback_reason": fallback_reason}, [row for row in members if row["industry_type"] in L1_INDUSTRY_TYPES]


def _envelope(day, now, *, requested_date=None):
    payload = {"trade_date": day, "known_at": datetime.now(SHANGHAI).isoformat(timespec="seconds"),
               "input_cutoff_at": now.replace(tzinfo=SHANGHAI).isoformat(timespec="seconds"),
               "evidence_mode": "CURRENT_OBSERVATION", "status": "available"}
    if requested_date and requested_date != day:
        payload["requested_date"] = requested_date
    return payload


def _combine_complete(left, right):
    if left is None:
        return right
    return {code: {
        "stock_code": code, "short_name": right[code]["short_name"] or row["short_name"],
        "peak": max(float(row["peak"]), float(right[code]["peak"])),
        "period_amount": float(row["period_amount"]) + float(right[code]["period_amount"]),
        "last_close": right[code]["last_close"] if right[code]["last_close"] is not None else row["last_close"],
        "observations": row["observations"] + right[code]["observations"],
    } for code, row in left.items() if code in right}


def _native_partition_candidates(start, end, now, deadline):
    candidates = _read(get_engine, f"""
        SELECT /*+ MAX_EXECUTION_TIME(2000) */ trade_date,manifest_hash FROM {MANIFEST_TABLE}
        WHERE dataset=:dataset AND status='EXACT' AND strategy_eligible=1
          AND trade_date BETWEEN :start AND :end AND captured_at<=:now
        ORDER BY captured_at DESC,manifest_hash DESC LIMIT 261
    """, {"dataset":NATIVE_EVIDENCE_DATASET,"start":start,"end":end,"now":now},
        deadline=deadline,limit=260,stage="native-research-partitions")
    native_days = {}
    seen = set()
    for candidate in candidates:
        day = str(candidate["trade_date"])[:10]
        if day in seen:
            continue
        seen.add(day)
        params = {"day":day,"now":now}
        quality = _quality(params)
        ordinary = _read(get_kline_engine, f"""
            SELECT /*+ INDEX(sm_stock_kline idx_date_ktype) MAX_EXECUTION_TIME(5000) */ 1 AS n FROM sm_stock_kline
            WHERE trade_date=:day AND k_type=1 AND adjust_type=0 AND etl_sync_at<=:now AND {quality}
            LIMIT 1
        """, params,deadline=deadline,limit=1,stage="native-research-source-selection")
        if ordinary:
            continue
        native_days[day] = candidate["manifest_hash"]
    return native_days


def _load_native_partition(day, digest, *, end, now, deadline, store):
    cached = store.get(digest,"research_native_daily",day)
    with get_engine().connect() as connection:
        with _live_announcement_reply_budget(connection,deadline=deadline,stage="native-research-proof"):
            if cached is None:
                archived = load_daily_native_evidence(connection,day,decision_known_at=now,manifest_hash=digest)
                if archived is None:
                    raise ValueError("原生分区缺少对应的完整归档证明")
                manifest, completion = archived
            else:
                manifest = cached["manifest"]
                if (manifest["manifest_hash"] != digest or manifest["trade_date"] != day
                        or canonical_digest({k:v for k,v in manifest.items() if k!="manifest_hash"}) != digest
                        or datetime.fromisoformat(manifest["captured_at"]) > now):
                    raise ValueError("原生研究缓存的数据身份不一致")
                completion = load_daily_manifest_completion(connection,day,manifest=manifest,decision_known_at=now)
                if completion is None or canonical_digest(completion) != cached["completion_sha256"]:
                    raise ValueError("原生研究缓存的正式完成记录已改变")
    if cached is None:
        # Content-addressed artifacts survive API restarts and unrelated releases.
        store.get_or_put(digest,"research_native_daily",day,
                         {"manifest":manifest,"completion_sha256":canonical_digest(completion)})
    part = {
        entity["stock_code"]: {
            "stock_code":entity["stock_code"],"short_name":None,
            "close":float(entity["evidence"]["close"]),
            "peak":float(entity["evidence"]["high"]),
            "period_amount":float(entity["evidence"]["amount"]),
            "last_close":float(entity["evidence"]["close"]) if day == end else None,
            "observations":1,
        } for entity in manifest["entities"] if entity["classification"] == "TRADED"
    }
    ev = {"manifest_hash":manifest["manifest_hash"],"run_id":manifest["run_id"],
          "captured_at":manifest["captured_at"],"row_count":completion["row_count"]}
    return part, ev


def _native_partitions(start, end, now, deadline):
    native_days = _native_partition_candidates(start, end, now, deadline)
    partitions, evidence = {}, {}
    store = FormalAnalysisStore(get_engine())
    for day, digest in native_days.items():
        partitions[day], evidence[day] = _load_native_partition(
            day, digest, end=end, now=now, deadline=deadline, store=store,
        )
    return partitions, evidence


def build_seat_observation(day, *, sessions=5, horizon=1, seat=""):
    deadline = monotonic() + 25
    requested_day = day
    now, calendar = _scope(day, deadline, sessions + 11)
    day = calendar[-1]
    window = calendar[-sessions:]
    raw = _read(get_engine, """
        SELECT /*+ MAX_EXECUTION_TIME(3000) */ trade_date,stock_code,operate_name,
               a_buy_amount,a_sell_amount,reason
        FROM st_a_list_info WHERE trade_date BETWEEN :start AND :end
        ORDER BY trade_date,stock_code LIMIT 20001
    """, {"start": window[0], "end": day}, deadline=deadline, stage="seat-disclosures")
    # One issuer can appear under several listing reasons; do not add the same
    # seat disclosure repeatedly. Keep the coherent largest-gross disclosure.
    unique = {}
    for row in raw:
        code, name = str(row["stock_code"]), str(row["operate_name"] or "").strip()
        if not re.fullmatch(r"[0369][0-9]{5}", code) or not name:
            continue
        buy, sell = row["a_buy_amount"], row["a_sell_amount"]
        if buy is None or sell is None or buy < 0 or sell < 0:
            continue
        key = (str(row["trade_date"])[:10], code, name)
        normalized = {"trade_date": key[0], "stock_code": code, "seat": name,
                      "buy_amount": float(buy), "sell_amount": float(sell), "reason": str(row["reason"] or "")}
        previous = unique.get(key)
        if previous is None or (buy + sell, normalized["reason"]) > (
            previous["buy_amount"] + previous["sell_amount"], previous["reason"]
        ):
            unique[key] = normalized
    disclosures = list(unique.values())
    totals = Counter()
    for row in disclosures:
        totals[row["seat"]] += row["buy_amount"]
    options = [{"seat": name, "buy_amount": value} for name, value in totals.most_common()]
    selected = seat or (options[0]["seat"] if options else "")
    selected_rows = [row for row in disclosures if row["seat"] == selected]
    codes = sorted({row["stock_code"] for row in selected_rows})
    prices = {}
    if codes:
        clause, params = _bindings(codes, "code")
        params.update(start=window[0], end=day, now=now)
        quotes = _read(get_kline_engine, f"""
            SELECT /*+ INDEX(sm_stock_kline idx_kline_code_type_date) MAX_EXECUTION_TIME(5000) */ stock_code,short_name,trade_date,close,
                   data_source,quality_status,permission_status
            FROM sm_stock_kline WHERE stock_code IN ({clause}) AND trade_date BETWEEN :start AND :end
              AND k_type=1 AND adjust_type=0 AND etl_sync_at<=:now LIMIT 20001
        """, params, deadline=deadline, stage="seat-price-window")
        duplicates = set()
        for row in quotes:
            if not _daily_source_valid(row) or row["close"] is None or row["close"] <= 0:
                continue
            key = (str(row["trade_date"])[:10], row["stock_code"])
            if key in prices:
                duplicates.add(key)
            prices[key] = row
        for key in duplicates:
            prices.pop(key, None)
    results = []
    for row in selected_rows:
        index = calendar.index(row["trade_date"]) + horizon
        exit_day = calendar[index] if index < len(calendar) else None
        entry = prices.get((row["trade_date"], row["stock_code"]))
        exit_quote = prices.get((exit_day, row["stock_code"]))
        change = (round((float(exit_quote["close"]) / float(entry["close"]) - 1) * 100, 8)
                  if entry and exit_quote else None)
        results.append({**row, "short_name": (entry or {}).get("short_name") or row["stock_code"],
                        "exit_date": exit_day, "price_change_pct": change,
                        "observation_status": "MATURE" if change is not None else
                        "NOT_MATURE" if exit_day is None else "QUOTE_UNAVAILABLE"})
    mature = [row["price_change_pct"] for row in results if row["buy_amount"] > 0 and row["price_change_pct"] is not None]
    bounds = [("≤-5%", None, -5), ("-5%～0%", -5, 0), ("0%～5%", 0, 5), ("5%～10%", 5, 10), (">10%", 10, None)]
    buckets = [{"label": label, "count": sum((lo is None or x > lo) and (hi is None or x <= hi) for x in mature)}
               for label, lo, hi in bounds]
    subjects = {(row["trade_date"], row["stock_code"]) for row in selected_rows if row["buy_amount"] > 0}
    overlap = Counter(row["seat"] for row in disclosures if row["seat"] != selected and row["buy_amount"] > 0
                      and (row["trade_date"], row["stock_code"]) in subjects)
    return {**_envelope(day, now, requested_date=requested_day), "status": "available" if raw else "unavailable",
            "selected_seat": selected, "seats": options, "sessions": window,
            "horizon": horizon, "raw_disclosure_count": len(raw), "deduplicated_count": len(disclosures),
            "buy_amount": sum(row["buy_amount"] for row in selected_rows),
            "sell_amount": sum(row["sell_amount"] for row in selected_rows),
            "security_count": len(codes), "mature_count": len(mature),
            "mean_change_pct": mean(mature) if mature else None, "median_change_pct": median(mature) if mature else None,
            "positive_ratio_pct": sum(value > 0 for value in mature) / len(mature) * 100 if mature else None,
            "distribution": buckets, "rows": sorted(results, key=lambda row: (row["trade_date"], row["stock_code"]), reverse=True),
            "co_disclosures": [{"seat": name, "count": count} for name, count in overlap.most_common(8)],
            "method": "同日、同股、同席位取披露买卖总额最大的一条；金额属于榜单披露窗口，非已证明的单日实际成交。",
            "return_method": "披露日收盘至第N个交易日收盘的不复权价格变化；未成熟或缺行情保留未知，未计分红及费用。",
            "identity_basis": "仅为公开营业部名称；不推断操盘者身份，共同上榜不证明联动交易，价格变化不代表真实账户收益。"}


_RESEARCH_DAILY_GEN = hashlib.sha256(b"research-daily-kline-v1").hexdigest()
_RESEARCH_DAILY_STAGE = "research_daily_kline_v1"
_RESEARCH_STORE_BATCH = 32


def _research_day_fingerprints(sessions: list[str], deadline: float) -> dict[str, str]:
    if not sessions:
        return {}
    try:
        rows = _read(get_kline_engine, """
            SELECT /*+ INDEX(sm_stock_kline idx_date_ktype) MAX_EXECUTION_TIME(10000) */
                   trade_date, COUNT(*) AS cnt, MIN(id) AS min_id, MAX(id) AS max_id
            FROM sm_stock_kline
            WHERE trade_date BETWEEN :start AND :end AND k_type=1 AND adjust_type=0
            GROUP BY trade_date
        """, {"start": sessions[0], "end": sessions[-1]}, deadline=deadline, limit=len(sessions) + 16,
            stage="research-daily-fingerprint")
    except (SQLAlchemyError, TimeoutError, ValueError):
        return {}
    wanted = set(sessions)
    keys: dict[str, str] = {}
    for row in rows:
        day = str(row["trade_date"])[:10]
        cnt = int(row["cnt"] or 0)
        min_id, max_id = row.get("min_id"), row.get("max_id")
        if day in wanted and cnt > 0 and min_id is not None and max_id is not None:
            keys[day] = f"{day}:{cnt}:{int(min_id)}:{int(max_id)}"
    return keys


def _load_research_daily_kline(
    sessions: list[str],
    now: datetime,
    deadline: float,
    *,
    use_cache: bool,
    stage_prefix: str,
) -> dict[str, dict[str, list]]:
    """Load verified daily bars keyed by session -> stock_code -> [short_name, high, close, amount].

    Closed historical days reuse in-process RAM cache and persistent content-addressed
    FormalAnalysisStore entries keyed by the covering-index (cnt, min_id, max_id) fingerprint,
    so both period-drawdowns and industry-breadth share snapshots across API restarts.
    """
    from server.api.routers.hot_data import _cache_get, _cache_set

    today_str = now.date().isoformat()
    by_day: dict[str, dict[str, list]] = {}
    missing: list[str] = []
    for session in sessions:
        if use_cache and session < today_str:
            cached = _cache_get(f"research-daily-day:{session}", ttl_seconds=86400)
            if cached is not None:
                by_day[session] = cached
                continue
        missing.append(session)

    store: FormalAnalysisStore | None = None
    unit_keys: dict[str, str] = {}
    closed_missing = [session for session in missing if use_cache and session < today_str]
    if closed_missing:
        unit_keys = _research_day_fingerprints(closed_missing, deadline)
        if unit_keys:
            store = FormalAnalysisStore(get_engine())
            key_to_session = {unit_key: session for session, unit_key in unit_keys.items()}
            ordered_keys = [unit_keys[s] for s in closed_missing if s in unit_keys]
            loaded: dict[str, object] = {}
            try:
                for offset in range(0, len(ordered_keys), _RESEARCH_STORE_BATCH):
                    chunk = ordered_keys[offset:offset + _RESEARCH_STORE_BATCH]
                    loaded.update(store.get_many(_RESEARCH_DAILY_GEN, _RESEARCH_DAILY_STAGE, chunk))
            except (FormalAnalysisStoreError, SQLAlchemyError, ValueError):
                loaded = {}
            for unit_key, payload in loaded.items():
                session = key_to_session.get(unit_key)
                if session and isinstance(payload, dict):
                    by_day[session] = payload
                    _cache_set(f"research-daily-day:{session}", payload)
            missing = [session for session in missing if session not in by_day]

    for session in missing:
        clause, params = _bindings([session], "day")
        params.update(now=now)
        quality = _quality(params)
        quotes = _read(get_kline_engine, f"""
            SELECT /*+ INDEX(sm_stock_kline idx_date_ktype) MAX_EXECUTION_TIME(20000) */
                   trade_date, stock_code, short_name, high, close, amount
            FROM sm_stock_kline WHERE trade_date IN ({clause}) AND k_type=1 AND adjust_type=0
              AND etl_sync_at<=:now AND close>0 AND {quality}
            LIMIT 8001
        """, params, deadline=deadline, limit=8000, stage=f"{stage_prefix}:{session}")
        day_rows: dict[str, list] = {}
        day_dups: set[str] = set()
        for row in quotes:
            if str(row["trade_date"])[:10] != session:
                continue
            code = str(row["stock_code"])
            if code in day_dups:
                continue
            if code in day_rows:
                day_dups.add(code)
                day_rows.pop(code, None)
                continue
            close = float(row["close"])
            if not math.isfinite(close) or close <= 0:
                continue
            raw_high = row.get("high")
            high = float(raw_high) if raw_high is not None and math.isfinite(float(raw_high)) else None
            raw_amt = row.get("amount")
            amount = float(raw_amt) if raw_amt is not None and math.isfinite(float(raw_amt)) else None
            short_name = str(row["short_name"]) if row.get("short_name") is not None else None
            day_rows[code] = [short_name, high, close, amount]
        by_day[session] = day_rows
        if use_cache and session < today_str and day_rows:
            _cache_set(f"research-daily-day:{session}", day_rows)
            if store is not None and session in unit_keys:
                try:
                    store.get_or_put(_RESEARCH_DAILY_GEN, _RESEARCH_DAILY_STAGE, unit_keys[session], day_rows)
                except (FormalAnalysisStoreError, SQLAlchemyError, ValueError):
                    pass
    return by_day


def build_period_drawdowns(day, *, start, tmt=False):
    deadline = monotonic() + 110
    requested_day = day
    now, calendar = _scope(day, deadline, 260)
    day = calendar[-1]
    start = date.fromisoformat(start).isoformat()
    window = [value for value in calendar if value >= start]
    if start > day or not window or (date.fromisoformat(day) - date.fromisoformat(start)).days > 365:
        raise ValueError("区间必须位于所选日之前的一年内")

    native_days = _native_partition_candidates(window[0], day, now, deadline)
    native_evidence = {}
    native_store = FormalAnalysisStore(get_engine()) if native_days else None
    is_mysql = getattr(get_kline_engine().dialect, "name", "") == "mysql"
    ordinary_sessions = [session for session in window if session not in native_days]
    by_day = _load_research_daily_kline(
        ordinary_sessions, now, deadline, use_cache=is_mysql, stage_prefix="period-drawdown-batch",
    )
    aggregate = None
    for session in window:
        if session in native_days:
            native_part, ev = _load_native_partition(
                session, native_days[session], end=day, now=now, deadline=deadline, store=native_store,
            )
            native_evidence[session] = ev
            current = native_part
        else:
            raw_day = by_day.get(session) or {}
            current = {
                code: {
                    "stock_code": code,
                    "short_name": vals[0] if session == day else None,
                    "peak": float(vals[1]),
                    "period_amount": float(vals[3]),
                    "last_close": float(vals[2]) if session == day else None,
                    "observations": 1,
                }
                for code, vals in raw_day.items()
                if vals[1] is not None and float(vals[1]) >= float(vals[2])
                and vals[3] is not None and float(vals[3]) >= 0
            }
        # Intersect complete partitions; missing bars never become zero returns.
        aggregate = _combine_complete(aggregate, current)
    rows = sorted((aggregate or {}).values(), key=lambda row: (-row["period_amount"], row["stock_code"]))
    complete_sample = len(rows)
    ranked = rows[:100]
    membership = {}
    membership_date = None
    if tmt:
        run, members = _membership(day, deadline)
        membership_date = str(run.get("trade_date") or day)[:10]
        membership = {row["stock_code"]: row["industry_name"] for row in members}
        ranked = [row for row in ranked if any(name in membership.get(row["stock_code"], "") for name in ("电子", "计算机", "通信", "传媒"))]
    output = [{"stock_code": row["stock_code"], "short_name": row["short_name"],
               "peak": float(row["peak"]), "price": float(row["last_close"]),
               "period_amount": float(row["period_amount"]), "observations": row["observations"],
               "drawdown_pct": (float(row["peak"]) - float(row["last_close"])) / float(row["peak"]) * 100,
               "industry": membership.get(row["stock_code"])} for row in ranked if row["last_close"] is not None]
    output.sort(key=lambda row: (-row["drawdown_pct"], row["stock_code"]))
    coverage_note = "只使用窗口内每个交易日都有已核验不复权日线的股票；新上市、停牌或缺行情的非完整窗口样本不参与排序。"
    if tmt and membership_date and membership_date != day:
        coverage_note += f" {day}当日QMT行业快照尚未发布，TMT行业成分沿用{membership_date}已核验快照（无未来数据）。"
    return {**_envelope(day, now, requested_date=requested_day), "status":"available" if complete_sample else "unavailable",
            "start_date": start, "session_count": len(window), "tmt": tmt, "native_partitions":native_evidence,
            "complete_sample_count": complete_sample, "liquidity_top_count": min(100, complete_sample), "rows": output,
            "method": "完整窗口样本按区间成交额取前100，再按当日QMT一级行业筛选TMT；(区间最高价－所选收盘价)/区间最高价。",
            "coverage_note": coverage_note}


BREADTH_GROUPS = (
    ("科技与自主可控", ("电子", "计算机", "传媒", "通信")),
    ("复苏线", ("国防军工", "电力设备", "房地产", "建筑装饰", "银行", "非银金融", "医药生物",
                "家用电器", "食品饮料", "汽车", "美容护理", "商贸零售", "社会服务",
                "交通运输", "纺织服饰", "轻工制造", "机械设备")),
    ("公共事业", ("公用事业", "环保")),
    ("周期品", ("建筑材料", "基础化工", "煤炭", "石油石化", "有色金属", "钢铁", "农林牧渔")),
    ("其它", ("综合",)),
)
_BREADTH_RANK = {
    name: (g_idx, i_idx, group_name)
    for g_idx, (group_name, names) in enumerate(BREADTH_GROUPS)
    for i_idx, name in enumerate(names)
}
_INDUSTRY_PREFIX_RE = re.compile(r"^(?:1000SW1|SW2021|SW1|申万一级|一级行业)[-\s_]*")
_INDUSTRY_SUFFIX_RE = re.compile(r"(?:\(申万\)|（申万）)$")


def _short_industry_name(name: str) -> str:
    cleaned = _INDUSTRY_PREFIX_RE.sub("", str(name or "").strip())
    return _INDUSTRY_SUFFIX_RE.sub("", cleaned).strip() or str(name or "").strip()


def _order_breadth_columns(industry_members):
    entries = []
    for (code, name), codes in industry_members.items():
        short = _short_industry_name(name)
        g_idx, i_idx, group_name = _BREADTH_RANK.get(short, (len(BREADTH_GROUPS) - 1, 999, "其它"))
        entries.append((g_idx, i_idx, code, {
            "industry_code": code, "industry_name": name, "short_name": short,
            "group": group_name, "member_count": len(codes),
        }))
    entries.sort(key=lambda item: (item[0], item[1], item[2]))
    columns = [item[3] for item in entries]
    grouped = []
    for col in columns:
        if not grouped or grouped[-1]["name"] != col["group"]:
            grouped.append({"name": col["group"], "industries": []})
        grouped[-1]["industries"].append({
            "industry_code": col["industry_code"], "industry_name": col["industry_name"],
            "short_name": col["short_name"],
        })
    return columns, grouped


def _load_breadth_closes(calendar: list[str], now: datetime, deadline: float, *, use_cache: bool) -> tuple[dict[str, dict[str, float]], dict[str, dict]]:
    from server.api.routers.hot_data import _cache_set

    today_str = now.date().isoformat()
    raw_days = _load_research_daily_kline(
        calendar, now, deadline, use_cache=use_cache, stage_prefix="industry-breadth-batch",
    )
    by_day: dict[str, dict[str, float]] = {
        session: {code: float(vals[2]) for code, vals in (raw_days.get(session) or {}).items()}
        for session in calendar
    }

    # Reuse certified native daily archive partitions for historical dates where
    # sm_stock_kline has no ordinary verified rows (same contract as period-drawdowns).
    empty_days = [session for session in calendar if not by_day.get(session)]
    native_evidence: dict[str, dict] = {}
    if empty_days:
        native_days = _native_partition_candidates(empty_days[0], empty_days[-1], now, deadline)
        store = FormalAnalysisStore(get_engine()) if native_days else None
        for session in empty_days:
            digest = native_days.get(session)
            if not digest:
                continue
            part, ev = _load_native_partition(
                session, digest, end=empty_days[-1], now=now, deadline=deadline, store=store,
            )
            closes = {code: float(row["close"]) for code, row in part.items() if float(row["close"]) > 0}
            if closes:
                by_day[session] = closes
                native_evidence[session] = ev
                if use_cache and session < today_str:
                    _cache_set(
                        f"research-daily-day:{session}",
                        {code: [None, float(row["peak"]), float(row["close"]), float(row["period_amount"])] for code, row in part.items() if float(row["close"]) > 0},
                    )
    return by_day, native_evidence


def build_industry_breadth(day, *, period=30, days=25):
    deadline = monotonic() + 110
    requested_day = day
    now, calendar = _scope(day, deadline, period + days - 1)
    day = calendar[-1]
    if len(calendar) < period:
        raise ValueError("均线所需交易日历不完整")
    n_sessions = len(calendar)
    run, members = _membership(day, deadline)
    industry_members = defaultdict(set)
    stock_industries = defaultdict(set)
    for row in members:
        ind_key = (row["industry_code"], row["industry_name"])
        industry_members[ind_key].add(row["stock_code"])
        stock_industries[row["stock_code"]].add(ind_key)

    is_mysql = getattr(get_kline_engine().dialect, "name", "") == "mysql"
    by_day, native_evidence = _load_breadth_closes(calendar, now, deadline, use_cache=is_mysql)

    prices = {}
    for idx, session in enumerate(calendar):
        for code, close in by_day.get(session, {}).items():
            series = prices.get(code)
            if series is None:
                series = [None] * n_sessions
                prices[code] = series
            series[idx] = close

    columns, groups = _order_breadth_columns(industry_members)
    col_index = {(col["industry_code"], col["industry_name"]): i for i, col in enumerate(columns)}
    n_cols = len(columns)
    target_indices = list(range(period - 1, n_sessions))
    day_sample = {t: 0 for t in target_indices}
    day_above = {t: 0 for t in target_indices}
    ind_sample = {t: [0] * n_cols for t in target_indices}
    ind_above = {t: [0] * n_cols for t in target_indices}

    for code, series in prices.items():
        col_ids = [col_index[k] for k in stock_industries.get(code, ()) if k in col_index]
        missing = sum(1 for v in series[:period] if v is None)
        for t in target_indices:
            if t >= period:
                if series[t] is None:
                    missing += 1
                if series[t - period] is None:
                    missing -= 1
            if missing == 0:
                above = series[t] > sum(series[t - period + 1:t + 1]) / period
                day_sample[t] += 1
                if above:
                    day_above[t] += 1
                for cid in col_ids:
                    ind_sample[t][cid] += 1
                    if above:
                        ind_above[t][cid] += 1

    matrix = []
    for t in reversed(target_indices):
        values = []
        counts = []
        valid_values = []
        for cid in range(n_cols):
            sample_n = ind_sample[t][cid]
            above_n = ind_above[t][cid]
            counts.append([above_n, sample_n])
            if sample_n:
                pct = above_n / sample_n * 100
                values.append(round(pct, 2))
                valid_values.append(pct)
            else:
                values.append(None)
        total_heat = round(sum(valid_values), 2) if valid_values else None
        avg_breadth = round(sum(valid_values) / len(valid_values), 2) if valid_values else None
        s_count = day_sample[t]
        a_count = day_above[t]
        matrix.append({
            "trade_date": calendar[t],
            "average_breadth": avg_breadth,
            "total_heat": total_heat,
            "sample_count": s_count,
            "above_count": a_count,
            "breadth_pct": a_count / s_count * 100 if s_count else None,
            "values": values,
            "counts": counts,
        })

    latest_t = target_indices[-1]
    latest_row = matrix[0]
    rows = []
    for cid, col in enumerate(columns):
        sample_n = ind_sample[latest_t][cid]
        above_n = ind_above[latest_t][cid]
        rows.append({
            "industry_code": col["industry_code"], "industry_name": col["industry_name"],
            "short_name": col["short_name"], "group": col["group"],
            "member_count": col["member_count"], "sample_count": sample_n, "above_count": above_n,
            "breadth_pct": above_n / sample_n * 100 if sample_n else None,
        })
    rows.sort(key=lambda row: (row["breadth_pct"] is None, -(row["breadth_pct"] or 0), row["industry_code"]))
    membership_date = str(run.get("trade_date") or day)[:10]
    fallback_reason = str(run.get("fallback_reason") or "")
    basis = (
        "按申万一级行业主线分组展示近N个交易日均线宽度热力图，默认30日均线；行业成分采用观察日QMT一级行业快照。"
        if membership_date == day and not fallback_reason
        else f"按申万一级行业主线分组展示近N个交易日均线宽度热力图，默认30日均线；{day}当日QMT行业快照尚未发布，已沿用{membership_date}已核验QMT一级行业快照（无未来数据）。"
    )
    return {
        **_envelope(day, now, requested_date=requested_day),
        "period": period, "days": len(matrix), "requested_days": days,
        "sample_count": latest_row["sample_count"], "above_count": latest_row["above_count"],
        "breadth_pct": latest_row["breadth_pct"],
        "average_breadth": latest_row["average_breadth"], "total_heat": latest_row["total_heat"],
        "membership_hash": run["industry_hash"], "membership_captured_at": run["captured_at"],
        "membership_snapshot_date": membership_date, "membership_fallback_reason": fallback_reason,
        "native_partitions": native_evidence,
        "groups": groups, "columns": columns, "matrix": matrix, "rows": rows,
        "method": "收盘价严格高于含当日在内的N个交易日收盘价均值；行业宽度=站上均线数/有效成员数×100；总热度=各有效行业宽度之和，平均(宽度指数)=总热度/有效行业数。",
        "reconstruction_basis": basis,
    }


def _serve(builder, *args, cache_seconds=120, **kwargs):
    from server.api.routers.hot_data import _cache_get, _cache_set

    key = "research-tools:" + builder.__name__ + json.dumps([args, kwargs], sort_keys=True)
    cached = _cache_get(key, ttl_seconds=cache_seconds) if cache_seconds > 0 else None
    if cached is not None:
        return cached
    try:
        result = builder(*args, **kwargs)
        if result.get("status") == "available" and cache_seconds > 0:
            _cache_set(key, result)
        return result
    except ValueError as exc:
        raise HTTPException(422, detail=str(exc)) from exc
    except (SQLAlchemyError, RuntimeError, TimeoutError, requests.RequestException) as exc:
        msg = str(exc).strip()[:200] or "研究数据服务暂不可用，请稍后重试"
        raise HTTPException(503, detail=msg) from exc


@router.get("/research/seat-observation")
def seat_observation(day: str = Query(alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$"),
                     sessions: int = Query(5, ge=5, le=10), horizon: int = Query(1, ge=1, le=10),
                     seat: str = Query("", max_length=160)):
    return _serve(build_seat_observation, day, sessions=sessions, horizon=horizon, seat=seat)


@router.get("/research/period-drawdowns")
def period_drawdowns(day: str = Query(alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$"),
                     start: str = Query(pattern=r"^\d{4}-\d{2}-\d{2}$"), tmt: bool = False):
    return _serve(build_period_drawdowns, day, start=start, tmt=tmt)


@router.get("/research/industry-breadth")
def industry_breadth(day: str = Query(alias="date", pattern=r"^\d{4}-\d{2}-\d{2}$"),
                     period: int = Query(30, ge=20, le=30),
                     days: int = Query(25, ge=1, le=35)):
    return _serve(build_industry_breadth, day, period=period, days=days)
