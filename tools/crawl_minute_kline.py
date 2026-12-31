#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
分钟数据爬取脚本
================
从 push2delay 获取正式股票目录的分钟K线和分钟资金流向。

用法:
  python tools/crawl_minute_kline.py --type stock    # 个股分钟K线
  python tools/crawl_minute_kline.py --type flow     # 分钟资金流向
  python tools/crawl_minute_kline.py --type stock --trade-date 2026-09-11
"""

import argparse
import hashlib
import json
import os
import random
import re
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from datetime import date, datetime, timedelta, time as wall_time
from decimal import Decimal, InvalidOperation
from functools import partial
from pathlib import Path
from urllib.parse import urlencode

import numpy as np
import pandas as pd
import requests
from sqlalchemy import bindparam, text
from sqlalchemy.engine import Connection

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.common.batch_db import create_batch_engine, quote_identifier, routed_read_engine, write_frame
from server.common.kline_data import get_kline_engine
from server.common.minute_data import get_minute_engine
from server.common.authoritative_market_clock import PRODUCTION_TIMEZONE, authoritative_closed_trade_date
from server.common.qmt_stock_catalog import load_target_stock_catalog
from server.common.verified_daily_market_truth import (
    VERIFIED_FREE_DAILY_ROW_SOURCES,
    VerifiedDailyMarketBlocked,
    load_verified_daily_market_truth,
)
from server.common.mysql_lock import (
    STOCK_MINUTE_FREEZE_LOCK_NAME,
    mysql_named_lock,
    supersede_overlapping_qmt_minute_forward_receipts,
)


def _is_trade_day(engine, day: datetime | None = None) -> bool:
    day = day or datetime.now()
    try:
        with engine.connect() as conn:
            count = conn.execute(
                text(
                    """
                    SELECT COUNT(*)
                    FROM si_trade_calendar
                    WHERE trade_date = :d
                      AND trade_status = 1
                    """
                ),
                {"d": day.strftime("%Y-%m-%d")},
            ).scalar()
        return bool(count)
    except Exception as exc:
        raise RuntimeError("authoritative trade calendar unavailable") from exc


def is_trading_time(engine, now: datetime | None = None) -> bool:
    now = now or datetime.now()
    if not _is_trade_day(engine, now):
        return False
    current = now.hour * 100 + now.minute
    return (925 <= current <= 1135) or (1255 <= current <= 1505)


def _env_float(name: str, default: str) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return float(default)


def _env_int(name: str, default: str) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return int(default)


DELAY = _env_float("MINUTE_REQUEST_DELAY", "0.5")
JITTER = _env_float("MINUTE_REQUEST_JITTER", "0.3")
BATCH_EVERY = _env_int("MINUTE_BATCH_EVERY", "100")
BATCH_PAUSE = _env_float("MINUTE_BATCH_PAUSE", "20")
FETCH_ATTEMPTS = _env_int("MINUTE_FETCH_ATTEMPTS", "3")
RETRY_DELAY = _env_float("MINUTE_RETRY_DELAY", "1.0")
# Each lane retains bounded request retries and its own request/batch pacing.
# Receipt validity follows actual source times and writes, not elapsed runtime.
FETCH_WORKERS = 6
# Six paced lanes took 18+ minutes per 15-minute intraday refresh, before
# publication. Keep per-lane pacing and a bounded queue for the live sweep.
INTRADAY_FLOW_WORKERS = 12

FLOW_TABLE = "sm_stock_capital_flow_min"
FLOW_PUBLISH_CODES = 64
FLOW_PUBLISH_ROWS = FLOW_PUBLISH_CODES * 240
FLOW_STAGE_BUFFER_ROWS = 20000
FLOW_PUBLISH_SECONDS = 15 * 60
FLOW_WRITE_COLUMNS = (
    "stock_code",
    "trade_time",
    "main_net_inflow",
    "max_net_inflow",
    "lg_net_inflow",
    "mid_net_inflow",
    "sm_net_inflow",
    "snapshot_at",
    "etl_sync_at",
    "source_time",
    "received_at",
    "data_source",
)
RESULT_SCHEMA = "probiga.public-minute-collection.v2"
PUBLIC_MINUTE_TASKS = {
    "intraday_minute_kline": "stock", "intraday_minute_flow": "flow",
    "stock_minute": "stock", "stock_minute_flow": "flow",
}
DATASET_TABLES = {"stock": "sm_stock_minute", "flow": FLOW_TABLE}
VALUE_FIELDS = {
    "stock": ("price", "avg_price", "change", "change_pct", "volume", "amount"),
    "flow": ("main_net_inflow", "max_net_inflow", "lg_net_inflow", "mid_net_inflow", "sm_net_inflow"),
}
MINUTE_GRID = tuple(
    (datetime(2000, 1, 1, hour, minute) + timedelta(minutes=offset)).strftime("%H:%M")
    for hour, minute in ((9, 31), (13, 1)) for offset in range(120)
)
RESULT_REPLAY_BUDGET = 24000
SOURCE_DELAY_BUDGET_SECONDS = 180
PUBLIC_MINUTE_SOURCE = "east_push2delay"
TENCENT_MINUTE_SOURCE = "tencent_minute"
PUBLIC_MINUTE_PROVIDER = "eastmoney.push2delay+tencent.minute"
EASTMONEY_PUSH2DELAY_HOST = "push2delay.eastmoney.com"
EASTMONEY_PUSH2DELAY_EDGE_IP = os.environ.get(
    "PROBIGA_EASTMONEY_PUSH2DELAY_EDGE_IP",
    "61.129.129.48",
)
TENCENT_MINUTE_URL = (
    "https://web.ifzq.gtimg.cn/appstock/app/minute/query"
)
TENCENT_MINUTE_MAX_CARRIED_RATIO = 0.10


class MinuteSourceError(ValueError):
    """One symbol is unproven; never retry it against another exchange."""


def _now() -> datetime:
    return datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None, microsecond=0)


def _digest(value) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=True, allow_nan=False).encode()).hexdigest()


def _number(value, *, positive=False, nonnegative=False) -> Decimal:
    try:
        if value is None or isinstance(value, bool) or str(value).strip() in {"", "-"}:
            raise ValueError()
        result = Decimal(str(value))
        if not result.is_finite() or abs(result) >= Decimal("1e20") or result.as_tuple().exponent < -12:
            raise ValueError()
        if positive and result <= 0 or nonnegative and result < 0:
            raise ValueError()
        return result
    except (InvalidOperation, TypeError, ValueError):
        raise MinuteSourceError("INVALID_VALUE") from None


def _canonical_row(row, kind):
    values = []
    for field in VALUE_FIELDS[kind]:
        value = row.get(field)
        if kind == "stock" and field == "avg_price" and value is None:
            values.append(None)
            continue
        number = _number(value, positive=field in {"price", "avg_price"},
                         nonnegative=field in {"volume", "amount"})
        # Existing target columns are DECIMAL(50,6). Reject lossy publication;
        # never round an unproven source value into the persisted digest.
        if number != number.quantize(Decimal("0.000001")):
            raise MinuteSourceError("INVALID_PERSISTED_PRECISION")
        values.append(str(number.normalize()) if number else "0")
    stamp = datetime.fromisoformat(str(row["trade_time"]))
    return [str(row["stock_code"]), stamp.strftime("%Y-%m-%d %H:%M"), *values]


def _code_rows_digest(rows, kind):
    return _digest([_canonical_row(row, kind) for row in rows])

def _new_minute_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept": "*/*",
        "Referer": "https://quote.eastmoney.com/",
    })
    session.trust_env = False
    session.verify = True
    return session


def _fetch_flow_payload_via_resolved_edge(params: dict[str, str]) -> dict:
    """Fetch minute flow from the provider edge with a hard subprocess timeout."""

    endpoint = (
        f"https://{EASTMONEY_PUSH2DELAY_HOST}"
        "/api/qt/stock/fflow/kline/get"
    )
    command = [
        os.environ.get("PROBIGA_CURL_BINARY", "curl"),
        "--silent",
        "--show-error",
        "--fail",
        "--compressed",
        "--max-time",
        "10",
        "--max-filesize",
        "2097152",
        "-H",
        "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
        "-H",
        "Accept: */*",
        "-H",
        "Referer: https://quote.eastmoney.com/",
        "--resolve",
        f"{EASTMONEY_PUSH2DELAY_HOST}:443:{EASTMONEY_PUSH2DELAY_EDGE_IP}",
        f"{endpoint}?{urlencode(params)}",
    ]
    try:
        completed = subprocess.run(
            command,
            capture_output=True,
            timeout=12,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise MinuteSourceError("SOURCE_UNAVAILABLE") from exc
    if completed.returncode != 0:
        raise MinuteSourceError("SOURCE_UNAVAILABLE")
    if not completed.stdout or len(completed.stdout) > 2_097_152:
        raise MinuteSourceError("INVALID_PAYLOAD")
    try:
        payload = json.loads(completed.stdout)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise MinuteSourceError("INVALID_PAYLOAD") from exc
    if not isinstance(payload, dict):
        raise MinuteSourceError("INVALID_PAYLOAD")
    return payload


def _fetch_native_minutes(code, market, *, session, trade_date, kind):
    if type(market) is not int or market not in {0, 1, 90}:
        raise MinuteSourceError("INVALID_MARKET")
    endpoint = "kline" if kind == "stock" else "fflow/kline"
    params = {
        "secid": f"{market}.{code}", "klt": "1", "fqt": "1",
        "fields1": "f1,f2,f3,f4,f5,f6,f7",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
        "lmt": "300", "end": date.fromisoformat(trade_date).strftime("%Y%m%d"),
    }
    if kind == "flow":
        payload = _fetch_flow_payload_via_resolved_edge(
            {str(key): str(value) for key, value in params.items()}
        )
    else:
        try:
            response = session.get(
                f"https://push2delay.eastmoney.com/api/qt/stock/{endpoint}/get",
                params=params,
                timeout=10,
            )
            response.raise_for_status()
        except requests.RequestException:
            return None
        try:
            payload = response.json()
        except ValueError:
            raise MinuteSourceError("INVALID_PAYLOAD") from None
        if not isinstance(payload, dict):
            raise MinuteSourceError("INVALID_PAYLOAD")
    data = payload.get("data")
    if data is None:
        return None
    if (
        not isinstance(data, dict) or data.get("code") != code
        or type(data.get("market")) is not int or data["market"] != market
    ):
        raise MinuteSourceError("WRONG_IDENTITY")
    rows = data.get("klines")
    if rows is None:
        return None
    if not isinstance(rows, list) or len(rows) > 300 or any(
        not isinstance(row, str) or len(row) > 1024 for row in rows
    ):
        raise MinuteSourceError("INVALID_PAYLOAD")
    return rows


def fetch_minute_kline(code: str, market: int, *, session, trade_date: str):
    rows = _fetch_native_minutes(
        code,
        market,
        session=session,
        trade_date=trade_date,
        kind="stock",
    )
    if rows:
        return rows
    return _fetch_tencent_minutes(
        code,
        market,
        session=session,
        trade_date=trade_date,
    )


def fetch_minute_flow(code: str, market: int, *, session, trade_date: str):
    return _fetch_native_minutes(code, market, session=session, trade_date=trade_date, kind="flow")


def _tencent_minute_symbol(code: str) -> str:
    if code.startswith("6"):
        return "sh" + code
    if code.startswith(("4", "8", "92")):
        return "bj" + code
    return "sz" + code


def _fetch_tencent_minutes(code: str, market: int, *, session, trade_date):
    """Build the exact public 240-minute grid from cumulative Tencent data."""
    if type(market) is not int or market not in {0, 1}:
        return None
    symbol = _tencent_minute_symbol(code)
    try:
        response = session.get(
            TENCENT_MINUTE_URL,
            params={"code": symbol},
            timeout=10,
        )
        response.raise_for_status()
        payload = response.json()
    except (requests.RequestException, ValueError):
        return None
    data = (payload.get("data") or {}).get(symbol) or {}
    minute_data = data.get("data") or {}
    if str(minute_data.get("date") or "") != trade_date.replace("-", ""):
        return None
    raw_rows = minute_data.get("data")
    if not isinstance(raw_rows, list) or not raw_rows or len(raw_rows) > 400:
        return None
    quotes = (data.get("qt") or {}).get(symbol) or []
    if not isinstance(quotes, list) or len(quotes) <= 4:
        return None
    try:
        pre_close = _number(quotes[4], positive=True)
    except MinuteSourceError:
        return None
    observed = {}
    for raw in raw_rows:
        if not isinstance(raw, str):
            return None
        parts = raw.split()
        if len(parts) < 4:
            return None
        minute, price, volume, amount = parts[:4]
        if len(minute) != 4 or not minute.isdigit():
            return None
        try:
            observed[minute] = (
                _number(price, positive=True),
                _number(volume, nonnegative=True),
                _number(amount, nonnegative=True),
            )
        except MinuteSourceError:
            return None
    target = date.fromisoformat(trade_date)
    last = None
    carried = 0
    rows = []
    for minute in MINUTE_GRID:
        value = observed.get(minute.replace(":", ""))
        if value is not None:
            last = value
        elif last is not None:
            value = last
            carried += 1
        else:
            return None
        stamp = datetime.combine(
            target,
            datetime.strptime(minute, "%H:%M").time(),
        )
        price, volume, amount = value
        change = price - pre_close
        rows.append(
            {
                "trade_time": stamp,
                "price": price,
                "avg_price": None,
                "volume": volume * 100,
                "amount": amount,
                "change": change,
                "change_pct": change / pre_close * 100,
            }
        )
    if carried / len(rows) > TENCENT_MINUTE_MAX_CARRIED_RATIO:
        return None
    return {
        "source": TENCENT_MINUTE_SOURCE,
        "pre_close": pre_close,
        "carried_minutes": carried,
        "rows": rows,
    }


def fetch_with_retries(fetcher, code: str, market: int):
    """Retry one stock without turning a transient source miss into stale data."""
    attempts = max(1, int(FETCH_ATTEMPTS))
    for attempt in range(attempts):
        try:
            rows = fetcher(code, market)
        except MinuteSourceError as exc:
            if str(exc) != "SOURCE_UNAVAILABLE" or attempt + 1 == attempts:
                raise
            rows = None
        if rows:
            return rows
        if attempt < attempts - 1:
            time.sleep(RETRY_DELAY * (attempt + 1))
    return None


@contextmanager
def _minute_fetch_workers(codes: list[tuple[str, int]], fetcher, workers=FETCH_WORKERS):
    """Bound HTTP work and result memory; the consumer alone stages/publishes."""
    local = threading.local()
    stop = threading.Event()
    sessions = []
    session_lock = threading.Lock()

    def fetch(code, market):
        if stop.is_set():
            return code, None, _now()
        if not hasattr(local, "session"):
            local.session = _new_minute_session()
            local.count = 0
            with session_lock:
                sessions.append(local.session)
        try:
            rows = fetch_with_retries(
                lambda stock, exchange: fetcher(stock, exchange, session=local.session),
                code, market,
            )
        except MinuteSourceError as exc:
            rows = exc
        # This is the actual completed source request, before lane pacing or
        # the main thread's result queue/stage latency can make an old bar new.
        captured_at = _now()
        local.count += 1
        stop.wait(DELAY + random.uniform(0, JITTER))
        if BATCH_EVERY > 0 and local.count % BATCH_EVERY == 0:
            stop.wait(BATCH_PAUSE + random.uniform(0, 5))
        return code, rows, captured_at

    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="minute-http")
    pending = set()
    remaining = iter(codes)

    def results():
        while True:
            while len(pending) < workers * 2:
                item = next(remaining, None)
                if item is None:
                    break
                pending.add(pool.submit(fetch, *item))
            if not pending:
                return
            completed, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in completed:
                pending.remove(future)
                yield future.result()

    try:
        yield results()
    finally:
        stop.set()
        pool.shutdown(wait=True, cancel_futures=True)
        for session in sessions:
            session.close()


def _parse_minutes(code, klines, *, trade_date, kind):
    target = date.fromisoformat(trade_date)
    rows = []
    seen = set()
    source = PUBLIC_MINUTE_SOURCE
    if isinstance(klines, dict):
        if kind != "stock" or klines.get("source") != TENCENT_MINUTE_SOURCE:
            raise MinuteSourceError("INVALID_PAYLOAD")
        source = TENCENT_MINUTE_SOURCE
        for raw in klines.get("rows") or []:
            row = dict(raw)
            row.update(
                stock_code=code,
                trade_date=trade_date,
                _source=source,
            )
            rows.append(row)
        return sorted(rows, key=lambda row: row["trade_time"])
    for line in klines:
        parts = line.split(",")
        if len(parts) < (11 if kind == "stock" else 6):
            raise MinuteSourceError("INVALID_PAYLOAD")
        try:
            stamp = datetime.strptime(parts[0], "%Y-%m-%d %H:%M")
        except ValueError:
            raise MinuteSourceError("WRONG_DATE") from None
        if stamp.date() != target:
            continue
        if stamp.strftime("%H:%M") not in MINUTE_GRID or stamp in seen:
            raise MinuteSourceError("INVALID_MINUTE_GRID")
        seen.add(stamp)
        row = {
            "stock_code": code,
            "trade_time": stamp,
            "_source": source,
        }
        if kind == "stock":
            opening, price, high, low = (_number(value, positive=True) for value in parts[1:5])
            if not low <= opening <= high or not low <= price <= high:
                raise MinuteSourceError("INVALID_VALUE")
            _number(parts[7], nonnegative=True)
            _number(parts[10], nonnegative=True)
            row.update({
                "trade_date": trade_date, "price": price, "avg_price": None,
                "volume": _number(parts[5], nonnegative=True) * 100,
                "amount": _number(parts[6], nonnegative=True),
                "change_pct": _number(parts[8]), "change": _number(parts[9]),
            })
        else:
            row.update({
                field: _number(parts[index])
                for field, index in zip(VALUE_FIELDS["flow"], (1, 5, 4, 3, 2))
            })
        rows.append(row)
    return sorted(rows, key=lambda row: row["trade_time"])


def parse_kline(code: str, klines: list[str], *, trade_date: str):
    return _parse_minutes(code, klines, trade_date=trade_date, kind="stock")


def parse_flow(code: str, klines: list[str], *, trade_date: str):
    return _parse_minutes(code, klines, trade_date=trade_date, kind="flow")


def catalog_stock_codes(catalog, codes):
    members = {row["stock_code"]: row["qmt_code"] for row in catalog.members}
    return [
        (code, {"SH": 1, "SZ": 0, "BJ": 0}[members[code].rsplit(".", 1)[1]])
        for code in codes
    ]


def verified_no_trade_codes(engine, catalog, *, trade_date, decision_known_at):
    """Only an independently replayed full-market publication exempts a code."""
    from server.common.qmt_datadir_daily_coverage import load_daily_manifest
    manifest = load_daily_manifest(engine, trade_date, decision_known_at=decision_known_at)
    if manifest is not None:
        if manifest["catalog_member_set_hash"] != catalog.member_set_hash:
            raise ValueError("daily no-trade proof catalog content differs")
        codes = {item["stock_code"] for item in manifest["entities"]
                 if item["classification"] in {"NO_TRADE", "NOT_LISTED", "DELISTED", "ISOLATED_UNVERIFIED"}
                 or (item["classification"] == "TRADED"
                     and Decimal(item["evidence"]["volume"]) == 0
                     and Decimal(item["evidence"]["amount"]) == 0)}
        return codes, {
            "proof_provider": "qmt_datadir", "receipt_id": manifest["manifest_hash"],
            "truth_hash": manifest["manifest_hash"], "target_date": trade_date,
            "code_count": len(manifest["entities"]), "no_trade_count": len(codes),
        }
    try:
        with engine.connect() as connection:
            truth = load_verified_daily_market_truth(
                connection,
                start_date=trade_date,
                end_date=trade_date,
                decision_known_at=decision_known_at,
            )
            if (
                truth.catalog_batch_id != catalog.batch_id
                or truth.catalog_manifest_hash != catalog.manifest_hash
            ):
                return set(), None
            source_tokens = {
                f"source_{index}": source
                for index, source in enumerate(
                    sorted(VERIFIED_FREE_DAILY_ROW_SOURCES)
                )
            }
            rows = connection.execute(
                text(
                    "SELECT stock_code FROM sm_stock_kline "
                    "WHERE trade_date=:trade_date AND k_type=1 "
                    "AND adjust_type=0 "
                    "AND data_source IN ("
                    + ",".join(f":{name}" for name in source_tokens)
                    + ") "
                    "AND quality_status='SUSPENDED' "
                    "AND permission_status='NO_TRADE'"
                ),
                {"trade_date": trade_date, **source_tokens},
            ).scalars().all()
        codes = {str(code).zfill(6) for code in rows}
        return codes, {
            "proof_provider": "verified_free_daily",
            "receipt_id": truth.receipt_id,
            "truth_hash": truth.truth_hash,
            "target_date": trade_date,
            "code_count": truth.code_count,
            "no_trade_count": len(codes),
        }
    except (VerifiedDailyMarketBlocked, RuntimeError, ValueError, KeyError, TypeError):
        # A missing or mismatched daily receipt never grants a no-trade
        # exception. The minute task remains explicitly partial and retryable.
        return set(), None


def _minute_code_column(table: str) -> str:
    return "index_code" if table in ("sm_index_minute", "sm_concept_east_minute") else "stock_code"


def _prepare_kline_frame(rows: list[dict], table: str) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows).replace({np.nan: None, pd.NaT: None})
    df = df.drop_duplicates(subset=["stock_code", "trade_time"], keep="last")
    df["etl_sync_at"] = _now()
    # sm_index_minute / sm_concept_east_minute 用 index_code 列，有 snapshot_at
    if table in ("sm_index_minute", "sm_concept_east_minute"):
        df = df.rename(columns={"stock_code": "index_code"})
        df["snapshot_at"] = datetime.now().replace(microsecond=0)
    return df


def _create_kline_stage(engine, table: str) -> tuple[str, Connection]:
    stage = f"{table}_stage_{uuid.uuid4().hex[:12]}"
    connection = engine.connect()
    try:
        connection.execute(
            text(
                f"CREATE TEMPORARY TABLE {quote_identifier(stage)} "
                f"LIKE {quote_identifier(table)}"
            )
        )
        connection.commit()
        return stage, connection
    except BaseException:
        connection.close()
        raise


def _append_kline_stage(
    connection: Connection,
    stage: str,
    rows: list[dict],
    table: str,
) -> int:
    df = _prepare_kline_frame(rows, table)
    if df.empty:
        return 0
    with connection.begin():
        write_frame(
            df,
            stage,
            connection,
            if_exists="append",
            index=False,
            chunksize=1000,
            method="multi",
        )
    return int(len(df))


def _publish_kline_stage(
    engine,
    connection: Connection,
    stage: str,
    table: str,
    *,
    receipt_engine=None,
) -> int:
    """Publish only code/date partitions proven present in a complete stage."""

    target = quote_identifier(table)
    staged = quote_identifier(stage)
    code_col = quote_identifier(_minute_code_column(table))
    staged_rows = int(
        connection.execute(text(f"SELECT COUNT(*) FROM {staged}")).scalar() or 0
    )
    column_rows = connection.execute(
        text(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=:table_name "
            "AND EXTRA NOT LIKE '%GENERATED%' AND COLUMN_NAME <> 'id' "
            "ORDER BY ORDINAL_POSITION"
        ),
        {"table_name": table},
    ).fetchall()
    publish_window = connection.execute(
        text(f"SELECT MIN(trade_date), MAX(trade_date) FROM {staged}")
    ).one()
    if publish_window[0] is None or publish_window[1] is None:
        raise RuntimeError(f"{table} minute stage has no publication date window")
    revoke_window = None
    if table == "sm_stock_minute":
        if receipt_engine is None:
            raise RuntimeError(
                "sm_stock_minute crawler publish requires the authority receipt engine"
            )
        revoke_window = publish_window
    connection.commit()
    if staged_rows <= 0:
        raise RuntimeError(f"{table} minute stage is empty; preserving previous rows")
    columns = [quote_identifier(str(row[0])) for row in column_rows]
    if not columns:
        raise RuntimeError(f"{table} has no publishable columns")
    column_list = ", ".join(columns)

    with mysql_named_lock(
        engine,
        (
            STOCK_MINUTE_FREEZE_LOCK_NAME
            if table == "sm_stock_minute"
            else f"probiga:{table}"
        ),
        timeout_seconds=max(0, _env_int("MINUTE_PUBLISH_LOCK_TIMEOUT", "0")),
        connection=connection,
    ):
        connection.commit()
        if revoke_window is not None:
            supersede_overlapping_qmt_minute_forward_receipts(
                receipt_engine,
                first_trade_time=(
                    pd.Timestamp(revoke_window[0]).normalize().to_pydatetime()
                ),
                last_trade_time=(
                    pd.Timestamp(revoke_window[1]).normalize()
                    + pd.Timedelta(days=1)
                    - pd.Timedelta(microseconds=1)
                ).to_pydatetime(),
                reason="public stock-minute crawler publish",
            )
        with connection.begin():
            connection.execute(
                text(
                    f"DELETE target_rows FROM {target} AS target_rows "
                    f"INNER JOIN (SELECT DISTINCT {code_col}, trade_date FROM {staged}) AS scope_rows "
                    f"ON target_rows.{code_col} = scope_rows.{code_col} "
                    "AND target_rows.trade_date = scope_rows.trade_date "
                    # The join alone lets MySQL scan the entire historical
                    # target. Literal bounds expose the existing date index;
                    # exact staged code/date membership still limits deletion.
                    "WHERE target_rows.trade_date >= :first_trade_date "
                    "AND target_rows.trade_date <= :last_trade_date"
                ),
                {"first_trade_date": publish_window[0], "last_trade_date": publish_window[1]},
            )
            result = connection.execute(
                text(
                    f"INSERT INTO {target} ({column_list}) "
                    f"SELECT {column_list} FROM {staged}"
                )
            )
            if (
                result.rowcount is not None
                and result.rowcount >= 0
                and int(result.rowcount) != staged_rows
            ):
                raise RuntimeError(
                    f"{table} minute publish mismatch: "
                    f"expected={staged_rows} actual={result.rowcount}"
                )
    return staged_rows


def _drop_kline_stage(connection: Connection) -> None:
    connection.close()


def save_kline(
    engine,
    rows: list[dict],
    table: str,
    *,
    receipt_engine=None,
) -> int:
    """Atomically replace the exact code/date partitions represented by rows."""

    if not rows:
        return 0
    stage, connection = _create_kline_stage(engine, table)
    try:
        _append_kline_stage(connection, stage, rows, table)
        return _publish_kline_stage(
            engine,
            connection,
            stage,
            table,
            receipt_engine=receipt_engine,
        )
    finally:
        _drop_kline_stage(connection)


def _create_flow_stage(engine) -> tuple[str, Connection]:
    stage = f"{FLOW_TABLE}_stage_{uuid.uuid4().hex[:12]}"
    stage_engine = engine
    if engine.dialect.name == "mysql":
        from server.common.engine_factory import create_pooled_engine
        stage_engine = create_pooled_engine(engine.url, pool_size=1, max_overflow=0,
            pool_timeout=5, connect_args={"connect_timeout": 8, "read_timeout": 30, "write_timeout": 30})
    connection = None
    try:
        connection = stage_engine.connect()
        connection._flow_stage_engine = stage_engine if stage_engine is not engine else None
        if connection.dialect.name == "mysql":
            connection.execute(text("SET SESSION innodb_lock_wait_timeout=5"))
        connection.execute(
            text(
                f"CREATE TEMPORARY TABLE {quote_identifier(stage)} "
                f"LIKE {quote_identifier(FLOW_TABLE)}"
            )
        )
        connection.commit()
        return stage, connection
    except BaseException:
        if connection is not None:
            connection.close()
        if stage_engine is not engine:
            stage_engine.dispose()
        raise


def _drop_flow_stage(connection: Connection) -> None:
    try:
        connection.close()
    finally:
        owned = getattr(connection, "_flow_stage_engine", None)
        if owned is not None:
            owned.dispose()


def _append_flow_stage(connection: Connection, stage: str, rows: list[dict]) -> int:
    if not rows:
        return 0
    df = pd.DataFrame(rows).replace({np.nan: None, pd.NaT: None})
    df = df.drop_duplicates(subset=["stock_code", "trade_time"], keep="last")
    now = _now()
    df["snapshot_at"] = now
    df["etl_sync_at"] = now
    with connection.begin():
        write_frame(
            df[list(FLOW_WRITE_COLUMNS)],
            stage,
            connection,
            if_exists="append",
            index=False,
            chunksize=1000,
            method="multi",
        )
    return len(df)


def _flow_publication_rows(connection, table, codes, trade_date):
    """Read at most one publication batch through the stock/day access path."""
    index = " FORCE INDEX (idx_scfm_code_time)" if connection.dialect.name == "mysql" else ""
    query = text(
        "SELECT /*+ MAX_EXECUTION_TIME(30000) */ id," + ",".join(quote_identifier(field) for field in FLOW_WRITE_COLUMNS)
        + f" FROM {quote_identifier(table)}{index} WHERE stock_code IN :codes "
        "AND trade_time>=:opening AND trade_time<:ending "
        "ORDER BY stock_code,trade_time LIMIT :limit"
    ).bindparams(bindparam("codes", expanding=True))
    max_rows = FLOW_PUBLISH_CODES * 240
    rows = [dict(row) for row in connection.execute(query, {
        "codes": codes, "opening": trade_date + " 00:00:00",
        "ending": (date.fromisoformat(trade_date) + timedelta(days=1)).isoformat() + " 00:00:00",
        "limit": max_rows + 1,
    }).mappings()]
    if len(rows) > max_rows:
        raise RuntimeError(f"minute flow publication batch exceeds {max_rows} rows")
    return rows


def _flow_rows_match(rows, code, proof, trade_date):
    if len(rows) != proof[1] or any(str(row["stock_code"]) != code for row in rows):
        return False
    try:
        captured = datetime.fromisoformat(proof[3])
        values = [{**row, "trade_time": datetime.fromisoformat(str(row["trade_time"]))} for row in rows]
        _validate_grid(values, trade_date=trade_date, captured_at=captured)
        if any(datetime.fromisoformat(str(row["received_at"])) != captured
               or datetime.fromisoformat(str(row["source_time"])) != row["trade_time"]
               or not captured <= datetime.fromisoformat(str(row["etl_sync_at"])) <= _now()
               or row["data_source"] != PUBLIC_MINUTE_SOURCE for row in values):
            return False
        return _code_rows_digest(values, "flow") == proof[2]
    except (ValueError, TypeError, KeyError, MinuteSourceError):
        return False


def _publish_flow_stage(engine, stage_connection: Connection, stage: str, trade_date: str,
                        *, proofs, progress=None) -> int:
    """Commit verified securities in bounded batches; never delete a whole day."""
    deadline = time.monotonic() + FLOW_PUBLISH_SECONDS
    codes = sorted(proofs)
    if not codes or len(codes) > 10000 or any(not 0 < proofs[code][1] <= 240 for code in codes):
        raise ValueError("invalid minute flow publication scope")
    if stage_connection.in_transaction():
        stage_connection.commit()
    if stage_connection.dialect.name == "mysql":
        indexes = stage_connection.execute(text(f"SHOW INDEX FROM {quote_identifier(FLOW_TABLE)}")).mappings().all()
        columns = [row["Column_name"] for row in sorted(
            (row for row in indexes if row["Key_name"] == "idx_scfm_code_time"),
            key=lambda row: row["Seq_in_index"])]
        if columns != ["stock_code", "trade_time"]:
            raise RuntimeError("minute flow publication requires the exact stock/time index")
        stage_connection.commit()
    columns = ",".join(quote_identifier(column) for column in FLOW_WRITE_COLUMNS)
    insert = text(f"INSERT INTO {quote_identifier(FLOW_TABLE)} ({columns}) SELECT {columns} "
                  f"FROM {quote_identifier(stage)} WHERE stock_code IN :codes "
                  "AND trade_time>=:opening AND trade_time<:ending").bindparams(bindparam("codes", expanding=True))
    delete = text(f"DELETE FROM {quote_identifier(FLOW_TABLE)} WHERE id IN :ids").bindparams(
        bindparam("ids", expanding=True))
    done, failed = set(), set()
    written_rows = reused_rows = 0
    first_failure = None

    def report(current, **extra):
        if progress is not None:
            progress(dict(phase="PUBLISH", publication_total_units=len(codes),
                          publication_completed_units=len(done), publication_failed_codes=sorted(failed),
                          publication_written_rows=written_rows, publication_reused_rows=reused_rows,
                          current_unit=current, **extra))

    with mysql_named_lock(engine, "probiga:capital_flow_minute",
                          timeout_seconds=max(0, _env_int("FLOW_MINUTE_LOCK_TIMEOUT", "0")),
                          connection=stage_connection):
        stage_connection.commit()
        for offset in range(0, len(codes), FLOW_PUBLISH_CODES):
            batch = codes[offset:offset + FLOW_PUBLISH_CODES]
            if time.monotonic() >= deadline:
                report(batch[0], publication_deadline_exceeded=True)
                raise TimeoutError("minute flow publication deadline; resume from durable source checkpoints")
            commit_started = False
            reused, replaced = [], []
            operation = "read_stage"
            try:
                with stage_connection.begin():
                    staged = _flow_publication_rows(stage_connection, stage, batch, trade_date)
                    operation = "read_existing"
                    existing = _flow_publication_rows(stage_connection, FLOW_TABLE, batch, trade_date)
                    operation = "validate_source"
                    for code in batch:
                        source_rows = [row for row in staged if row["stock_code"] == code]
                        if not _flow_rows_match(source_rows, code, proofs[code], trade_date):
                            raise RuntimeError("minute flow stage source proof differs: " + code)
                        destination = [row for row in existing if row["stock_code"] == code]
                        (reused if _flow_rows_match(destination, code, proofs[code], trade_date) else replaced).append(code)
                    if replaced:
                        ids = [row["id"] for row in existing if row["stock_code"] in replaced]
                        if ids:
                            operation = "delete_partition_ids"
                            stage_connection.execute(delete, {"ids": ids})
                        operation = "insert_partitions"
                        result = stage_connection.execute(insert, {
                            "codes": replaced, "opening": trade_date + " 00:00:00",
                            "ending": (date.fromisoformat(trade_date) + timedelta(days=1)).isoformat() + " 00:00:00",
                        })
                        if result.rowcount != sum(proofs[code][1] for code in replaced):
                            raise RuntimeError("minute flow publication inserted row count differs")
                    if time.monotonic() >= deadline:
                        raise TimeoutError("minute flow publication transaction deadline")
                    operation = "commit"
                    commit_started = True
            except Exception as exc:
                failed.update(batch)
                first_failure = first_failure or exc
                error = dict(publication_error_stage=operation, publication_error_type=type(exc).__name__,
                             publication_error_code=getattr(getattr(exc, "orig", None), "args", [None])[0])
                if commit_started:
                    # A lost COMMIT reply is never permission to publish the same shard again.
                    verified = False
                    readback_engine = engine
                    try:
                        stage_connection.rollback()
                        if engine.dialect.name == "mysql":
                            from server.common.engine_factory import create_pooled_engine
                            readback_engine = create_pooled_engine(engine.url, pool_size=1, max_overflow=0,
                                pool_timeout=5, connect_args={"connect_timeout": 8, "read_timeout": 30, "write_timeout": 30})
                        with readback_engine.connect() as reader:
                            actual = _flow_publication_rows(reader, FLOW_TABLE, batch, trade_date)
                            verified = all(_flow_rows_match([row for row in actual if row["stock_code"] == code],
                                                           code, proofs[code], trade_date) for code in batch)
                    except Exception:
                        pass
                    finally:
                        if readback_engine is not engine:
                            readback_engine.dispose()
                    if verified:
                        done.update(batch)
                        failed.difference_update(batch)
                        reused_rows += sum(proofs[code][1] for code in reused)
                        written_rows += sum(proofs[code][1] for code in replaced)
                    report(batch[-1], **error, publication_commit_uncertain=True,
                           publication_commit_readback_matches=verified)
                    raise RuntimeError("minute flow COMMIT reply uncertain; resume from durable source checkpoints") from exc
                report(batch[-1], **error)
                if isinstance(exc, TimeoutError):
                    raise
                if stage_connection.closed or stage_connection.invalidated:
                    raise RuntimeError("minute flow stage connection lost; resume from durable source checkpoints") from exc
                continue
            done.update(batch)
            reused_rows += sum(proofs[code][1] for code in reused)
            written_rows += sum(proofs[code][1] for code in replaced)
            report(batch[-1])
    if failed:
        raise RuntimeError(f"minute flow publication incomplete: {len(done)}/{len(codes)} securities committed") from first_failure
    return written_rows + reused_rows


def _codes_csv(codes):
    return ",".join(sorted(codes))


def _parse_codes_csv(value):
    if not isinstance(value, str) or len(value) > 70000:
        raise ValueError("invalid code set")
    codes = value.split(",") if value else []
    if codes != sorted(set(codes)) or any(re.fullmatch(r"[0-9]{6}", code) is None for code in codes):
        raise ValueError("invalid code set")
    return codes


def _seal_failure(result):
    """Keep failed full-market sweeps within the scheduler's replay budget."""
    sealed = _seal_result(result)
    if sealed["status"] != "coverage_failed" or len(_result_json(sealed).encode()) <= RESULT_REPLAY_BUDGET:
        return sealed
    # The original counts and digests still bind both full sets. Samples
    # are only diagnostics and cannot validate as a publication receipt.
    for group in ("missing", "no_trade"):
        codes = _parse_codes_csv(sealed.pop(f"{group}_codes_csv"))
        sealed[f"{group}_codes_sample"] = codes[:20]
    sealed["compacted_csv"] = True
    return _seal_result(sealed)


def _seal_result(result):
    result = dict(result)
    result.pop("receipt_sha256", None)
    result["receipt_sha256"] = _digest(result)
    return result


def _result_json(result):
    return json.dumps(result, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)


def validate_result(result):
    """Validate the bounded terminal receipt, before any catalog or DB replay."""
    if not isinstance(result, dict) or len(_result_json(result).encode()) > RESULT_REPLAY_BUDGET:
        raise ValueError("receipt budget exceeded")
    unsigned = dict(result)
    proof = unsigned.pop("receipt_sha256", None)
    if proof != _digest(unsigned):
        raise ValueError("receipt digest mismatch")
    kind = result.get("dataset")
    if (result.get("schema") != RESULT_SCHEMA or kind not in DATASET_TABLES
            or result.get("table") != DATASET_TABLES[kind]
            or result.get("provider") != PUBLIC_MINUTE_PROVIDER
            or result.get("status") != "written"
            or type(result.get("source_delay_budget_seconds")) is not int
            or result["source_delay_budget_seconds"] != SOURCE_DELAY_BUDGET_SECONDS):
        raise ValueError("invalid collection identity")
    for key in ("expected_count", "collected_count", "no_trade_count", "missing_count", "written_rows", "staged_rows"):
        if type(result.get(key)) is not int or result[key] < 0:
            raise ValueError("invalid count")
    expected, collected = result["expected_count"], result["collected_count"]
    limit = result.get("requested_limit")
    if type(limit) is not int or limit < 0:
        raise ValueError("invalid requested limit")
    missing = _parse_codes_csv(result.get("missing_codes_csv"))
    no_trade = _parse_codes_csv(result.get("no_trade_codes_csv"))
    if (not 0 < collected <= expected <= 10000
            or collected + len(missing) + len(no_trade) != expected
            or (limit > 0 and collected + len(no_trade) > limit)
            or len(missing) != result["missing_count"] or len(no_trade) != result["no_trade_count"]
            or set(missing) & set(no_trade)
            or _digest(missing) != result.get("missing_codes_sha256")
            or _digest(no_trade) != result.get("no_trade_codes_sha256")
            or not collected <= result["written_rows"] <= 240 * collected
            or result["staged_rows"] != result["written_rows"]):
        raise ValueError("invalid collection counts")
    coverage, minimum = result.get("coverage"), result.get("min_coverage")
    if (type(coverage) not in (int, float) or type(minimum) not in (int, float)
            or not 0 < minimum <= coverage <= 1
            or abs(coverage - (collected + len(no_trade)) / expected) > 1e-12
            or result.get("acquisition_status") != ("PARTIAL" if missing else "COMPLETE")):
        raise ValueError("invalid coverage")
    for key in ("catalog_manifest_hash", "expected_codes_sha256", "business_rows_sha256"):
        if not isinstance(result.get(key), str) or not re.fullmatch(r"[0-9a-f]{64}", result[key]):
            raise ValueError("invalid digest")
    for key, length in (("build_sha", 40), ("run_uid", 32)):
        if not re.fullmatch("[0-9a-f]{%d}" % length, str(result.get(key))) or result[key] == "0" * length:
            raise ValueError("invalid execution identity")
    target = date.fromisoformat(result["trade_date"])
    decision = datetime.fromisoformat(result["decision_known_at"])
    started = datetime.fromisoformat(result["started_at"])
    finished = datetime.fromisoformat(result["finished_at"])
    collection_finished = datetime.fromisoformat(
        result.get("collection_finished_at") or result["finished_at"]
    )
    captured = datetime.fromisoformat(result["catalog_captured_at"])
    if (any(stamp.tzinfo is not None for stamp in (
            decision, started, collection_finished, finished, captured,
        ))
            or not captured <= decision == started <= collection_finished <= finished
            or target > started.date()
            or not isinstance(result.get("catalog_batch_id"), str)
            or not 0 < len(result["catalog_batch_id"]) <= 64):
        raise ValueError("invalid execution time")
    if result.get("requested_trade_date") not in (None, target.isoformat()):
        raise ValueError("invalid requested date")
    source_min = datetime.fromisoformat(result["source_capture_min_at"])
    source_max = datetime.fromisoformat(result["source_capture_max_at"])
    checkpoint_scope = result.get("checkpoint_scope")
    if (source_min.tzinfo or source_max.tzinfo or not source_min <= source_max <= collection_finished
            or type(result.get("checkpoint_reused_count")) is not int
            or not 0 <= result["checkpoint_reused_count"] <= collected):
        raise ValueError("invalid source capture window")
    if checkpoint_scope is None:
        if source_min < started or result["checkpoint_reused_count"] or result.get("source_checkpoints_sha256") is not None:
            raise ValueError("source capture predates attempt without durable proof")
    elif (kind != "flow" or not isinstance(checkpoint_scope, dict)
            or source_min < datetime.combine(target, wall_time(15))
            or not re.fullmatch(r"[0-9a-f]{64}", str(result.get("source_checkpoints_sha256") or ""))):
        raise ValueError("invalid closed-session source checkpoint")
    return "degraded" if missing else "success"


def _required_grid(trade_date, captured_at):
    target = date.fromisoformat(trade_date)
    if captured_at.tzinfo is not None or target > captured_at.date():
        raise MinuteSourceError("INVALID_CAPTURE_TIME")
    if target < captured_at.date() or captured_at.time() >= wall_time(15):
        return MINUTE_GRID
    cutoff = captured_at - timedelta(seconds=SOURCE_DELAY_BUDGET_SECONDS)
    return tuple(minute for minute in MINUTE_GRID
                 if datetime.fromisoformat(f"{trade_date} {minute}") <= cutoff)


def _closed_flow_prefix(rows, trade_date, captured_at):
    """Exclude the live provider's in-progress, end-labelled minute only."""
    if (rows and captured_at.date().isoformat() == trade_date
            and rows[-1]["trade_time"] == captured_at.replace(second=0, microsecond=0) + timedelta(minutes=1)
            and rows[-1]["trade_time"].strftime("%H:%M") == MINUTE_GRID[len(rows)-1]):
        return rows[:-1]
    return rows


def _validate_grid(rows, *, trade_date, captured_at):
    if not rows:
        return
    actual = [row["trade_time"].strftime("%H:%M") for row in rows]
    required = _required_grid(trade_date, captured_at)
    if actual != list(MINUTE_GRID[:len(actual)]):
        raise MinuteSourceError("INCOMPLETE_MINUTE_GRID")
    if rows[-1]["trade_time"] > captured_at:
        raise MinuteSourceError("FUTURE_MINUTE")
    if len(actual) < len(required):
        raise MinuteSourceError("STALE_SOURCE_MINUTE")


def _checkpoint_identity(kind, trade_date, context, expected):
    member_hash = context.get("catalog_member_set_hash")
    if not re.fullmatch(r"[0-9a-f]{64}", str(member_hash or "")):
        raise ValueError("minute_checkpoint: immutable catalog content proof is missing")
    return {
        "kind": kind, "trade_date": trade_date, "provider": PUBLIC_MINUTE_PROVIDER,
        "catalog_member_set_hash": member_hash,
        "expected_codes_sha256": _digest(sorted(expected)),
        "native_no_trade_evidence": context.get("native_no_trade_evidence"),
        "grid_sha256": _digest(MINUTE_GRID), "source_contract": RESULT_SCHEMA,
    }


def _checkpoint_store(kind, trade_date, context, expected):
    # Incomplete intraday prefixes are mutable source facts. Only complete
    # closed sessions can be reused by a later scheduler attempt.
    if kind != "flow" or _now() < datetime.fromisoformat(trade_date + " 15:00:00"):
        return None
    from server.common.acquisition_shards import AcquisitionShards
    return AcquisitionShards("public-minute-source", _checkpoint_identity(kind, trade_date, context, expected))


def _read_source_checkpoint(store, code, *, kind, trade_date):
    payload = store.load(code)
    if not isinstance(payload, dict):
        return None
    try:
        captured = datetime.fromisoformat(payload["captured_at"])
        if (captured.tzinfo is not None or captured < datetime.fromisoformat(trade_date + " 15:00:00")
                or captured > _now()):
            return None
        parser = parse_flow if kind == "flow" else parse_kline
        rows = parser(code, payload["native"], trade_date=trade_date)
        _validate_grid(rows, trade_date=trade_date, captured_at=captured)
        if (len(rows) != len(MINUTE_GRID) or len(rows) != payload["row_count"]
                or _code_rows_digest(rows, kind) != payload["rows_sha256"]):
            return None
        return payload, captured
    except (ValueError, KeyError, TypeError, MinuteSourceError):
        return None


def replay_result(result, engine, *, started_at, now):
    """Independently replay the immutable directory and exact split-DB values."""
    disposition = validate_result(result)
    started = datetime.fromisoformat(result["started_at"])
    finished = datetime.fromisoformat(result["finished_at"])
    if not started_at.replace(microsecond=0) <= started <= finished <= now:
        raise ValueError("receipt is outside this execution")
    target = result["trade_date"]
    catalog, expected = load_target_stock_catalog(
        engine, target_date=target, decision_known_at=started,
        batch_id=result["catalog_batch_id"],
    )
    expected = sorted(expected)
    if (catalog.batch_id != result["catalog_batch_id"]
            or catalog.manifest_hash != result["catalog_manifest_hash"]
            or catalog.captured_at != result["catalog_captured_at"]
            or len(expected) != result["expected_count"]
            or _digest(expected) != result["expected_codes_sha256"]):
        raise ValueError("frozen catalog differs")
    if not _is_trade_day(engine, date.fromisoformat(target)):
        raise ValueError("target is not a trading session")
    missing = set(_parse_codes_csv(result["missing_codes_csv"]))
    no_trade = set(_parse_codes_csv(result["no_trade_codes_csv"]))
    if not missing | no_trade <= set(expected):
        raise ValueError("receipt contains foreign symbols")
    native_codes, native_ref = verified_no_trade_codes(
        engine, catalog, trade_date=target, decision_known_at=started,
    )
    if native_ref != result.get("native_no_trade_evidence") or not no_trade <= native_codes:
        raise ValueError("native no-trade evidence differs")
    store, source_checkpoints = None, {}
    if result.get("checkpoint_scope") is not None:
        from server.common.acquisition_shards import AcquisitionShards
        if result["checkpoint_scope"] != _checkpoint_identity(kind=result["dataset"], trade_date=target,
                context={**result, "catalog_member_set_hash": catalog.member_set_hash}, expected=expected):
            raise ValueError("source checkpoint scope differs from current immutable authority")
        store = AcquisitionShards("public-minute-source", result["checkpoint_scope"], create=False)
    collected = set(expected) - missing - no_trade
    selected = set(expected[:result["requested_limit"]]) if result["requested_limit"] else set(expected)
    if not collected | no_trade <= selected:
        raise ValueError("persisted universe exceeds requested limit")
    if collected & native_codes:
        raise ValueError("native no-trade evidence contradicts collected bars")
    kind, table = result["dataset"], result["table"]
    fields = ", ".join(quote_identifier(field) for field in VALUE_FIELDS[kind])
    date_column = ", trade_date"
    query = text(
        f"SELECT stock_code, trade_time, {fields}, etl_sync_at, source_time, received_at, data_source{date_column} "
        f"FROM {quote_identifier(table)} "
        "WHERE trade_date = :day AND stock_code IN :codes "
        "ORDER BY stock_code, trade_time LIMIT :row_limit"
    ).bindparams(bindparam("codes", expanding=True))
    proofs, rows, current_code, count = [], [], None, 0
    current_capture = None

    def finish_code():
        if rows:
            _validate_grid(rows, trade_date=target, captured_at=current_capture)
            if store is not None:
                cached = _read_source_checkpoint(store, current_code, kind=kind, trade_date=target)
                if (cached is None or cached[1] != current_capture
                        or cached[0]["rows_sha256"] != _code_rows_digest(rows, kind)):
                    raise ValueError("durable source checkpoint and database values differ")
                source_checkpoints[current_code] = _digest(cached[0])
            proofs.append([current_code, len(rows), _code_rows_digest(rows, kind),
                           current_capture.isoformat(sep=" ")])
            rows.clear()

    with routed_read_engine(query, engine).connect() as connection:
        stream = connection.execution_options(stream_results=True).execute(query, {
            "day": target,
            "codes": sorted(collected | no_trade), "row_limit": result["written_rows"] + 1,
        }).mappings()
        for row in stream:
            code = str(row["stock_code"])
            stamp = datetime.fromisoformat(str(row["trade_time"]))
            synced = datetime.fromisoformat(str(row["etl_sync_at"]))
            captured = datetime.fromisoformat(str(row["received_at"]))
            source_time = datetime.fromisoformat(str(row["source_time"]))
            if (code not in collected or not captured <= synced <= finished
                    or (store is None and captured < started)
                    or source_time != stamp or row["data_source"] != PUBLIC_MINUTE_SOURCE
                    or stamp.date().isoformat() != target or stamp.second or stamp.microsecond
                    or stamp > finished
                    or (kind == "stock" and str(row["trade_date"]) != target)):
                raise ValueError("persisted identity or freshness differs")
            if code != current_code:
                finish_code()
                current_code = code
                current_capture = captured
            elif captured != current_capture:
                raise ValueError("persisted source capture identity differs")
            rows.append({**row, "trade_time": stamp})
            count += 1
            if count > result["written_rows"] or len(rows) > 240:
                raise ValueError("persisted row count differs")
        finish_code()
    if (count != result["written_rows"] or {proof[0] for proof in proofs} != collected
            or _digest(proofs) != result["business_rows_sha256"]):
        raise ValueError("persisted business values differ")
    if (min(proof[3] for proof in proofs) != result["source_capture_min_at"]
            or max(proof[3] for proof in proofs) != result["source_capture_max_at"]
            or (store is not None and _digest(sorted(source_checkpoints.items())) != result["source_checkpoints_sha256"])):
        raise ValueError("persisted source capture/checkpoint seal differs")
    return disposition


def _collect_minutes(engine, codes, *, kind, table, trade_date, min_coverage,
                     context, no_trade_codes, limit=0, receipt_engine=None):
    expected = sorted(code for code, _market in codes)
    if expected != sorted(set(expected)) or not expected or len(expected) > 10000:
        raise ValueError("invalid target universe")
    if not 0 < min_coverage <= 1:
        raise ValueError("invalid coverage gate")
    selected = codes[:limit] if limit > 0 else codes
    if not set(no_trade_codes) <= set(expected):
        raise ValueError("no-trade proof contains foreign securities")
    no_trade = set(no_trade_codes) & {code for code, _market in selected}
    missing = set(expected) - no_trade
    proofs, reasons = {}, {}
    selected = [(code, market) for code, market in selected if code not in no_trade]
    store = _checkpoint_store(kind, trade_date, context, expected)
    source_checkpoints, reused_count = {}, 0
    buffer, staged_rows = [], 0
    last_progress_count, last_progress_unit = -1, None
    is_flow = kind == "flow"
    if is_flow:
        stage, connection = _create_flow_stage(engine)
    else:
        stage, connection = _create_kline_stage(engine, table)
    drop = _drop_flow_stage if is_flow else _drop_kline_stage

    def append():
        nonlocal staged_rows
        if not buffer:
            return
        count = (_append_flow_stage(connection, stage, buffer) if is_flow
                 else _append_kline_stage(connection, stage, buffer, table))
        if count != len(buffer):
            raise RuntimeError("stage row count mismatch")
        staged_rows += count
        buffer.clear()

    def progress(code):
        nonlocal last_progress_count
        completed = len(proofs) + len(no_trade)
        if store is not None and completed != last_progress_count:
            store.save("__progress__", dict(total_units=len(expected), phase="ACQUIRE",
                completed_units=completed, current_unit=code,
                last_progress_at=_now().isoformat(sep=" "), run_uid=context["run_uid"],
                durable_completed_codes_sha256=_digest(sorted(proofs))))
            last_progress_count = completed

    publication_progress = {}
    publication_last_progress_at = None

    def published_progress(values):
        nonlocal publication_last_progress_at
        if values["publication_completed_units"] > publication_progress.get("publication_completed_units", 0):
            publication_last_progress_at = _now().isoformat(sep=" ")
        publication_progress.update(values)
        if store is not None:
            store.save("__progress__", dict(total_units=len(expected),
                completed_units=len(proofs) + len(no_trade), acquired_units=len(proofs) + len(no_trade),
                last_progress_at=publication_last_progress_at or collection_finished_text,
                publication_observed_at=_now().isoformat(sep=" "), run_uid=context["run_uid"],
                durable_completed_codes_sha256=_digest(sorted(proofs)), **values))

    def consume(code, native, captured_at, *, restored=False):
        nonlocal reused_count, last_progress_unit
        last_progress_unit = code
        if code not in missing:
            raise RuntimeError("unexpected or duplicate source identity")
        try:
            if isinstance(native, MinuteSourceError):
                raise native
            rows = parser(code, native or [], trade_date=trade_date)
            if not captured_at <= _now() or (
                    captured_at < datetime.fromisoformat(context["started_at"]) and not restored):
                raise MinuteSourceError("INVALID_CAPTURE_TIME")
            if is_flow and not restored:
                rows = _closed_flow_prefix(rows, trade_date, captured_at)
            _validate_grid(rows, trade_date=trade_date, captured_at=captured_at)
            if not rows:
                raise MinuteSourceError("NO_TARGET_BARS")
            digest = _code_rows_digest(rows, kind)
            if store is not None:
                payload = dict(native=native, captured_at=captured_at.isoformat(sep=" "),
                               rows_sha256=digest, row_count=len(rows))
                if len(rows) != len(MINUTE_GRID):
                    raise MinuteSourceError("INCOMPLETE_CLOSED_CHECKPOINT")
                if not restored:
                    store.save(code, payload)
                source_checkpoints[code] = _digest(payload)
                reused_count += int(restored)
            proofs[code] = [code, len(rows), digest, captured_at.isoformat(sep=" ")]
            for row in rows:
                row.update(source_time=row["trade_time"], received_at=captured_at,
                           data_source=row.pop("_source", PUBLIC_MINUTE_SOURCE))
            buffer.extend(rows)
            missing.remove(code)
        except MinuteSourceError as exc:
            reason = str(exc)
            reasons[reason] = reasons.get(reason, 0) + 1
        if len(buffer) >= FLOW_STAGE_BUFFER_ROWS:
            append()
            progress(code)
        elif last_progress_count < 0 and proofs:
            progress(code)

    try:
        fetcher = partial(fetch_minute_flow if is_flow else fetch_minute_kline, trade_date=trade_date)
        parser = parse_flow if is_flow else parse_kline
        pending = []
        for code, market in selected:
            cached = _read_source_checkpoint(store, code, kind=kind, trade_date=trade_date) if store is not None else None
            if cached is None:
                pending.append((code, market))
            else:
                consume(code, cached[0]["native"], cached[1], restored=True)
        workers = INTRADAY_FLOW_WORKERS if is_flow and store is None else FETCH_WORKERS
        with _minute_fetch_workers(pending, fetcher, workers) as fetches:
            visited = set()
            for index, (code, native, captured_at) in enumerate(fetches, 1):
                if code not in missing or code in visited:
                    raise RuntimeError("unexpected or duplicate source identity")
                visited.add(code)
                consume(code, native, captured_at)
                if index % 200 == 0:
                    print(f"Minute {kind}: checked={index}/{len(selected)} collected={len(proofs)} missing={len(missing)}", file=sys.stderr, flush=True)
            append()
        if last_progress_unit is not None:
            progress(last_progress_unit)
        coverage = (len(proofs) + len(no_trade)) / len(expected)
        collection_finished_at = _now()
        collection_finished_text = collection_finished_at.isoformat(sep=" ")
        result = {
            **context, "schema": RESULT_SCHEMA,
            "provider": PUBLIC_MINUTE_PROVIDER,
            "dataset": kind, "table": table, "trade_date": trade_date,
            "requested_limit": limit,
            "source_delay_budget_seconds": SOURCE_DELAY_BUDGET_SECONDS,
            "status": "written", "acquisition_status": "PARTIAL" if missing else "COMPLETE",
            "expected_count": len(expected), "expected_codes_sha256": _digest(expected),
            "collected_count": len(proofs), "no_trade_count": len(no_trade),
            "missing_count": len(missing), "missing_codes_csv": _codes_csv(missing),
            "missing_codes_sha256": _digest(sorted(missing)),
            "no_trade_codes_csv": _codes_csv(no_trade), "no_trade_codes_sha256": _digest(sorted(no_trade)),
            "coverage": coverage, "min_coverage": min_coverage,
            "staged_rows": staged_rows, "written_rows": staged_rows,
            "business_rows_sha256": _digest([proofs[code] for code in sorted(proofs)]),
            "checkpoint_scope": store.scope["identity"] if store is not None else None,
            "source_checkpoints_sha256": _digest(sorted(source_checkpoints.items())) if store is not None else None,
            "checkpoint_reused_count": reused_count,
            "source_capture_min_at": min((proof[3] for proof in proofs.values()), default=collection_finished_text),
            "source_capture_max_at": max((proof[3] for proof in proofs.values()), default=collection_finished_text),
            "failure_reason_counts": reasons,
            "collection_finished_at": collection_finished_text,
            "finished_at": collection_finished_text,
        }
        # Budget and the entire prospective success receipt are checked before
        # publication. No truncated output can authorize a successful write.
        if not proofs or coverage < min_coverage:
            result.update(status="coverage_failed", acquisition_status="FAILED", written_rows=0)
            return _seal_failure(result)
        validate_result(_seal_result(result))
        published = (_publish_flow_stage(engine, connection, stage, trade_date,
                                        proofs=proofs, progress=published_progress) if is_flow
                     else _publish_kline_stage(engine, connection, stage, table, receipt_engine=receipt_engine))
        if published != staged_rows:
            raise RuntimeError("published row count mismatch")
        result["finished_at"] = _now().isoformat(sep=" ")
        if is_flow:
            result["publication_progress"] = publication_progress
        return _seal_result(result)
    except BaseException:
        try:
            drop(connection)
        except Exception:
            pass
        raise
    finally:
        if sys.exc_info()[0] is None:
            drop(connection)


def crawl_kline(engine, codes, table, label, limit, min_coverage, *, trade_date,
                context, no_trade_codes=frozenset(), receipt_engine=None):
    return _collect_minutes(engine, codes, kind="stock", table=table, trade_date=trade_date,
                            min_coverage=min_coverage, context=context, no_trade_codes=no_trade_codes,
                            limit=limit, receipt_engine=receipt_engine)


def crawl_flow(engine, codes, limit, min_coverage, *, trade_date, context, no_trade_codes=frozenset()):
    return _collect_minutes(engine, codes, kind="flow", table=FLOW_TABLE, trade_date=trade_date,
                            min_coverage=min_coverage, context=context, no_trade_codes=no_trade_codes, limit=limit)


def _build_parser():
    parser = argparse.ArgumentParser(description="股票分钟数据采集；历史重采须明确 --trade-date")
    parser.add_argument("--type", required=True, choices=["stock", "flow"])
    parser.add_argument("--trade-date")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--request-delay", type=float, default=None)
    parser.add_argument("--request-jitter", type=float, default=None)
    parser.add_argument("--batch-every", type=int, default=None)
    parser.add_argument("--batch-pause", type=float, default=None)
    parser.add_argument("--fetch-attempts", type=int, default=None)
    parser.add_argument("--retry-delay", type=float, default=None)
    parser.add_argument("--min-coverage", type=float, default=_env_float("MINUTE_MIN_COVERAGE", "0.70"))
    parser.add_argument("--skip-closed", action="store_true")
    return parser


def main():
    global DELAY, JITTER, BATCH_EVERY, BATCH_PAUSE, FETCH_ATTEMPTS, RETRY_DELAY
    args = _build_parser().parse_args()
    started = _now()
    if args.type == "stock":
        task_type = os.environ.get("PROBIGA_SCHEDULER_TASK_TYPE")
        if task_type and PUBLIC_MINUTE_TASKS.get(task_type) != "stock":
            print(_result_json({
                "schema": RESULT_SCHEMA,
                "status": "failed",
                "error": "ValueError",
                "reason": "scheduler task dataset differs",
            }), flush=True)
            return 2
        target_date = args.trade_date or started.date().isoformat()
        if args.skip_closed and args.trade_date is None:
            # Public stock minute import requires post-close verified daily anchors.
            closed_day = authoritative_closed_trade_date(
                create_batch_engine(),
                now=started,
                close_ready_time=wall_time(15, 30),
            )
            if closed_day != started.date().isoformat():
                print(_result_json({"status": "skipped", "reason": "market_closed", "now": started.isoformat(sep=" ")}), flush=True)
                return 0
        build = str(
            os.environ.get("PROBIGA_SCHEDULER_BUILD_SHA")
            or os.environ.get("PROBIGA_BUILD_COMMIT_SHA")
            or ""
        ).lower()
        if not re.fullmatch(r"[0-9a-f]{40}", build) or build == "0" * 40:
            raise ValueError("build identity unavailable")
        from server.common.minute_acquisition_reuse import (
            inspect_complete_partition,
            result_for,
        )

        existing = inspect_complete_partition(
            create_batch_engine(),
            get_kline_engine(),
            kind="stock",
            trade_date=target_date,
            now=started,
        )
        if existing is not None:
            print(_result_json(result_for(
                [existing],
                task_type=task_type or "intraday_minute_kline",
                build_sha=build,
                started_at=started,
            )), flush=True)
            return 0
        if args.limit:
            print(_result_json({
                "schema": RESULT_SCHEMA,
                "status": "failed",
                "error": "ValueError",
                "reason": "public stock minute requires the full catalog",
            }), flush=True)
            return 2
        from tools.import_sina_minute_history import main as import_public_stock_minute

        checkpoint_root = Path(
            os.environ.get(
                "PROBIGA_PUBLIC_MINUTE_CHECKPOINT_ROOT",
                "/var/lib/probiga/public-stock-minute-checkpoints",
            )
        )
        return import_public_stock_minute([
            "--trade-date",
            target_date,
            "--all-catalog",
            "--apply",
            "--workers",
            "2",
            "--timeout",
            "20",
            "--request-delay",
            "0.4",
            "--min-coverage",
            str(args.min_coverage),
            "--checkpoint-dir",
            str(checkpoint_root / "public-stock-minute" / target_date),
            "--json",
        ])
    try:
        task_type = os.environ.get("PROBIGA_SCHEDULER_TASK_TYPE")
        if task_type and PUBLIC_MINUTE_TASKS.get(task_type) != args.type:
            raise ValueError("scheduler task dataset differs")
        for option, variable, lower in (
            (args.request_delay, "DELAY", 0), (args.request_jitter, "JITTER", 0),
            (args.batch_every, "BATCH_EVERY", 0), (args.batch_pause, "BATCH_PAUSE", 0),
            (args.fetch_attempts, "FETCH_ATTEMPTS", 1), (args.retry_delay, "RETRY_DELAY", 0),
        ):
            if option is not None:
                if not 0 <= option <= 300:
                    raise ValueError("invalid request pacing")
                globals()[variable] = max(lower, option)
        engine = create_batch_engine()
        if args.skip_closed and args.trade_date is None and not is_trading_time(engine, started):
            print(_result_json({"status": "skipped", "reason": "market_closed", "now": started.isoformat(sep=" ")}))
            return 0
        if args.trade_date:
            target = date.fromisoformat(args.trade_date)
        elif task_type == "stock_minute_flow":
            closed_day = authoritative_closed_trade_date(engine, now=started, close_ready_time=wall_time(16))
            if not closed_day:
                raise ValueError("closed minute-flow trading date unavailable")
            target = date.fromisoformat(closed_day)
        else:
            target = started.date()
        if target > started.date() or not _is_trade_day(engine, target) or args.limit < 0:
            raise ValueError("invalid target trading date")
        build = str(os.environ.get("PROBIGA_SCHEDULER_BUILD_SHA") or os.environ.get("PROBIGA_BUILD_COMMIT_SHA") or "").lower()
        run_uid = str(os.environ.get("PROBIGA_SCHEDULER_HISTORY_RUN_UID") or uuid.uuid4().hex)
        if not re.fullmatch(r"[0-9a-f]{40}", build) or build == "0" * 40:
            raise ValueError("build identity unavailable")
        from server.common.minute_acquisition_reuse import inspect_complete_partition, result_for

        existing = inspect_complete_partition(engine,
            get_kline_engine() if args.type == "stock" else get_minute_engine(),
            kind=args.type, trade_date=target.isoformat(), now=started)
        if existing is not None:
            reuse_task_type = task_type or ("intraday_minute_kline" if args.type == "stock" else "intraday_minute_flow")
            print(_result_json(result_for([existing], task_type=reuse_task_type,
                                         build_sha=build, started_at=started)), flush=True)
            return 0
        catalog, stock_codes = load_target_stock_catalog(
            engine, target_date=target.isoformat(), decision_known_at=started,
        )
        codes = catalog_stock_codes(catalog, stock_codes)
        no_trade, native_ref = verified_no_trade_codes(
            engine, catalog, trade_date=target.isoformat(), decision_known_at=started,
        )
        context = {
            "started_at": started.isoformat(sep=" "), "decision_known_at": started.isoformat(sep=" "),
            "requested_trade_date": args.trade_date, "build_sha": build, "run_uid": run_uid,
            "catalog_batch_id": catalog.batch_id, "catalog_manifest_hash": catalog.manifest_hash,
            "catalog_member_set_hash": catalog.member_set_hash,
            "catalog_captured_at": catalog.captured_at, "native_no_trade_evidence": native_ref,
        }
        if args.type == "stock":
            result = crawl_kline(get_kline_engine(), codes, "sm_stock_minute", "Stock 1-min", args.limit,
                                 args.min_coverage, trade_date=target.isoformat(), context=context,
                                 no_trade_codes=no_trade, receipt_engine=engine)
        else:
            result = crawl_flow(get_minute_engine(), codes, args.limit, args.min_coverage,
                                trade_date=target.isoformat(), context=context, no_trade_codes=no_trade)
        print(_result_json(result), flush=True)
        return 0 if result["status"] == "written" else 2
    except Exception as exc:
        print(_result_json({"schema": RESULT_SCHEMA, "status": "failed", "error": type(exc).__name__,
                            "reason": str(exc) if isinstance(exc, (ValueError, MinuteSourceError)) else "collection failed"}), flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
