#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Sync securities margin balances (st_securities_margin) and restricted-share
lifting schedule (st_stock_lifting_last_month) directly from Eastmoney Datacenter.

No adata dependency. Fails closed on transport or schema errors; never writes zero
or fabricated rows.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
import json
import math
from pathlib import Path
import re
import sys
import time
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from sqlalchemy import text
from sqlalchemy.engine import Engine

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.common.batch_db import replace_table_rows  # noqa: E402
from server.common.mysql_lock import mysql_named_lock  # noqa: E402
from tools.env_config import create_tool_engine, load_project_env  # noqa: E402

ENDPOINT = "https://datacenter-web.eastmoney.com/api/data/v1/get"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Referer": "https://data.eastmoney.com/",
}
SHANGHAI = ZoneInfo("Asia/Shanghai")
EMPTY_CODE = 9201
CODE_RE = re.compile(r"^[0-9]{6}$")
DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
MARGIN_REPORT = "RPTA_RZRQ_LSHJ"
LIFTING_REPORT = "RPT_LIFT_STAGE"


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def _sf(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _request_json(
    params: dict[str, Any],
    *,
    session: requests.Session | None = None,
    retries: int = 4,
    timeout: float = 15.0,
) -> dict[str, Any]:
    cli = session or requests
    last_err: Exception | None = None
    for attempt in range(max(1, retries)):
        try:
            resp = cli.get(ENDPOINT, params=params, headers=HEADERS, timeout=timeout)
            if resp.status_code != 200:
                raise RuntimeError(f"HTTP {resp.status_code}")
            payload = resp.json()
            if not isinstance(payload, dict):
                raise RuntimeError("non-dict JSON response")
            return payload
        except Exception as exc:
            last_err = exc
            if attempt >= retries - 1:
                break
            time.sleep(min(8.0, 1.5 * (2**attempt)))
    raise RuntimeError(f"Eastmoney datacenter request failed ({params.get('reportName')}): {last_err}")


def fetch_margin_frame(
    *,
    start_date: str,
    end_date: str,
    session: requests.Session | None = None,
    page_size: int = 250,
    max_pages: int = 40,
) -> pd.DataFrame:
    """Fetch total market securities margin balances (yuan) for [start_date, end_date]."""
    if not DATE_RE.match(start_date) or not DATE_RE.match(end_date) or start_date > end_date:
        raise ValueError(f"invalid margin date window: {start_date}..{end_date}")
    rows: list[dict[str, Any]] = []
    total_pages = 1
    page = 1
    while page <= total_pages and page <= max_pages:
        payload = _request_json(
            {
                "reportName": MARGIN_REPORT,
                "columns": "DIM_DATE,RZYE,RQYE,RZRQYE,RZRQYECZ",
                "source": "WEB",
                "sortColumns": "dim_date",
                "sortTypes": "-1",
                "pageNumber": page,
                "pageSize": page_size,
            },
            session=session,
        )
        if not payload.get("success"):
            raise RuntimeError(f"margin report failed on page {page}: code={payload.get('code')} msg={payload.get('message')}")
        result = payload.get("result") or {}
        if page == 1:
            total_pages = int(result.get("pages") or 1)
        data = result.get("data") or []
        if not isinstance(data, list) or not data:
            raise RuntimeError(f"margin report returned empty page {page}")
        min_page_date: str | None = None
        for item in data:
            td = str(item.get("DIM_DATE") or "")[:10]
            if not DATE_RE.match(td):
                continue
            if min_page_date is None or td < min_page_date:
                min_page_date = td
            if start_date <= td <= end_date:
                rzye = _sf(item.get("RZYE"))
                rqye = _sf(item.get("RQYE"))
                rzrqye = _sf(item.get("RZRQYE"))
                rzrqyecz = _sf(item.get("RZRQYECZ"))
                if rzye is None or rzye <= 0 or rzrqye is None or rzrqye <= 0:
                    raise RuntimeError(f"margin invalid numeric payload on {td}")
                rows.append({
                    "trade_date": td,
                    "rzye": rzye,
                    "rqye": rqye,
                    "rzrqye": rzrqye,
                    "rzrqyecz": rzrqyecz,
                })
        if min_page_date is not None and min_page_date < start_date:
            break
        page += 1
        time.sleep(0.1)

    if not rows:
        raise RuntimeError(f"margin returned zero valid rows for {start_date}..{end_date}")
    df = pd.DataFrame(rows).drop_duplicates(subset=["trade_date"], keep="first").sort_values("trade_date").reset_index(drop=True)
    return df


def fetch_lifting_frame(
    *,
    start_date: str,
    end_date: str,
    session: requests.Session | None = None,
    page_size: int = 500,
    max_pages: int = 30,
) -> tuple[pd.DataFrame, bool]:
    """Fetch restricted-share lifting schedule for [start_date, end_date].

    Eastmoney RPT_LIFT_STAGE native units:
      - ABLE_FREE_SHARES / CURRENT_FREE_SHARES: wan shares -> * 10,000 = shares (volume)
      - ALIFT_MARKET_CAP / LIFT_MARKET_CAP: wan yuan -> * 10,000 = yuan (amount)
      - TOTAL_RATIO: fraction of total shares -> * 100 = percent (ratio)
      - NEW: yuan/share (price)
    Returns (df, provider_declared_empty).
    """
    if not DATE_RE.match(start_date) or not DATE_RE.match(end_date) or start_date > end_date:
        raise ValueError(f"invalid lifting date window: {start_date}..{end_date}")
    raw_rows: list[dict[str, Any]] = []
    total_pages = 1
    page = 1
    flt = f"(FREE_DATE>='{start_date}')(FREE_DATE<='{end_date}')"
    while page <= total_pages and page <= max_pages:
        payload = _request_json(
            {
                "reportName": LIFTING_REPORT,
                "columns": (
                    "SECURITY_CODE,SECURITY_NAME_ABBR,FREE_DATE,CURRENT_FREE_SHARES,"
                    "ABLE_FREE_SHARES,LIFT_MARKET_CAP,ALIFT_MARKET_CAP,TOTAL_RATIO,NEW"
                ),
                "source": "WEB",
                "client": "WEB",
                "sortColumns": "FREE_DATE,SECURITY_CODE",
                "sortTypes": "-1,1",
                "filter": flt,
                "pageNumber": page,
                "pageSize": page_size,
            },
            session=session,
        )
        if not payload.get("success"):
            if page == 1 and int(payload.get("code") or 0) == EMPTY_CODE:
                cols = ["stock_code", "short_name", "lift_date", "volume", "amount", "ratio", "price"]
                return pd.DataFrame(columns=cols), True
            raise RuntimeError(f"lifting report failed on page {page}: code={payload.get('code')} msg={payload.get('message')}")
        result = payload.get("result") or {}
        if page == 1:
            total_pages = int(result.get("pages") or 1)
        data = result.get("data") or []
        if not isinstance(data, list) or not data:
            raise RuntimeError(f"lifting report returned empty page {page}")
        for item in data:
            sc = str(item.get("SECURITY_CODE") or "").strip().zfill(6)
            ld = str(item.get("FREE_DATE") or "")[:10]
            if not CODE_RE.match(sc) or not DATE_RE.match(ld) or not (start_date <= ld <= end_date):
                continue
            shares_wan = _sf(item.get("ABLE_FREE_SHARES"))
            if shares_wan is None:
                shares_wan = _sf(item.get("CURRENT_FREE_SHARES"))
            cap_wan = _sf(item.get("ALIFT_MARKET_CAP"))
            if cap_wan is None:
                cap_wan = _sf(item.get("LIFT_MARKET_CAP"))
            price = _sf(item.get("NEW"))
            if cap_wan is None and shares_wan is not None and price is not None:
                cap_wan = shares_wan * price
            total_ratio = _sf(item.get("TOTAL_RATIO"))
            raw_rows.append({
                "stock_code": sc,
                "short_name": str(item.get("SECURITY_NAME_ABBR") or sc).strip()[:120],
                "lift_date": ld,
                "volume": round(shares_wan * 10000.0, 4) if shares_wan is not None else None,
                "amount": round(cap_wan * 10000.0, 4) if cap_wan is not None else None,
                "ratio": round(total_ratio * 100.0, 6) if total_ratio is not None else None,
                "price": round(price, 4) if price is not None else None,
            })
        page += 1
        time.sleep(0.1)

    if not raw_rows:
        raise RuntimeError(f"lifting returned zero valid A-share rows for {start_date}..{end_date}")

    # Aggregate same (lift_date, stock_code) tranches cleanly so business key is unique.
    agg: dict[tuple[str, str], dict[str, Any]] = {}
    for r in raw_rows:
        key = (r["lift_date"], r["stock_code"])
        cur = agg.get(key)
        if cur is None:
            agg[key] = dict(r)
        else:
            for col in ("volume", "amount", "ratio"):
                if r[col] is not None:
                    cur[col] = round((cur[col] or 0.0) + r[col], 6)
            if not cur["short_name"] and r["short_name"]:
                cur["short_name"] = r["short_name"]
            if r["price"] is not None:
                cur["price"] = r["price"]
    df = pd.DataFrame(list(agg.values())).sort_values(["lift_date", "stock_code"]).reset_index(drop=True)
    return df, False


def write_margin_frame(engine: Engine, df: pd.DataFrame) -> dict[str, Any]:
    if df.empty:
        raise RuntimeError("refusing to write empty margin frame")
    out = df.copy()
    out["etl_sync_at"] = _now_shanghai()
    min_d = str(out["trade_date"].min())[:10]
    max_d = str(out["trade_date"].max())[:10]
    replace_table_rows(
        out,
        "st_securities_margin",
        engine,
        where_sql="trade_date BETWEEN :s AND :e",
        params={"s": min_d, "e": max_d},
        chunksize=500,
        method="multi",
    )
    return {"table": "st_securities_margin", "rows": len(out), "min_date": min_d, "max_date": max_d}


def write_lifting_frame(
    engine: Engine,
    df: pd.DataFrame,
    *,
    start_date: str,
    end_date: str,
    provider_empty: bool = False,
) -> dict[str, Any]:
    if df.empty and not provider_empty:
        raise RuntimeError("refusing to replace lifting window with unproven empty frame")
    if df.empty:
        with engine.begin() as conn:
            conn.execute(
                text("DELETE FROM st_stock_lifting_last_month WHERE lift_date BETWEEN :s AND :e"),
                {"s": start_date, "e": end_date},
            )
        return {"table": "st_stock_lifting_last_month", "rows": 0, "window": [start_date, end_date], "provider_empty": True}
    out = df.copy()
    out["etl_sync_at"] = _now_shanghai()
    replace_table_rows(
        out,
        "st_stock_lifting_last_month",
        engine,
        where_sql="lift_date BETWEEN :s AND :e",
        params={"s": start_date, "e": end_date},
        chunksize=500,
        method="multi",
    )
    return {
        "table": "st_stock_lifting_last_month",
        "rows": len(out),
        "window": [start_date, end_date],
        "min_lift_date": str(out["lift_date"].min())[:10],
        "max_lift_date": str(out["lift_date"].max())[:10],
    }


def register_tasks(engine: Engine) -> list[dict[str, Any]]:
    from server.common.scheduler_tasks import upsert_scheduler_task

    specs = [
        dict(
            task_type="eastmoney_margin_daily",
            task_name="两融余额日度同步（东财）",
            group_name="热门数据",
            script_path="tools/sync_margin_lifting_eastmoney.py",
            script_args="--dataset margin --days 30 --apply --json",
            date_param="",
            cron_time="09:05",
            interval_minutes=0,
            enabled=1,
            description="盘前同步交易所公开的两融余额汇总至 st_securities_margin（直连东财数据中心，不伪造零值）。",
        ),
        dict(
            task_type="eastmoney_lifting_daily",
            task_name="限售解禁日历同步（东财）",
            group_name="资讯公告",
            script_path="tools/sync_margin_lifting_eastmoney.py",
            script_args="--dataset lifting --apply --json",
            date_param="",
            cron_time="18:40",
            interval_minutes=0,
            enabled=1,
            description="盘后同步近30日至未来90日限售解禁计划至 st_stock_lifting_last_month（直连东财数据中心）。",
        ),
    ]
    out: list[dict[str, Any]] = []
    for spec in specs:
        upsert_scheduler_task(
            engine,
            spec,
            lookup_where="task_type=:t",
            lookup_params={"t": spec["task_type"]},
            update_exclude=set(spec),
        )
        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT id, task_type, enabled, cron_time FROM st_scheduled_tasks WHERE task_type=:t"),
                {"t": spec["task_type"]},
            ).mappings().one()
            out.append(dict(row))
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=("margin", "lifting", "both"), default="both")
    parser.add_argument("--start-date", default="", help="Margin start date YYYY-MM-DD")
    parser.add_argument("--days", type=int, default=0, help="Margin rolling lookback days (overrides --start-date)")
    parser.add_argument("--lift-days-back", type=int, default=30)
    parser.add_argument("--lift-days-ahead", type=int, default=90)
    parser.add_argument("--apply", action="store_true", help="Write fetched rows to MySQL")
    parser.add_argument("--register-tasks", action="store_true", help="Register daily scheduler tasks")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    load_project_env()
    today = _now_shanghai().date()
    result: dict[str, Any] = {"status": "COMPLETE", "applied": bool(args.apply), "datasets": {}}
    engine = create_tool_engine(connect_args={"connect_timeout": 5, "read_timeout": 20, "write_timeout": 15})
    try:
        if args.register_tasks:
            result["registered_tasks"] = register_tasks(engine)

        with mysql_named_lock(engine, f"probiga:eastmoney_margin_lifting:{args.dataset}", timeout_seconds=10):
            session = requests.Session()
            if args.dataset in ("margin", "both"):
                m_start = (
                    (today - timedelta(days=args.days)).isoformat()
                    if args.days > 0
                    else (args.start_date or "2020-01-01")
                )
                m_end = today.isoformat()
                mdf = fetch_margin_frame(start_date=m_start, end_date=m_end, session=session)
                info = {
                    "rows": len(mdf),
                    "min_date": str(mdf["trade_date"].min()),
                    "max_date": str(mdf["trade_date"].max()),
                    "latest_rzye_yi": round(float(mdf.iloc[-1]["rzye"]) / 1e8, 1),
                }
                if args.apply:
                    info.update(write_margin_frame(engine, mdf))
                result["datasets"]["margin"] = info

            if args.dataset in ("lifting", "both"):
                l_start = (today - timedelta(days=max(0, args.lift_days_back))).isoformat()
                l_end = (today + timedelta(days=max(1, args.lift_days_ahead))).isoformat()
                ldf, is_empty = fetch_lifting_frame(start_date=l_start, end_date=l_end, session=session)
                info = {
                    "rows": len(ldf),
                    "window": [l_start, l_end],
                    "provider_empty": is_empty,
                }
                if args.apply:
                    info.update(write_lifting_frame(engine, ldf, start_date=l_start, end_date=l_end, provider_empty=is_empty))
                result["datasets"]["lifting"] = info
    except Exception as exc:
        result.update(status="FAILED", error_type=type(exc).__name__, error=str(exc)[:300])
        print(json.dumps(result, ensure_ascii=False))
        return 2
    finally:
        engine.dispose()

    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
