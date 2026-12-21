# -*- coding: utf-8 -*-
"""Sync daily klines for portfolio-held & watch ETFs (e.g. 588000, 562500) into si_etf_code / sm_etf_kline.

Strictly independent from the frozen 14-ETF BigQMT forward-research contract (Task 64):
only syncs non-overlapping user-held / watch ETFs or missing recent bars using public
Eastmoney / Tencent ETF daily kline endpoints, validating real trade dates and prices.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
import json
import logging
import re
from typing import Any, Iterable, Mapping
from zoneinfo import ZoneInfo

import requests
from sqlalchemy import text
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)
SHANGHAI = ZoneInfo("Asia/Shanghai")

# Core user-held / benchmark watch ETFs outside the frozen 14-fund BigQMT universe
DEFAULT_PORTFOLIO_ETFS: dict[str, tuple[str, str, str]] = {
    "588000": ("科创50ETF华夏", "sh", "A股宽基"),
    "562500": ("机器人ETF华夏", "sh", "行业主题"),
}

_ETF_CODE_RE = re.compile(r"^(?:5[0123568]\d{4}|159\d{3}|16\d{4})$")


def is_etf_code(code: str) -> bool:
    return bool(_ETF_CODE_RE.fullmatch(str(code or "").strip()))


def infer_etf_exchange(code: str) -> str:
    c = str(code or "").strip().zfill(6)
    return "sh" if c.startswith("5") else "sz"


def discover_held_etfs(engine: Engine) -> dict[str, tuple[str, str, str]]:
    """Return {etf_code: (short_name, exchange, asset_class)} for defaults + held portfolio/Guojin ETFs."""
    result: dict[str, tuple[str, str, str]] = dict(DEFAULT_PORTFOLIO_ETFS)
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT stock_code, short_name FROM st_user_portfolio "
                    "WHERE is_holding = 1 AND shares > 0"
                )
            ).mappings().all()
            for r in rows:
                c = str(r["stock_code"] or "").strip().zfill(6)
                if is_etf_code(c) and c not in result:
                    result[c] = (str(r["short_name"] or c), infer_etf_exchange(c), "用户持仓ETF")
            try:
                from server.engine.gj_live_broker import load_real_guojin_positions
                for p in load_real_guojin_positions(conn):
                    c = str(p.get("stock_code") or "").strip().zfill(6)
                    if is_etf_code(c) and c not in result:
                        result[c] = (str(p.get("short_name") or c), infer_etf_exchange(c), "国金持仓ETF")
            except Exception:
                pass
    except Exception as exc:
        logger.debug("discover_held_etfs fallback to defaults: %s", type(exc).__name__)
    return result


def fetch_etf_daily_kline_eastmoney(
    etf_code: str,
    *,
    days: int = 90,
    fqt: int = 0,
    timeout: float = 12.0,
    session: requests.Session | None = None,
) -> list[dict[str, Any]]:
    """Fetch real daily ETF bars from Eastmoney push2his (fqt=0 unadjusted, fqt=1 forward)."""
    code = str(etf_code).strip().zfill(6)
    secid = f"1.{code}" if infer_etf_exchange(code) == "sh" else f"0.{code}"
    end_dt = datetime.now(SHANGHAI).date()
    start_dt = end_dt - timedelta(days=max(30, int(days * 1.7)))
    params = {
        "secid": secid,
        "ut": "fa5fd1943c7b386f172d6893dbfba10b",
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
        "klt": "101",
        "fqt": str(int(fqt)),
        "beg": start_dt.strftime("%Y%m%d"),
        "end": end_dt.strftime("%Y%m%d"),
        "lmt": str(max(60, days + 15)),
    }
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0.0.0 Safari/537.36",
        "Referer": "https://quote.eastmoney.com/",
        "Connection": "close",
    }
    own_sess = session is None
    sess = session or requests.Session()
    sess.trust_env = False
    try:
        resp = sess.get(
            "https://push2his.eastmoney.com/api/qt/stock/kline/get",
            params=params,
            headers=headers,
            timeout=timeout,
        )
        resp.raise_for_status()
        payload = resp.json()
    finally:
        if own_sess:
            sess.close()

    data = payload.get("data") if isinstance(payload, Mapping) else None
    klines = data.get("klines") if isinstance(data, Mapping) else None
    if not isinstance(klines, list) or not klines:
        return []

    bars: list[dict[str, Any]] = []
    prev_close: float | None = None
    for line in klines:
        parts = str(line).split(",")
        if len(parts) < 10:
            continue
        td = parts[0].strip()[:10]
        try:
            date.fromisoformat(td)
            opn = float(parts[1])
            cls = float(parts[2])
            hi = float(parts[3])
            lo = float(parts[4])
            vol = float(parts[5])
            amt = float(parts[6])
            chg_pct = float(parts[8])
            chg = float(parts[9])
        except (ValueError, TypeError):
            continue
        if cls <= 0 or opn <= 0:
            continue
        pre_c = prev_close if prev_close is not None else round(cls - chg, 4)
        bars.append({
            "trade_date": td,
            "open": round(opn, 4),
            "close": round(cls, 4),
            "high": round(hi, 4),
            "low": round(lo, 4),
            "volume": round(vol, 2),
            "amount": round(amt, 2),
            "pre_close": round(pre_c, 4) if pre_c > 0 else round(cls, 4),
            "change": round(chg, 4),
            "change_pct": round(chg_pct, 4),
        })
        prev_close = cls
    return bars[-days:] if len(bars) > days else bars


def fetch_etf_daily_kline_tencent(
    etf_code: str,
    *,
    days: int = 90,
    fqt: int = 0,
    timeout: float = 12.0,
) -> list[dict[str, Any]]:
    """Fallback daily ETF bar fetcher using Tencent web.ifzq.gtimg.cn."""
    code = str(etf_code).strip().zfill(6)
    symbol = f"{infer_etf_exchange(code)}{code}"
    if int(fqt) == 1:
        url = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
        param = f"{symbol},day,,,{max(60, days)},qfq"
        adj_key = "qfqday"
    else:
        url = "https://web.ifzq.gtimg.cn/appstock/app/kline/kline"
        param = f"{symbol},day,,,{max(60, days)}"
        adj_key = "day"
    sess = requests.Session()
    sess.trust_env = False
    try:
        resp = sess.get(
            url,
            params={"param": param},
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Connection": "close",
            },
            timeout=timeout,
        )
        resp.raise_for_status()
        payload = resp.json()
    finally:
        sess.close()

    sym_data = ((payload or {}).get("data") or {}).get(symbol) or {}
    raw_bars = sym_data.get(adj_key) or sym_data.get("day") or []
    bars: list[dict[str, Any]] = []
    prev_close: float | None = None
    for row in raw_bars:
        if not isinstance(row, list) or len(row) < 6:
            continue
        td = str(row[0])[:10]
        try:
            date.fromisoformat(td)
            opn, cls, hi, lo, vol = float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5])
        except (ValueError, TypeError):
            continue
        if cls <= 0 or opn <= 0:
            continue
        pre_c = prev_close if prev_close is not None else opn
        chg = round(cls - pre_c, 4)
        chg_pct = round((cls / pre_c - 1.0) * 100.0, 4) if pre_c > 0 else 0.0
        bars.append({
            "trade_date": td,
            "open": round(opn, 4),
            "close": round(cls, 4),
            "high": round(hi, 4),
            "low": round(lo, 4),
            "volume": round(vol, 2),
            "amount": round(vol * cls * 100.0, 2),
            "pre_close": round(pre_c, 4),
            "change": chg,
            "change_pct": chg_pct,
        })
        prev_close = cls
    return bars[-days:] if len(bars) > days else bars


def sync_portfolio_etf_klines(
    engine: Engine,
    *,
    codes: Iterable[str] | None = None,
    days: int = 90,
    fetcher=None,
) -> dict[str, Any]:
    """Ensure si_etf_code metadata and sm_etf_kline daily bars exist for portfolio ETFs."""
    etf_meta = discover_held_etfs(engine)
    if codes is not None:
        filtered: dict[str, tuple[str, str, str]] = {}
        for raw_c in codes:
            c = str(raw_c).strip().zfill(6)
            if c in etf_meta:
                filtered[c] = etf_meta[c]
            else:
                filtered[c] = (c, infer_etf_exchange(c), "ETF")
        etf_meta = filtered

    now_dt = datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)
    batch_id = f"portfolio_etf_{now_dt.strftime('%Y%m%d%H%M%S')}"
    results: dict[str, Any] = {}
    total_rows = 0

    for code, (short_name, exchange, asset_class) in sorted(etf_meta.items()):
        code_rows = 0
        latest_td = None
        source_used = "eastmoney_etf_kline"
        err_msg = None

        for adjust_type in (0, 1):
            bars: list[dict[str, Any]] = []
            try:
                if fetcher is not None:
                    bars = list(fetcher(code, days=days, fqt=adjust_type))
                else:
                    try:
                        bars = fetch_etf_daily_kline_eastmoney(code, days=days, fqt=adjust_type)
                    except Exception:
                        bars = []
                    if not bars:
                        bars = fetch_etf_daily_kline_tencent(code, days=days, fqt=adjust_type)
                        if bars:
                            source_used = "tencent_etf_kline"
            except Exception as exc:
                err_msg = f"{type(exc).__name__}: {exc}"
                bars = []

            if not bars:
                continue

            dates = [b["trade_date"] for b in bars]
            latest_td = max(dates) if not latest_td else max(latest_td, max(dates))
            with engine.begin() as conn:
                conn.execute(
                    text(
                        "DELETE FROM sm_etf_kline "
                        "WHERE etf_code = :c AND k_type = 1 AND adjust_type = :adj "
                        "AND trade_date BETWEEN :d0 AND :d1"
                    ),
                    {"c": code, "adj": adjust_type, "d0": min(dates), "d1": max(dates)},
                )
                params = [
                    {
                        "etf_code": code,
                        "short_name": short_name,
                        "trade_time": f"{b['trade_date']} 15:00:00",
                        "trade_date": b["trade_date"],
                        "k_type": 1,
                        "adjust_type": adjust_type,
                        "open": b["open"],
                        "close": b["close"],
                        "high": b["high"],
                        "low": b["low"],
                        "volume": b["volume"],
                        "amount": b["amount"],
                        "pre_close": b["pre_close"],
                        "change": b["change"],
                        "change_pct": b["change_pct"],
                        "data_source": source_used,
                        "validation_source": "public_etf_kline",
                        "validation_status": "validated",
                        "validation_checked_at": now_dt,
                        "received_at": now_dt,
                        "batch_id": batch_id,
                        "data_version": 1,
                        "quality_status": "PASS",
                        "permission_status": "RESEARCH_PUBLIC",
                    }
                    for b in bars
                ]
                conn.execute(
                    text(
                        """
                        INSERT INTO sm_etf_kline (
                            etf_code, short_name, trade_time, trade_date, k_type, adjust_type,
                            open, close, high, low, volume, amount, pre_close, `change`, change_pct,
                            data_source, validation_source, validation_status,
                            validation_checked_at, received_at, batch_id, data_version,
                            quality_status, permission_status
                        ) VALUES (
                            :etf_code, :short_name, :trade_time, :trade_date, :k_type, :adjust_type,
                            :open, :close, :high, :low, :volume, :amount, :pre_close, :change, :change_pct,
                            :data_source, :validation_source, :validation_status,
                            :validation_checked_at, :received_at, :batch_id, :data_version,
                            :quality_status, :permission_status
                        )
                        """
                    ),
                    params,
                )
                code_rows += len(params)

        if latest_td:
            with engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        INSERT INTO si_etf_code (
                            etf_code, short_name, exchange, asset_class, last_trade_date,
                            status, primary_source, validation_source, sync_status, updated_at, created_at
                        ) VALUES (
                            :c, :n, :ex, :ac, :ltd,
                            'active', :src, 'public_etf_kline', 'validated', :ts, :ts
                        )
                        ON DUPLICATE KEY UPDATE
                            short_name = CASE WHEN VALUES(short_name) <> '' THEN VALUES(short_name) ELSE short_name END,
                            last_trade_date = GREATEST(COALESCE(last_trade_date, VALUES(last_trade_date)), VALUES(last_trade_date)),
                            status = 'active',
                            updated_at = VALUES(updated_at)
                        """
                    ),
                    {
                        "c": code,
                        "n": short_name,
                        "ex": exchange,
                        "ac": asset_class,
                        "ltd": latest_td,
                        "src": source_used,
                        "ts": now_dt,
                    },
                )
        total_rows += code_rows
        results[code] = {
            "short_name": short_name,
            "rows_written": code_rows,
            "latest_trade_date": latest_td,
            "source": source_used,
            "error": err_msg,
        }

    return {
        "status": "ok" if total_rows > 0 else "degraded",
        "synced_at": now_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "total_rows_written": total_rows,
        "etfs": results,
    }
