"""Read 241 native QMT bars, filling only the missing 159915 session after close."""
from __future__ import annotations

import datetime as dt
import os
import time

import numpy as np

from integrations.bigqmt import bridge, spool
from integrations.qmt import datadir as dat
from integrations.qmt.backend import to_qmt_symbol
from server.common.qmt_history_coverage import minute_time_grid
from server.common.qmt_strategy_bridge_proof import validate_qmt_strategy_bridge_identity

_ETF = "159915"
_SECONDS = np.array([int(x[:2]) * 3600 + int(x[3:5]) * 60 for x in minute_time_grid()])


def _records(home, code, session):
    symbol = to_qmt_symbol(code) if code != _ETF else "159915.SZ"
    if not symbol or symbol[:6] != code or not code.isdigit() or len(code) != 6:
        raise ValueError("模拟账户分钟数据证券代码无效")
    item = dat.load_dat(home / "datadir", symbol[-2:], dat.MINUTE_PERIOD, code)
    if item is None:
        return np.empty((0, dat.DAT_WORD_COUNT), dtype="int64")
    return dat.session_slice(item.records, session).astype("int64")


def _validated(code, day, raw, daily):
    if len(raw) != len(_SECONDS):
        raise ValueError(f"{day} {code} 分钟行情只有 {len(raw)}/241 条，请核查收盘采集")
    midnight = int(dt.datetime.combine(day, dt.time(), dat.CST).timestamp())
    if not np.array_equal(raw[:, 0], midnight + _SECONDS):
        raise ValueError(f"{day} {code} 分钟时点有缺失或重复")
    prices = raw[:, 1:5] / dat.PRICE_SCALE
    shares = raw[:, dat.WORD_VOLUME] * dat.LOT_TO_SHARES
    amounts = raw[:, dat.WORD_AMOUNT] + (raw[:, dat.WORD_AMOUNT_HIGH] << 32)
    if (not (shares > 0).any() or np.any(prices <= 0)
            or np.any(prices[:, 1] < prices.max(axis=1)) or np.any(prices[:, 2] > prices.min(axis=1))
            or np.any((shares > 0) != (amounts > 0)) or np.any(amounts < 0)):
        raise ValueError(f"{day} {code} 分钟价量异常")
    trades = prices[shares > 0]
    actual = [trades[0, 0], trades[:, 1].max(), trades[:, 2].min(), trades[-1, 3]]
    expected = np.array([daily.get(k) for k in ("open", "high", "low", "close", "volume", "amount")], float)
    if (not np.isfinite(expected).all() or np.any(expected <= 0)
            or not np.allclose(actual, expected[:4], rtol=0, atol=1e-6)
            or abs(shares.sum() - expected[4]) >= dat.LOT_TO_SHARES
            or abs(amounts.sum() - expected[5]) > len(_SECONDS)):
        raise ValueError(f"{day} {code} 分钟汇总与日线的价格、成交量或金额不符")
    return np.column_stack((prices, shares, amounts))


def _idle(paths):
    hb = spool.read_json(paths["heartbeat"], max_age_seconds=15)
    if (hb.get("status") != "running" or hb.get("native_history_download_status") != "complete"
            or any(hb.get(k) != 0 for k in ("native_history_download_remaining",
                                           "pending_request_count", "inflight_request_count"))
            or any(any(paths[k].glob("*.json")) for k in ("requests", "inflight"))
            or (bridge.native_history_resources() or {}).get("status") != "READY"):
        raise ValueError("QMT 行情桥忙或资源不足，暂缓补齐创业板 ETF 分钟行情")
    build = os.getenv("PROBIGA_SCHEDULER_BUILD_SHA") or os.getenv("PROBIGA_BUILD_COMMIT_SHA")
    try:
        validate_qmt_strategy_bridge_identity(hb, expected_app_build_sha=build)
    except ValueError as exc:
        raise ValueError("QMT 运行模型身份未通过校验，未请求行情") from exc
    return hb["model_instance_id"], hb["strategy_loaded_identity_sha256"]


def _matches(reply, identity):
    return (reply.get("status") == "ok" and reply.get("source") == "gj_big_qmt_inner"
            and (reply.get("model_instance_id"), reply.get("strategy_loaded_identity_sha256")) == identity)


def _lock(stream):
    stream.seek(0)
    if os.name == "nt":
        import msvcrt
        msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        import fcntl
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _capture(home, session):
    paths = spool.bridge_paths(home)
    tag = f"frozen-159915-{session:%Y%m%d}"
    with (paths["root"] / "frozen-159915.lock").open("a+b") as stream:
        _lock(stream)
        old = _records(home, _ETF, session)
        if len(old) >= len(_SECONDS):
            return old
        identity = _idle(paths)
        cap = spool.request("capabilities", qmt_home=home, run_id=tag, timeout=7)
        if (not _matches(cap, identity) or cap.get("read_only") is not True
                or cap.get("simulation_only") is not True or cap.get("real_order_authority") is not False
                or cap.get("automatic_real_order_submission") is not False
                or "minute" not in cap.get("actions", ()) or _idle(paths) != identity):
            raise ValueError("QMT 只读能力或模拟权限校验失败，未请求行情")
        response = spool.request(
            "minute", qmt_home=home, stock_codes=["159915.SZ"], dividend_type="none", count=1,
            start_date=session.strftime("%Y%m%d000000"), end_date=session.strftime("%Y%m%d235959"),
            timeout=30, run_id=tag, idempotency_key=tag, download_history=True,
        )
        if (not _matches(response, identity) or not response.get("rows")
                or any(v.get("stock_code") != _ETF or v.get("trade_date") != session.isoformat()
                       for v in response["rows"])):
            raise ValueError(f"{session} 创业板 ETF 分钟回执与请求不符")
        # The bridge can finish before the native client flushes its cache.
        until = time.monotonic() + 4
        while True:
            new = _records(home, _ETF, session)
            if len(new) >= len(_SECONDS) or time.monotonic() >= until:
                break
            time.sleep(.2)
        # Native words 7 and 15 vary even on identical market data.
        cols = [0, 1, 2, 3, 4, 6, 8, 9, 13]
        if not np.array_equal(old[:, cols], new[np.isin(new[:, 0], old[:, 0])][:, cols]):
            raise ValueError(f"{session} 创业板 ETF 补取前后旧行情发生变化，请核对原始行情")
        return new


def read_minutes(day: str, daily: dict, codes: set[str]) -> dict[str, np.ndarray]:
    if not codes:
        return {}
    session = dt.date.fromisoformat(day)
    if dt.datetime.now(dat.CST) <= dt.datetime.combine(session, dt.time(15), dat.CST):
        raise ValueError(f"{day} 尚未收盘，不能执行盘后模拟")
    home = spool.resolve_big_qmt_home(required=False)
    if home is None:
        raise ValueError("未找到 QMT 主行情目录")
    result = {}
    for code in sorted(codes, key=lambda c: c == _ETF):
        if not daily.get(code) or daily[code].get("suspended"):
            raise ValueError(f"{day} {code} 日线缺失或已停牌")
        try:
            raw = _records(home, code, session)
            if code == _ETF and len(raw) < len(_SECONDS) and session.year >= 2027:
                raw = _capture(home, session)
        except (OSError, RuntimeError, dat.DatadirError) as exc:
            raise ValueError(f"{day} {code} 读取 QMT 分钟行情失败，请检查终端和行情调度") from exc
        result[code] = _validated(code, session, raw, daily[code])
    return result
