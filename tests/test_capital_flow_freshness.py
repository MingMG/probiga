"""Regression for a 13:58 capital flow ranking backed by 11:30 minute data."""
from datetime import datetime
import json
from pathlib import Path
import shutil
import subprocess

import pytest

from server.api.routers import hot_data


DAY = "2026-12-31"


def test_ranking_uses_common_fresh_minute_and_lookup_is_symbol_specific(monkeypatch):
    import sqlite3
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.execute("""CREATE TABLE sm_stock_capital_flow_min(stock_code, trade_date, trade_time,
        main_net_inflow, max_net_inflow, lg_net_inflow, mid_net_inflow, sm_net_inflow, data_source)""")
    for clock, codes in [("11:30", ["000001","000002","000938","600519"]),
                         ("14:02", ["000002","000938","600519"]),
                         ("14:03", ["000938","600519"]), ("14:09", ["600519"]),
                         ("14:16", ["000002","600519","000938","300115"])]:
        for i, code in enumerate(codes):
            db.execute("INSERT INTO sm_stock_capital_flow_min VALUES (?,?,?,?,0,0,0,0,'observed')",
                       (code, DAY, DAY+" "+clock+":00", i))
    def read(sql, params):
        if "sm_stock_capital_flow_min" not in sql:
            return []
        return [dict(row) for row in db.execute(sql,params)]
    monkeypatch.setattr(hot_data, "_read_sql", read)
    monkeypatch.setattr(hot_data, "_now_shanghai_naive", lambda: datetime(2026,12,31,14,15))
    lookup = hot_data._capital_flow_intraday_min_rows
    rows, stamp = lookup(DAY,"desc",10)
    assert stamp == DAY+" 14:02:00" and [r["stock_code"] for r in rows] == ["600519","000938","000002"]
    assert lookup(DAY,"asc",1,"000938")[1] == DAY+" 14:03:00"
    assert lookup(DAY,"desc",1,"000001")[1] == DAY+" 11:30:00"
    assert lookup(DAY,"desc",1,"300115") == ([], "")
    monkeypatch.setattr(hot_data, "_now_shanghai_naive", lambda: datetime(2026,12,31,14,40))
    assert lookup(DAY,"asc",1)[1] == DAY+" 14:16:00"
    db.close()


def _read(monkeypatch, clock, snapshot):
    instant = datetime.fromisoformat(DAY + " " + clock)
    monkeypatch.setattr(hot_data, "_now_shanghai_naive", lambda: instant)
    monkeypatch.setattr(hot_data, "_portfolio_is_trading_day", lambda day: True)
    monkeypatch.setattr(hot_data, "_capital_flow_intraday_min_rows",
                        lambda *_: ([{"stock_code": "600519"}], DAY + " " + snapshot) if snapshot else ([], ""))
    calls = []
    def backup(*args):
        calls.append(args)
        return [{"stock_code": "000001"}]
    monkeypatch.setattr(hot_data, "_fetch_live_capital_flow_rank", backup)
    result = hot_data.capital_flow(trade_date=DAY, sort="desc", top=3, stock_code="")
    assert bool(calls) == (not snapshot)
    return result


@pytest.mark.parametrize("time,bar,lag,state", [
    ("13:58:00", "11:30:00", 58, "stale"),
    ("12:55:00", "11:30:00", 0, "fresh"),
    ("13:01:00", "11:27:00", 4, "fresh"),
    ("13:18:59", "11:30:00", 18, "fresh"),
    ("13:19:00", "11:30:00", 19, "stale"),
    ("12:30:00", "11:14:00", 16, "stale"),
    ("10:06:00", "10:07:00", None, "unknown"),
    ("13:59:00", "12:00:00", None, "unknown"),
])
def test_snapshot_uses_trading_minutes_and_due_grid(monkeypatch, time, bar, lag, state):
    result = _read(monkeypatch, time, bar)
    assert result["data_time"] == result["snapshot_at"] == DAY + " " + bar
    assert result["flow_status"] == state and result["delay_trading_minutes"] == lag
    assert "实时" not in result["mode_label"]
    assert result["data"] == [{"stock_code": "600519"}]


def test_rank_without_source_time_never_claims_receipt_time_as_data_time(monkeypatch):
    result = _read(monkeypatch, "13:58:00", None)
    assert result["source"] == "eastmoney_live" and result["flow_status"] == "unknown"
    assert result["received_at"] == DAY + " 13:58:00"
    assert result["data_time"] is result["snapshot_at"] is None


def test_stale_snapshot_renders_time_delay_and_warning(monkeypatch):
    node = shutil.which("node")
    if not node:
        pytest.skip("node unavailable")
    result = _read(monkeypatch, "13:58:00", "11:30:00")
    js = (Path(__file__).resolve().parents[1] / "server/static/js/app.js").read_text(encoding="utf-8")
    block = js[js.index("window.loadCap2 = function"):js.index("window.loadRT = function")]
    script = """
const window = {renderTable(...args) { console.log(args.at(-1)); }};
const el = () => ({value: ''}), escHtml = String, escAttr = String;
const syncDateFromResponse = () => {};
const apiGet = () => Promise.resolve(""" + json.dumps(result) + ");\n" + block + "\nwindow.loadCap2(false);"
    rendered = subprocess.run([node, "-e", script], capture_output=True, text=True,
                              encoding="utf-8", check=True, timeout=8).stdout
    assert all(s in rendered for s in ["已过期", "11:30:00", "58 个交易分钟", "请勿据此交易"])
    assert "盘中实时" not in rendered
