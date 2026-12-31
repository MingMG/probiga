from datetime import datetime

import pandas as pd
import pytest

from server.engine.causal_research import build_signals, _asof_events
from tools import run_causal_research as task


def inputs():
    dates = pd.bdate_range("2026-01-05", periods=70).strftime("%Y-%m-%d").tolist()
    frame = pd.DataFrame([
        dict(stock_code=c, trade_date=d, open=10., high=10., low=10., close=10., pre_close=10.,
             amount=3e8, flow=1e7, available=20260101080000, excluded=False, suspended=False)
        for d in dates for c in ("000001","000002","000003","000004")])
    first = frame.trade_date == dates[-3]
    frame.loc[first, ["high","close"]] = 11.
    signal = frame.trade_date == dates[-2]
    frame.loc[signal, ["pre_close","open","high","low","close"]] = [11,11,11.5,11,11.5]
    frame.loc[signal & (frame.stock_code == "000001"), ["close","low"]] = 10.9
    frame.loc[frame.trade_date == dates[-1], ["open","pre_close"]] = [10.9,10.9]
    refs = pd.DataFrame(columns=["stock_code","effective","available","value"])
    return frame, dates, refs


def test_only_auction_information_enters_next_session_selection():
    f, days, refs = inputs()
    def run():
        return build_signals(f, days, refs, refs, days[-1], days[-2])[0]
    before = run()
    assert [(p["code"],p["weapon"]) for p in before] == [("000001","W3")]
    f.loc[f.trade_date == days[-1], ["close","high","low","amount"]] = [11.99,11.99,11.99,2e7]
    assert run() == before
    f.loc[f.trade_date == days[-1], "open"] = 11.99
    assert run() == []


def test_future_or_late_reference_excluded():
    d = ["2026-01-05","2026-01-06"]
    frame = pd.DataFrame([("a",d[0],d[0]+" 09:26:00",1), ("b","2026-01-07",d[0],3)],
                         columns=["stock_code","effective","available","value"])
    assert _asof_events(frame,d,{"a":0,"b":1}) == {1:[(0,d[0],1)]}


def test_minute_units_and_prefix_vwap():
    def quote(t, p, v, a):
        return "000001", datetime.fromisoformat("2026-01-05 "+t), p, v, a, "qmt_datadir"
    rows = [quote("09:30",10,10,10000),quote("09:31",11,1000,11000)]
    bars = task.normalized_minutes(rows)["000001"]
    assert bars == [("09:30",10,10,1000),("09:31",11,10.5,1000)]
    with pytest.raises(ValueError, match="duplicate"):
        task.normalized_minutes(rows + rows)


def test_forbid_direct_or_manual_worker(monkeypatch):
    from server.api import scheduler_runtime as runtime
    for name in (task.TASK,"trading_v2_job_worker"):
        row = dict(id=1,task_type=name,enabled=1,script_path=task.SCRIPT)
        assert runtime.launch_scheduler_task(row,engine=object())["status"] == "manual_run_forbidden"
        assert runtime._build_task_args(row,task.SCRIPT,"2026-12-31")==[]
    monkeypatch.delenv("PROBIGA_SCHEDULER_HISTORY_RUN_UID",raising=False)
    with pytest.raises(RuntimeError,match="scheduler"):
        task.worker(None)


def test_scheduler_artifacts_and_resume(tmp_path,monkeypatch):
    f, days, refs = inputs()
    signals, daily, coverage = build_signals(f, days, refs, refs, days[-1], days[-2])
    monkeypatch.setattr(task.Market, "inputs", lambda self,req: ([days[-1]], signals, daily, coverage))
    def empty(self, day, codes):
        self.day, self.data = day, {}
    monkeypatch.setattr(task.Market,"prepare",empty)
    digest = task.run(None,tmp_path,{})
    assert task.run(None,tmp_path,{}) == digest
    report = task.json.loads((tmp_path/"replay.json").read_text())
    assert len(report["summary"]) == 21
    assert not report["checks"]["coverage"]
    assert not report["funding_eligible"]
    assert all(r["return_pct"] is None for r in report["summary"] if r["strategy"]=="W3")


def test_recent_window_starts_from_independent_cash(tmp_path, monkeypatch):
    f, days, refs = inputs()
    signals, daily, coverage = build_signals(f, days, refs, refs, days[-1], days[-2])
    monkeypatch.setattr(task.Market, "inputs", lambda self,req: (days, signals, daily, coverage))
    def empty(self, day, codes):
        self.day, self.data = day, {}
    monkeypatch.setattr(task.Market, "prepare", empty)
    digest = task.run(None, tmp_path, {})
    assert task.run(None, tmp_path, {}) == digest
    recent = task.json.loads((tmp_path / "recent.json").read_bytes())
    assert len(recent["0.005"]["W1"]["equity_curve"]) == 40
    assert recent["0.005"]["W1"]["initial_cash"] == 50_000
