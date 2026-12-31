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


def test_unknown_name_blocks_auction_without_erasing_older_prices():
    frame, dates, empty = inputs()
    prev = dates[-12]
    frame.loc[frame.trade_date == prev, "excluded"] = True
    shares = pd.DataFrame([("000001",dates[0],dates[0],2e8)], columns=empty.columns)
    sectors = pd.DataFrame([("000001",dates[-2],dates[-2],"银行")], columns=empty.columns)
    def counts():
        _, _, cov = build_signals(frame, dates, sectors, shares, dates[-1], dates[-2])
        return cov[0]["W1"], cov[0]["W2"]
    assert counts() == (1, 1)
    frame.loc[frame.trade_date == prev, "close"] = float("nan")
    assert counts() == (0, 0)
    frame.loc[frame.trade_date == prev, "close"] = 10.
    frame.loc[frame.trade_date == dates[-1], "excluded"] = True
    assert counts() == (0, 0)


@pytest.mark.parametrize("end,history,allowed", [
    ("2026-07-03", True, False), ("2026-07-06", True, True),
    ("2026-10-22", False, False), ("2026-10-22", True, True),
])
def test_missing_name_only_resolves_existing_mainboard_exit_after_rule_change(end, history, allowed):
    frame, old, empty = inputs()
    dates = pd.bdate_range(end=end, periods=len(old)).strftime("%Y-%m-%d").tolist()
    frame["trade_date"] = frame.trade_date.map(dict(zip(old,dates)))
    frame["unknown_name"] = frame.trade_date == end
    frame.loc[frame.unknown_name,"excluded"] = True
    if not history:
        frame.loc[frame.trade_date == dates[-4],"suspended"] = True
    signals, daily, coverage = build_signals(frame, dates, empty, empty, end, dates[-2])
    assert not signals and coverage[-1]["auction"] == 0
    bar = daily[("000001", end)]
    assert bar["limit_down"] == (9.81 if allowed else None)
    assert bar["limit_up"] == (11.99 if allowed else None)
    assert ("limit_basis" in bar) == allowed


def test_archive_cannot_override_conflicting_minutes(monkeypatch):
    day, code = "2026-11-30", "002144"
    def row(t, px):
        return (code, datetime.fromisoformat(day+" "+t), px, 1000, px*1000, "archive")
    raw = [row(t, 10.) for t in sorted(task._GRID)]
    monkeypatch.setattr(task,"archive_minutes",lambda *a: (raw, None))
    daily = {(code,day): {"close":10.}}
    assert task.minute_snapshot([], [code], day, daily)["sources"] == {"archive":240}
    blocked = task.minute_snapshot([row("09:31", 10.5)], [code], day, daily)
    assert blocked["recovery"][code] == "PRICE_CONFLICT"
    assert len(blocked["bars"][code]) == 1
    matched = dict(open=10.,close=10.,high=10.,low=10.,pre_close=10.,volume=240000,amount=2400000)
    monkeypatch.setattr(task, "archive_daily", lambda *args: matched)
    def verify(volume):
        return task.minute_snapshot([row("09:31",10.5)], [code], day,
                                    {(code,day):dict(matched,volume=volume)})
    assert verify(239900)["recovery"][code] == "PRICE_CONFLICT"
    resolved = verify(240000)
    assert resolved["conflicts"][code]["prices"] == [("09:31",10.5,10.)]
    assert resolved["recovery"][code] == "RECONCILED_NATIVE_GRID"
    assert len(resolved["bars"][code]) == 240


def test_official_suspension_does_not_invent_bars_or_remove_other_gaps():
    frame, dates, empty = inputs()
    frame.loc[frame.stock_code=="000001","stock_code"] = "300087"
    frame = frame[~(frame.stock_code.eq("300087") & frame.trade_date.between("2026-01-06","2026-01-09"))]
    _, daily, _ = build_signals(frame,dates,empty,empty,dates[-1],dates[-2])
    for day in dates[1:4]:
        row = daily.get(("300087",day))
        assert row["suspended"] and "close" not in row and "1224926091" in row["notice"]
    assert daily.get(("300087","2026-01-09")) is None


def test_rike_restructuring_halt_preserves_return_auction():
    frame, old, empty = inputs()
    dates = pd.bdate_range(end="2026-07-13", periods=len(old)).strftime("%Y-%m-%d").tolist()
    frame["trade_date"] = frame.trade_date.map(dict(zip(old, dates)))
    frame.loc[frame.stock_code == "000001", "stock_code"] = "300214"
    held = frame.stock_code.eq("300214")
    frame.loc[held & frame.trade_date.eq("2026-07-13"), ["open", "pre_close"]] = [12.30, 10.25]
    frame = frame[~(held & frame.trade_date.between("2026-06-29", "2026-07-10"))]
    _, daily, _ = build_signals(frame, dates, empty, empty, dates[-1], dates[-2])
    for date in dates[-11:-1]:
        row = daily.get(("300214", date))
        assert row["suspended"] and "1225419844" in row["notice"] and "close" not in row
    assert daily.get(("300214", "2026-07-13"))["open"] == 12.30


def test_known_halt_with_zero_quote_is_not_a_tradable_bar():
    frame, old, empty = inputs()
    dates = pd.bdate_range(end="2025-09-03", periods=len(old)).strftime("%Y-%m-%d").tolist()
    frame["trade_date"] = frame.trade_date.map(dict(zip(old, dates)))
    frame.loc[frame.stock_code == "000001", "stock_code"] = "603213"
    frame["volume"] = 10000
    zero = frame.trade_date.isin(["2025-08-20", "2025-09-03"])
    frame.loc[zero, ["open", "high", "low", "close", "amount", "volume", "pre_close"]] = [
        15.29, 15.29, 15.29, 15.29, 0, 0, 0]
    _, daily, _ = build_signals(frame, dates, empty, empty, dates[-1], dates[-2])
    row = daily.get(("603213", "2025-08-20"))
    assert row["suspended"] and "close" not in row and "1224635549" in row["notice"]
    for key in [("603213", "2025-09-03"), ("000002", "2025-08-20"), ("603213", "2025-08-21")]:
        assert not daily.get(key)["suspended"]


def test_current_name_cannot_override_then_effective_warning():
    frame, old, empty = inputs()
    dates = pd.bdate_range(end="2025-06-16", periods=len(old)).strftime("%Y-%m-%d").tolist()
    frame["trade_date"] = frame.trade_date.map(dict(zip(old, dates)))
    frame.loc[frame.stock_code == "000001", "stock_code"] = "002721"
    frame = frame[~(frame.stock_code.eq("002721") & frame.trade_date.eq("2025-06-13"))]
    _, daily, _ = build_signals(frame, dates, empty, empty, dates[-1], dates[-2])
    assert daily.get(("002721", "2025-06-12"))["excluded"]
    assert daily.get(("002721", "2025-06-13"))["suspended"]
    assert not daily.get(("002721", "2025-06-16"))["excluded"]
    assert not daily.get(("000002", "2025-06-12"))["excluded"]


def test_chinext_limit_inference_for_existing_holder_only():
    frame, old, empty = inputs()
    dates = pd.bdate_range(end="2026-10-22", periods=len(old)).strftime("%Y-%m-%d").tolist()
    frame["trade_date"] = frame.trade_date.map(dict(zip(old, dates)))
    frame.loc[frame.stock_code=="000001","stock_code"] = "300581"
    frame["unknown_name"] = frame.trade_date == dates[-1]
    frame.loc[frame.unknown_name,"excluded"] = True
    _,daily,coverage = build_signals(frame,dates,empty,empty,dates[-1],dates[-2])
    bar = daily.get(("300581",dates[-1]))
    assert bar["excluded"] and coverage[-1]["auction"] == 0
    assert (bar["limit_up"],bar["limit_down"]) == (13.08,8.72)


def test_share_time_recovery_requires_exact_event_and_never_anticipates_receipt(tmp_path):
    shares = pd.DataFrame([dict(stock_code="000001", effective="2026-05-20",
                                available="2026-08-18 05:20:22",value=8300000)])
    path = tmp_path / "shares_receipts.csv.gz"
    at = "2026-06-01 00:00:00"
    etl = "2026-05-30 15:57:39"
    shares.assign(available=at,etl_sync_at=etl,source="si_stock_shares",unit="股").to_csv(path,index=False)
    header = tmp_path / "reference_evidence.json"
    task.save(header,dict(schema="probiga.reference-receipts.v1", timezone="Asia/Shanghai",
              available=at,etl_sync_at=etl,shares=dict(field="total_shares",file=path.name,rows=1,
              sha256=task._hash(path.read_bytes()))))
    digest=task._hash(header.read_bytes())
    verified = task.verified_shares(tmp_path,digest,shares,{})
    assert list(_asof_events(verified,["2026-05-29","2026-06-01"],{"000001":0})) == [1]
    with pytest.raises(ValueError,match="mismatch"):
        task.verified_shares(tmp_path,digest,shares.assign(value=8100000),{})


def test_three_disjoint_slices_reconcile_without_combining_cash(tmp_path, monkeypatch):
    days = pd.bdate_range("2026-01-05", periods=120).strftime("%Y-%m-%d").tolist()
    monkeypatch.setattr(task.Market, "inputs", lambda self,req: (days, [], {}, []))
    task.run(None,tmp_path,{})
    full = task.json.loads((tmp_path/"replay.json").read_bytes())
    dates = []
    for name in ("first40","middle40","recent"):
        value = (tmp_path/(name+".json")).read_bytes()
        assert task._hash(value) == full[name+"_hash"]
        assert all(r["return_pct"] is None for r in full[name+"_summary"])
        daily = task.json.loads(value)["0.005"]["COMBO4"]["equity_curve"]
        assert len(daily) == 40 and daily[0]["cash"] == 50000
        dates.extend(row["date"] for row in daily)
    assert dates == days
