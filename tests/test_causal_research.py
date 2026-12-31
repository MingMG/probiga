from datetime import datetime

import pandas as pd
import pytest

from server.engine.causal_research import build_signals, _asof_events
from tools import run_causal_research as task


@pytest.mark.skipif(task.os.name != "nt", reason="Windows reader sharing violation")
def test_progress_can_advance_while_previous_receipt_is_briefly_open(tmp_path):
    import json
    from threading import Timer
    path = tmp_path / "progress.json"
    task.save(path, dict(completed=107))
    with path.open("rb") as reader:
        release = Timer(.1, reader.close)
        release.start()
        try:
            task.save(path, dict(completed=108))
        finally:
            release.join(timeout=1)
    assert json.loads(path.read_bytes()) == {"completed":108}
    assert not path.with_suffix(".tmp").exists()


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


def test_auction_prints_match_exact_session_and_code_without_daily_fallback(tmp_path):
    import numpy as np
    path = tmp_path / "auction_0930.npz"
    frame = pd.DataFrame([dict(stock_code=c, trade_date="2026-07-29", open=p)
                          for c,p in (("600002", 5.),("600001", 6.),("600003",8.),("600004",8.))])
    rows = dict(days=["2026-07-29"], codes=["600001","600002","600003"],
                open=[[6.,5.1,np.nan]], amount=[[600.,510.,np.nan]], volume=[[100.,100.,np.nan]])
    np.savez(path, **rows)
    receipt = task._hash(path.read_bytes())
    hashes = {}
    task.opening_prints(tmp_path, receipt, frame, rows["days"], hashes)
    assert frame.auction_open.isna().tolist() == [True,False,True,True]
    assert frame.auction_open[1] == 6. and hashes[path.name] == receipt
    with pytest.raises(ValueError,match="axes"):
        task.opening_prints(tmp_path, receipt, frame, ["2026-07-30"], {})
    rows["volume"][0][0]=0
    np.savez(path, **rows)
    with pytest.raises(ValueError,match="digest"):
        task.opening_prints(tmp_path, receipt, frame, rows["days"], {})
    with pytest.raises(ValueError,match="turnover"):
        task.opening_prints(tmp_path, task._hash(path.read_bytes()), frame, rows["days"], {})


def test_yili_actual_close_is_not_ex_date_reference(monkeypatch):
    part = pd.DataFrame([dict(stock_code=c,trade_date="2025-12-17",pre_close=28.95,
                              data_source="gj_big_qmt_inner") for c in ("600887","600888")])
    monkeypatch.setattr(task, "archive_daily", lambda c,d: dict(pre_close=28.95))
    with pytest.raises(ValueError, match="unverified QMT reference"):
        task.restore_ex_reference(part)
    monkeypatch.setattr(task, "archive_daily", lambda c,d: dict(pre_close=28.47))
    task.restore_ex_reference(part)
    assert part.pre_close.tolist() == [28.47,28.95]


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


def test_beiken_halt_rejects_july_27_order_without_hiding_resume_price():
    from server.engine.close_study import _account

    frame, old, empty = inputs()
    dates = pd.bdate_range(end="2026-08-03", periods=len(old)).strftime("%Y-%m-%d").tolist()
    frame["trade_date"] = frame.trade_date.map(dict(zip(old, dates)))
    held = frame.stock_code.eq("000001")
    frame.loc[held, "stock_code"] = "002828"
    frame.loc[held & frame.trade_date.eq("2026-07-24"), "close"] = 12.43
    frame.loc[held & frame.trade_date.eq("2026-08-03"), ["open","pre_close","close"]] = [13.67,12.43,11.79]
    frame = frame[~(held & frame.trade_date.between("2026-07-27", "2026-07-31"))]
    _, daily, _ = build_signals(frame, dates, empty, empty, dates[-1], dates[-2])
    for day in dates[-6:-1]:
        row = daily.get(("002828", day))
        assert row["suspended"] and "1225452321" in row["notice"] and "open" not in row
    assert daily.get(("002828","2026-08-03"))["open"] == 13.67
    pick = dict(code="002828", signal_date="2026-07-24", reference=12.43)
    book = _account(daily, dates, {("2026-07-27", "C_SHAKE"): pick}, "C_SHAKE", .01)
    assert book["orders"][0]["status"] == "SUSPENDED"
    assert not book["missing"] and not book["trades"] and not book["holding"]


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


@pytest.mark.parametrize("code,before,halt,normal", [
    ("002721", "2025-06-12", "2025-06-13", "2025-06-16"),
    ("603007", "2026-01-22", "2026-04-20", "2026-04-21"),
])
def test_current_name_cannot_override_then_effective_warning(code,before,halt,normal):
    frame, old, empty = inputs()
    dates = pd.bdate_range(end=normal, periods=len(old)).strftime("%Y-%m-%d").tolist()
    frame["trade_date"] = frame.trade_date.map(dict(zip(old, dates)))
    frame.loc[frame.stock_code == "000001", "stock_code"] = code
    frame = frame[~(frame.stock_code.eq(code) & frame.trade_date.eq(halt))]
    _, daily, _ = build_signals(frame, dates, empty, empty, dates[-1], dates[-2])
    assert daily.get((code, before))["excluded"]
    assert daily.get((code, halt))["suspended"]
    assert not daily.get((code, normal))["excluded"]
    assert not daily.get(("000002", before))["excluded"]


def test_archived_ordinary_name_cannot_admit_st_before_halt_or_on_a_later_warning():
    frame, old, empty = inputs()
    dates = pd.bdate_range(end="2026-06-22", periods=len(old)).strftime("%Y-%m-%d").tolist()
    frame["trade_date"] = frame.trade_date.map(dict(zip(old, dates)))
    frame.loc[frame.stock_code == "000001", "stock_code"] = "300159"
    frame = frame[~(frame.stock_code.eq("300159") & frame.trade_date.eq("2026-06-18"))]
    _, daily, _ = build_signals(frame, dates, empty, empty, dates[-1], dates[-2])
    assert daily.get(("300159", "2026-06-17"))["excluded"]
    assert daily.get(("300159", "2026-06-18"))["suspended"]
    assert not daily.get(("300159", "2026-06-22"))["excluded"]
    from server.engine.causal_research import exclude_risk_warnings
    import numpy as np
    sessions = ["2025-03-28","2025-04-01","2026-06-26","2026-06-29","2026-11-02","2026-11-04"]
    for n in range(1, len(sessions)+1):
        excluded = np.zeros((n, 2), dtype=bool)
        excluded[:, 1] = True
        exclude_risk_warnings(excluded, sessions[:n], {"000972":0, "300159":1})
        assert excluded[:, 0].tolist() == [False, True, True, False, False, True][:n]
        assert excluded[:, 1].all()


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


def test_top3_only_counts_positive_closed_net_profits():
    book = dict(trades=[{"pnl": p} for p in (300, 0, 800, -200, 500, 100)],
                return_pct=3., checks={"cash": True}, missing=[], periods={})
    diag = task._diagnostics(book)
    assert diag["top3_count"] == 3 and diag["top3_pnl_cny"] == 1600
    assert diag["ex_top3_pct"] == -.2 and diag["ex_best_pct"] == 1.4
    few = task._diagnostics(book | {"trades": book["trades"][:4]})
    assert few["top3_count"] == 2 and few["ex_top3_pct"] is None and few["top3_pnl_cny"] is None
    for issue in (dict(missing=["hole"]), dict(open_positions=["unsettled"]),
                  dict(trades=[]), dict(checks={"cash": False}), dict(return_pct=None)):
        d = task._diagnostics(book | issue)
        assert d["top3_count"] is d["ex_top3_pct"] is d["top3_pnl_cny"] is None


def test_top3_replays_freed_slot_preserves_later_blocks_and_cash(tmp_path):
    from tests.test_causal_replay import A, B, signal, data, change
    from server.engine.selection_study import policies

    days = pd.bdate_range("2026-06-26", periods=9).strftime("%Y-%m-%d").tolist()
    daily, bars = data(days, (A, B))
    rules = policies()
    picks = []
    for i in (0, 2, 4, 6):
        change(bars, days[i+1], {"09:31": 10.71, "09:32": 10.42})
        picks.append(signal(days[i]))
        if i < 6:
            picks.append(signal(days[i], weapon="C_TIME"))
    for weapon in ("C_TIME", "W3"):
        picks.append(signal(days[1], B, weapon))
    original = task.replay_costs(days, picks, daily, bars, strategies=["W3", "C_TIME"], policies=rules)
    rows = task._summary(original, [])
    base = {row["strategy"]: row for row in rows if row["cost_bps"] == 100}
    assert base["C_TIME"]["ex_top3_pct"] == 0 and base["W3"]["ex_top3_pct"] > 0
    assert base["W3"]["h1_trades"] == 1 and base["W3"]["h2_trades"] == 3
    assert base["W3"]["cross_half_position"]
    assert base["W3"]["h1_ex_top3_pct"] is base["W3"]["h2_ex_top3_pct"] is None
    assert base["W3"]["h1_return_pct"] == original[.01]["W3"]["periods"]["2026-H1"]["return_pct"]
    progress = []

    class Market(dict):
        def progress(self, unit, count, total):
            progress.append((unit, count, total))

    market = Market(bars)
    market.daily, market.folder, market.hashes = daily, tmp_path, {}
    assert task._without_top3(original, rows, market, days, picks, rules, [], by_half=True) == []
    assert task.json.loads((tmp_path / "without-half-top3.json").read_bytes()) == {}
    stress = task._without_top3(original, rows, market, days, picks, rules, [])
    assert progress[-1] == ("without top3 " + days[-1], len(days), len(days))
    assert {(s["strategy"], s["cost_bps"]) for s in stress} == {("C_TIME", 100), ("W3", 100)}
    ct = next(row for row in stress if row["strategy"] == "C_TIME")
    assert ct["omitted_count"] == 1 and ct["blocked_count"] == 2 and ct["unreached_count"] == 0
    assert ct["omission_reasons"] == ["OMITTED_WINNER_STRESS", "INDUSTRY_OCCUPIED", "INDUSTRY_OCCUPIED"]
    assert ct["return_pct"] < 0 and ct["trades"] == 1
    raw = (tmp_path / "without-top3.json").read_bytes()
    assert market.hashes["without-top3.json"] == task._hash(raw)
    stress_book = task.json.loads(raw)["0.01"]["C_TIME"]
    assert all(stress_book["checks"].values()) and stress_book["trades"][0]["code"] == B
    assert sum(o.get("top3_target", False) for o in stress_book["orders"]) == 3
    assert all(trade["code"] == A for trade in original[.01]["C_TIME"]["trades"])
    progress.clear()
    assert task._without_top3(original, rows, market, days, picks, rules, []) == stress
    assert not progress
    # The new path can hold an unobserved security when the original account was flat.
    market.folder = tmp_path / "blocked"
    market.folder.mkdir()
    market.daily = {k:v for k,v in daily.items() if k != (B, days[2])}
    blocked = task._without_top3(original, rows, market, days, picks, rules, [])
    gap = next(s for s in blocked if s["strategy"] == "C_TIME")
    assert gap["missing"] and gap["return_pct"] is None
    assert gap["omission_reasons"].count("UNREACHED_AFTER_GAP") == gap["unreached_count"] == 2
    assert gap["omitted_count"] == 1 and gap["blocked_count"] == 0
    assert all(s["omitted_count"] + s["blocked_count"] + s["unreached_count"] == 3
               for s in stress + blocked)


def test_missing_third_winner_limited_to_its_own_half():
    trades = [dict(entry_at=f"2026-{month}-01", exit_at=f"2026-{month}-02", pnl=pnl)
              for month, pnl in (("01", 60), ("02", 40), ("03", 0), ("07", 60), ("08", 60), ("09", 60))]
    book = dict(trades=trades, return_pct=.56, checks={"cash":True}, missing=[], periods={
        "2026-H1":dict(start_equity=50000, end_equity=50100, trades=3, return_pct=.2),
        "2026-H2":dict(start_equity=50100, end_equity=50280, trades=3, return_pct=.359281)})
    diag = task._diagnostics(book)
    assert diag["h1_top3_count"] == 2 and diag["h1_ex_top3_pct"] is None
    assert diag["h2_top3_count"] == 3 and diag["h2_ex_top3_pct"] == 0
    assert task._top3(book, "h2") == trades[3:]


def test_half_winners_use_half_opening_nav_and_one_continuous_replay(tmp_path):
    from tests.test_causal_replay import A, B, signal, data, change
    from server.engine.selection_study import policies

    days = pd.bdate_range("2026-06-19", periods=16).strftime("%Y-%m-%d").tolist()
    daily, bars = data(days, (A, B))
    rules = policies()
    controls = ("CT_GREEN", "CT_TAKE", "C_TIME")
    picks = []
    for i in range(0, 16, 2):
        change(bars, days[i+1], {"09:31": 10.85, "09:32": 10.42 + (i % 8) * .02})
        picks.append(signal(days[i]))
        if i % 8 < 6:
            for weapon in (*controls, "CT_SIZE"):
                picks.append(signal(days[i], weapon=weapon))
        if i % 8 == 0:
            picks.append(signal(days[i+1], B, "CT_GREEN"))
    original = task.replay_costs(days, picks, daily, bars, strategies=["W3", *controls, "CT_SIZE"], policies=rules)
    rows = task._summary(original, [])
    base = {r["strategy"]:r for r in rows if r["cost_bps"] == 100}
    book = original[.01]["W3"]
    assert len(book["trades"]) == 8 and not base["W3"]["cross_half_position"]
    first_end = 50000 + sum(t["pnl"] for t in book["trades"][:4])
    for h, start, offset in (("h1", 50000, 0), ("h2", first_end, 4)):
        static = base["W3"]
        assert static[h+"_start_equity"] == round(start, 2)
        assert static[h+"_top3_count"] == 3
        assert static[h+"_top3_pnl_cny"] == round(sum(t["pnl"] for t in book["trades"][offset+1:offset+4]), 2)
        assert static[h+"_ex_top3_pct"] == round(book["trades"][offset]["pnl"] / start * 100, 6)
        assert all(base[k][h+"_ex_top3_pct"] == 0 for k in (*controls, "CT_SIZE"))
    for issue in (dict(missing=["gap"]), dict(open_positions=[{"entry_at":days[-1]}]), dict(checks={"cash":False})):
        broken = task._diagnostics(book | issue)
        assert broken["h1_ex_top3_pct"] is broken["h2_ex_top3_pct"] is None

    class Market(dict):
        def progress(self, unit, n, total):
            progress.append((unit, n, total))

    progress = []
    market = Market(bars)
    market.daily, market.folder, market.hashes = daily, tmp_path, {}
    def run():
        return task._without_top3(original, rows, market, days, picks, rules, [], by_half=True)
    stress = run()
    assert progress[-1] == ("without half-top3 "+days[-1], 16, 16)
    assert {(r["strategy"], r["cost_bps"]) for r in stress} == {(s, 100) for s in ("W3", *controls, "CT_SIZE")}
    raw = (tmp_path / "without-half-top3.json").read_bytes()
    assert market.hashes["without-half-top3.json"] == task._hash(raw)
    replayed = task.json.loads(raw)["0.01"]
    assert len(replayed["W3"]["trades"]) == 2
    assert replayed["W3"]["periods"]["2026-H2"]["start_equity"] == 50000 + book["trades"][0]["pnl"]
    for r in stress:
        assert all(replayed[r["strategy"]]["checks"].values())
        assert r["omitted_count"] + r["blocked_count"] + r["unreached_count"] == 6
        assert r["unreached_count"] == 0
        assert [entry[0][5:7] for entry in r["omitted_entries"]] == ["06"]*3 + ["07"]*3
    green = next(r for r in stress if r["strategy"] == "CT_GREEN")
    assert green["omitted_count"] == 2 and green["blocked_count"] == 4
    assert all(t["code"] == B for t in replayed["CT_GREEN"]["trades"])
    progress.clear()
    assert run() == stress and not progress
    market.folder = tmp_path / "gap"
    market.folder.mkdir()
    market.daily = {k:v for k,v in daily.items() if k != (B, days[2])}
    gap = next(r for r in run() if r["strategy"] == "CT_GREEN")
    assert gap["missing"] and gap["unreached_count"] == 5 and gap["omitted_count"] == 1
    assert gap["return_pct"] is gap["h2_ex_top3_pct"] is None


def test_reuse_market_minutes_for_a_subset_and_fetch_only_new_codes(tmp_path):
    from contextlib import nullcontext
    from types import SimpleNamespace
    day, a, b, c = "2026-06-30", "600001", "600002", "600003"
    calls = []

    def query(sql, args):
        calls.append(args["codes"])
        rows = [(code, datetime.fromisoformat(day+" "+t), 10., 1000, 1e6, "qmt_datadir")
                for code in args["codes"] for t in sorted(task._GRID)]
        return SimpleNamespace(all=lambda: rows)

    engine = SimpleNamespace(connect=lambda: nullcontext(SimpleNamespace(execute=query)))
    market = task.Market(engine, tmp_path, 0)
    market.daily = {}
    market.prepare(day, [a, b])
    market.prepare(day, [a, c])
    assert calls == [[a, b], [c]]
    assert market.sources["qmt_datadir"] == 720
    resumed = task.Market(None, tmp_path, 0)
    resumed.prepare(day, [b, c])
    assert resumed.get((c, day)) == market.get((c, day))
    assert market.sources == resumed.sources and market.hashes == resumed.hashes
    conflict = tmp_path / (day + "-duplicate.json")
    task.save(conflict, {"bars": {b: []}, "sources": {}})
    with pytest.raises(ValueError, match="conflicting minute input"):
        task.Market(None, tmp_path, 0)
    resumed.minute_files[day, b].write_bytes(b"{}")
    with pytest.raises(ValueError, match="minute input changed"):
        resumed.prepare(day, [b])
