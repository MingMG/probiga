"""Deterministic medium-horizon checks. Never invoke a worker or a data provider."""
from datetime import date, timedelta

import hashlib
import json

import numpy as np
import pandas as pd
import pytest

from server.engine.medium_horizon import HOLD, confirm_estimates, factors, rank_medium, reserve, revisions
from server.engine.universe_ledger import GRID, limits, order
from server.engine.universe_replay import MEDIUM_CASES, MEDIUM_FILES, experiment, protocol, validate_request


def _report(day, eps, org="700", created=None):
    return dict(id="AP"+day.replace("-", "")+"0000000000", published=day,
                created=created or day, ap_date=day, usable=max(day, created or day),
                org=org, code="600001", fy26=eps, fy27="")


def test_annual_estimates_never_join_different_brokers_or_cross_missing_publications():
    reports = pd.DataFrame([_report("2024-11-01", "1.00"), _report("2024-12-01", "", "702"),
                            _report("2025-01-02", "1.25", created="2025-01-06"),
                            _report("2025-01-07", ""), _report("2025-02-01", "1.35")])
    records = revisions(reports, [["600001", "2024-12-20", "2024-12-08", "hash", 0, 2, None]])
    assert len(records) == 1 and records.reset.iloc[0] == 1
    assert records.iloc[0].public_date == "2025-01-06" and records.iloc[0].period == "2026-12-31"
    reports.loc[2, "usable"] = "2025-01-02"
    with pytest.raises(ValueError, match="clock"):
        revisions(reports, [])


def _panel():
    dates = [str(d) for d in np.busday_offset("2024-10-10", np.arange(90))]
    codes = ["6000%02d" % i for i in range(1, 11)]
    size = (len(dates), len(codes))
    fields = {k: np.full(size, val) for k, val in dict(high=10.2, low=9.8, close=10., open=10.,
              pre_close=10., volume=3e7, amount=3e8, unknown_name=0, excluded=0,
              suspended=0, ex_day=False).items()}
    return dates, codes, fields, [("2024-09-30", dict.fromkeys(codes, "J09"))]


def test_event_created_at_the_close_is_not_available_that_morning():
    panel = _panel()
    records = revisions(pd.DataFrame([_report("2024-12-09", "1.00"), _report("2025-01-06", "1.25")]), [])
    result = rank_medium(panel, "2025", records)
    first = result["plans"]["REVISION"][0]
    assert first["date"] == "2025-01-07"
    assert all(p["date"] > p["revision"]["public_date"] for p in result["leaders"] if "revision" in p)
    assert not reserve([first], dict(first, index=first["index"]+6))
    assert reserve([first], dict(first, index=first["index"]+HOLD))


def test_industry_spread_requires_ten_members_and_an_explained_reference_reset():
    days, codes, x, _ = _panel()
    line = np.linspace(8., 10., len(days))
    x["close"][:] = line[:, None]
    x["pre_close"][1:] = x["close"][:-1]
    x["high"][:] = x["close"]+.1
    x["low"][:] = x["close"]-.1
    def sector():
        choices, _, _ = factors(x, 70, np.ones(10, bool), np.repeat("I", 10))
        return choices["SECTOR"][0].sum()
    assert sector() == 10
    x["pre_close"][31, 0] -= .2
    assert sector() == 0
    x["ex_day"][31, 0] = True
    assert sector() == 10


def _plan():
    days = [str(date(2025, 1, 6)+timedelta(days=n)) for n in range(13)]
    data = {("600001", d): dict(excluded=False, exit_verified=True, pre_close=10., close=10.,
            frame=np.tile([1000, 1000, 1000, 1000, 9000], (len(GRID), 1)),
            **limits("600001", d, 10.)) for d in days}
    p = dict(index=0, date=days[0], code="600001", published="2024-09-30", signal_date="2025-01-03",
             floor=9.90, risk=3500, industry="J09", reference=10., family="REVISION")
    return p, days, data


def test_cost_capacity_and_ex_date_do_not_use_future_outcomes():
    p, days, data = _plan()
    t = order(p, days, data, "RUN", "PRIMARY")
    assert t["qty"] == 700 and t["budget"] == 7500
    assert t["decision"].endswith("1025") and t["exit"] == days[10]+" 1450"
    assert t["fee_in"] == 4007 and t["fee_out"] == 4357
    assert order(p, days, data, "CLOSE", "PRIMARY")["qty"] == 300
    assert order(p, days, data, "RUN", "HIGHCOST")["fee_in"] == 5757
    data["600001",days[6]]["distribution"] = days[2]
    t = order(p, days, data, "CARRY", "PRIMARY")
    assert t["reason"] == "ACTION" and t["exit"] == days[3]+" 1035"
    data["600001",days[6]]["distribution"] = "2025-01-03"
    assert order(p, days, data, "RUN", "PRIMARY")["status"] == "ANNOUNCED_ACTION"


def test_missing_window_and_weighted_diagnostic():
    p, days, data = _plan()
    entry = data["600001",days[0]]
    entry["frame"][60,1] = 1008
    assert order(p, days, data, "RUN", "WEIGHTED")["buy"] == 1000
    assert order(p, days, data, "RUN", "PRIMARY")["buy"] == 1008
    entry["excluded_windows"] = ["1024"]
    assert order(p, days, data, "RUN", "EARLY")["status"] == "MISSING"
    assert order(p, days, data, "RUN", "PRIMARY")["status"] == "FILLED"
    data["600001",days[1]]["frame"][55,:4] = 985
    assert order(p, days, data, "FLOOR", "PRIMARY")["reason"] == "STRUCTURE"


def test_sealed_family_does_not_accept_a_short_horizon_request():
    req = dict(study="UNIVERSE_REPLAY", design="MEDIUM", source_job="a"*32, capital=50000, bps=50,
               protocol=protocol(), files=dict.fromkeys(MEDIUM_FILES, "b"*64), source_receipt="c"*64,
               selections=dict.fromkeys(["2025", "2026"], "d"*64))
    validate_request(req)
    assert len(MEDIUM_CASES) == len(set(MEDIUM_CASES)) == 125
    with pytest.raises(ValueError):
        validate_request(dict(req, design="INTRADAY"))


def test_all_sixteen_paths_and_retained_order_digests():
    inputs = {}
    for year in ("2025", "2026"):
        p, days, data = _plan()
        dates = [day.replace("2025", year) for day in days]
        dates += [year+"-07-01"]
        positions = {("600001", d.replace("2025", year)): row for (_, d), row in data.items()}
        inputs[year] = dates, {"REVISION": [dict(p, date=dates[0])]}, positions
    outcome = experiment(inputs, "REVISION", "RUN", "PRIMARY")
    assert len(outcome["continuous"]) == 16 and not outcome["met_metrics"]
    for entry in outcome["years"].values():
        payload = json.dumps(entry["orders"], sort_keys=True, allow_nan=False).encode()
        assert set(entry["rerun_hashes"].values()) == {hashlib.sha256(payload).hexdigest()}


def test_rounded_upgrade_cannot_claim_a_buy_or_change_the_reservation():
    p, days, data = _plan()
    p.update(revision=dict(period="2026-12-31", prior_id="old", current_id="new",
                           prior_date="2024-11-14", public_date="2024-12-27", prior=.7, current=.8))
    docs = {"old/2026-12-31": dict(feed=.7, eps=.74, code=p["code"], public_date="2024-11-14"),
            "new/2026-12-31": dict(feed=.8, eps=.75, code=p["code"], public_date="2024-12-27")}
    confirm_estimates({"REVISION": [p]}, docs)
    t = order(p, days, data, "CARRY", "PRIMARY")
    assert t["status"] == "INSUFFICIENT_REVISION" and "entry" not in t and t["expiry"] == days[-1]
    docs["new/2026-12-31"]["public_date"] = days[0]
    with pytest.raises(ValueError, match="forecast document"):
        confirm_estimates({"REVISION": [p]}, docs)


def test_zero_is_a_real_estimate_and_capital_reset_can_precede_archive_creation():
    reports = pd.DataFrame([_report("2024-11-01", "0", created="2024-11-06"),
                            _report("2024-11-12", ".85")])
    actions = [["600001", "2024-11-04", "2024-10-29", "hash", 0, 2, None]]
    pair, = revisions(reports, actions).to_dict("records")
    assert pair["prior"] == 0 and pair["reset"] == 1
