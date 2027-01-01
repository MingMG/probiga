"""Check dated issuer events against the existing order and evidence contracts."""
import numpy as np
import pytest

from server.engine.issuer_events import rank_notices
from server.engine.universe_ledger import GRID, limits, order
from server.engine.universe_replay import EVENT_CASES, EVENT_FILES, protocol, validate_request


def test_notice_file_is_required():
    req = dict(study="UNIVERSE_REPLAY", design="EVENT", source_job="f"*32, source_receipt="a"*64,
               capital=50000, bps=50, protocol=protocol(), files=dict.fromkeys(EVENT_FILES, "0"*64),
               selections=dict.fromkeys(("2025", "2026"), "b"*64))
    assert len(set(EVENT_CASES)) == len(EVENT_CASES) == 150
    validate_request(req)
    del req["files"]["notices.json"]
    with pytest.raises(ValueError):
        validate_request(req)


def test_notice_after_close_weekend_eligibility_and_reservation():
    days = list(map(str, np.busday_offset("2024-12-02", np.arange(75))))
    codes = ["000001", "600001", "688001", "600003"]
    data = {k: np.full((len(days), len(codes)), v) for k, v in
            dict(open=10., high=10.2, low=9.7, close=10., amount=3e8, volume=3e7, pre_close=10.,
                 excluded=0, suspended=0, unknown_name=0, ex_day=False).items()}
    panel = days, codes, data, [("2024-09-30", dict.fromkeys(codes, "J09"))]
    for key in ("open", "high", "low", "close", "pre_close"):
        data[key][:, 3] *= 5
    notices = [dict(kind="GUIDE", code=c, day=d, id="AN"+d.replace("-", "")+"001234")
               for c, d in zip(codes, ("2025-01-04", "2025-01-08", "2025-01-03", "2025-01-03"))]
    result = rank_notices(panel, "2025", notices)
    assert len(result["leaders"]) == 2
    pick, = result["plans"]["GUIDE"]
    assert pick["date"] == "2025-01-06" and pick["code"] == codes[0]
    data["close"][days.index(pick["date"]), 0] = 5.
    assert rank_notices(panel, "2025", notices)["plans"]["MIX"] == [pick]
    for bad in (notices[0], dict(notices[0], day="2025-01-03")):
        with pytest.raises(ValueError):
            rank_notices(panel, "2025", notices+[bad])


def test_prior_release_time_t1_gap_protection_and_sizing():
    days = list(map(str, np.busday_offset("2025-01-06", np.arange(10))))
    pick = dict(code="600001", industry="B", date=days[0], signal_date="2025-01-03", index=0,
                reference=10., published="2024-09-30", risk=2500, family="AWARD",
                disclosure="2025-01-05", article="AN20250105001234")
    market = {("600001", day): dict(frame=np.tile([1000, 1000, 1000, 1000, 9000], (len(GRID), 1)),
                      excluded=False, exit_verified=True, pre_close=10., close=10., **limits("600001", day, 10.))
              for day in days}

    def run(rule):
        return order(pick, days, market, rule, "PRIMARY")

    assert run("AMAM")["exit"] == days[1]+" 1035"
    assert run("PMAM")["entry"] == days[0]+" 1450"
    assert run("PMAM")["exit"] == days[1]+" 1035" and run("PMPM")["exit"] == days[1]+" 1450"
    assert run("DRIFT")["qty"] == 400 and run("SCALE")["qty"] == 200
    assert run("DRIFT")["exit"] == days[5]+" 1450"
    assert run("PRESS")["status"] == "PRICE_FILTER"
    market["600001", days[0]]["frame"][220:] = [975, 975, 975, 975, 9000]
    assert run("PRESS")["qty"] == 200
    market["600001", days[1]]["frame"][:100] = [900, 900, 900, 900, 9000]
    assert run("PMAM")["exit"] == days[1]+" 1450" and run("PMAM")["blocked"]
    pick["disclosure"] = days[0]
    with pytest.raises(ValueError):
        run("AMAM")


@pytest.mark.parametrize("rule,decision", [("AMAM", "1025"), ("PMAM", "1025"), ("PMPM", "1440")])
def test_halted_maturity_retains_planned_clock_before_next_session(rule, decision):
    days = list(map(str, np.busday_offset("2025-01-06", np.arange(8))))
    pick = dict(code="600001", industry="B", date=days[0], signal_date="2025-01-03", index=0,
                reference=10., published="2024-09-30", risk=2500, family="GUIDE",
                disclosure="2025-01-05", article="AN20250105001234")
    market = {("600001", d): dict(frame=np.tile([1000, 1000, 1000, 1000, 9000], (len(GRID), 1)),
                                 excluded=False, exit_verified=True, pre_close=10., close=10.,
                                 **limits("600001", d, 10.)) for d in days}
    market["600001", days[1]] = {"notice": "TEST_HALT"}
    t = order(pick, days, market, rule, "PRIMARY")
    assert t["exit_decision"] == days[1]+" "+decision
    assert t["reason"] == "TIME" and t["trigger"] is None
    assert t["blocked"] == [[days[1], "SUSPENDED", "TEST_HALT"]]
    assert t["exit"] == days[2]+" 1035"
