"""Small synthetic orders only. No production market reads, job submission or trade calls."""
import numpy as np
import pytest

from server.engine.universe_ledger import GRID, limits, order
from server.engine.universe_selection import _reserve, rank


DAYS = ["2025-02-" + d for d in ("10", "11", "12", "13", "14", "17", "18")]
CODE = "600000"
PICK = dict(code=CODE, index=0, signal_date="2025-02-07", date=DAYS[0],
            published="2024-09-30", family="TURN", industry="CAPCO:J66", reference=10., risk=5000)


@pytest.fixture
def tape():
    return {(CODE, day): dict(frame=np.tile([1000, 1000, 1000, 1000, 50000], (len(GRID), 1)),
                              excluded=False, exit_verified=True, close=10., pre_close=10.,
                              **limits(CODE, day, 10.)) for day in DAYS}


def test_budget_inner_volume_and_adverse_price_use_separate_windows(tape):
    m = tape[CODE, DAYS[0]]["frame"]
    m[GRID.index("1001"):GRID.index("1004"), 4] = 3000
    result = order(PICK, DAYS, tape, "BASE", "PRIMARY")
    assert (result["qty"], result["buy_volume"], result["cap"]) == (900, 9000, 1010)
    assert (result["fee_in"], result["fee_out"], result["net"]) == (5009, 5459, -10468)
    m[GRID.index("1003"), 4] -= 1
    assert order(PICK, DAYS, tape, "BASE", "PRIMARY")["status"] == "INSUFFICIENT_VOLUME"
    assert order(PICK, DAYS, tape, "RISK", "PRIMARY")["qty"] == 400
    m[GRID.index("1003"), 4] += 1
    m[GRID.index("0959"), 1] = 1011
    assert order(PICK, DAYS, tape, "BASE", "PRIMARY")["status"] == "ABOVE_CAP"
    assert order(PICK, DAYS, tape, "BASE", "TOUCH")["buy"] == 1010


def test_no_same_day_exit_and_blocked_stop_survives_recovery(tape):
    tape[CODE, DAYS[0]]["frame"][GRID.index("1440"), :4] = 940
    next_day = tape[CODE, DAYS[1]]["frame"]
    next_day[GRID.index("0955"), :4] = 950
    next_day[GRID.index("1005"), 2] = 900
    result = order(PICK, DAYS, tape, "BASE", "PRIMARY")
    assert result["entry"] == DAYS[0] + " 1005"
    assert result["exit_decision"] == DAYS[1] + " 0955"
    assert result["blocked"] == [[DAYS[1], "0959", "LIMIT_DOWN"]]
    assert result["reason"] == "STOP" and result["exit"] == DAYS[1] + " 1450"


def test_deadline_and_missing_evidence_are_not_fills(tape):
    tape[CODE, DAYS[5]]["frame"][:, 4] = 0
    result = order(PICK, DAYS, tape, "BASE", "PRIMARY")
    assert result["exit_decision"] == DAYS[5] + " 1440"
    assert result["exit"] == DAYS[6] + " 1005"
    tape[CODE, DAYS[6]]["frame"][:, 4] = 0
    assert order(PICK, DAYS, tape, "BASE", "PRIMARY")["status"] == "UNSOLD"
    tape[CODE, DAYS[6]]["frame"] = None
    missing = order(PICK, DAYS, tape, "BASE", "PRIMARY")
    assert missing["status"] == "MISSING" and missing["date"] == DAYS[6]


@pytest.mark.parametrize("public", ["2025-02-07", DAYS[0], DAYS[2]])
def test_only_prior_public_distributions_can_veto_entry(tape, public):
    tape[CODE, DAYS[3]]["distribution"] = public
    result = order(PICK, DAYS, tape, "BASE", "PRIMARY")
    if public < DAYS[0]:
        assert result["status"] == "ANNOUNCED_ACTION" and "entry" not in result
    else:
        assert result["status"] == "MISSING" and result["date"] == DAYS[3]
        assert result["entry"] == DAYS[0] + " 1005"


def test_rejected_pick_keeps_its_reservation(tape):
    tape[CODE, DAYS[0]]["excluded"] = True
    assert order(PICK, DAYS, tape, "BASE", "PRIMARY")["status"] == "RESTRICTED"
    other = dict(PICK, code="600001", industry="CAPCO:C13")
    assert not _reserve([PICK], other)
    assert not _reserve([PICK], dict(other, index=2))
    assert _reserve([PICK], dict(other, index=3))
    assert not _reserve([PICK], dict(other, index=6, industry=PICK["industry"]))
    assert not _reserve([PICK], dict(other, index=6, code=CODE))
    assert not _reserve([PICK, dict(other, index=3)], dict(other, index=6, code="000001", industry="CAPCO:G55"))


def test_rank_is_frozen_before_entry_and_reserves_all_seven_sessions():
    days = [str(d) for d in np.busday_offset("2025-02-10", np.arange(28))]
    codes = [CODE, "600001", "688001"]
    x = {k: np.full((28, 3), v) for k, v in dict(open=10., close=10., pre_close=10.,
         high=10., low=10., amount=3e8, volume=3e7, excluded=0, unknown_name=0,
         suspended=0, ex_day=False).items()}
    x["close"][20] = x["high"][20] = 10.5
    x["amount"][15:20] = 1.8e8
    x["amount"][20] = [5e8, 4e8, 8e8]
    published = [("2024-09-30", dict.fromkeys(codes, "CAPCO:J66"))]
    panel = (days, codes, x, published)
    pick, = rank(panel, "2025")["plans"]["PULSE"]
    assert pick["code"] == CODE and pick["date"] == days[21]
    x["excluded"][21, 0] = 1
    assert rank(panel, "2025")["plans"]["PULSE"] == [pick]
    short = (days[:-1], codes, {k: v[:-1] for k, v in x.items()}, published)
    assert rank(short, "2025")["plans"]["PULSE"] == []


def test_extended_board_codes_and_entry_evidence(tape):
    assert limits("302132", DAYS[0], 10.)["limit_up"] == 12.
    assert limits("920000", DAYS[0], 10.)["limit_down"] == 7.
    for change in (dict(code="688001"), dict(published=DAYS[0]), dict(signal_date=DAYS[0])):
        with pytest.raises(ValueError):
            order({**PICK, **change}, DAYS, tape, "BASE", "PRIMARY")
