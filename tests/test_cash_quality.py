import numpy as np
import pandas as pd
import pytest

from server.engine.cash_quality import breadth, periods, rank_quality, reports, snapshot
from server.engine.universe_replay import QUALITY_CASES, QUALITY_FILES, protocol, validate_request


def statement(code, period, revision, roe, bps=4):
    return dict(stock_code=code, report_date=period, published_at="2023-10-25 12:00:00",
                notice_date="2023-10-26", source_update_date=revision, usable=revision,
                roe_wtd=roe, net_asset_ps=bps, oper_cf_ps=1.)


def test_publication_revisions_and_same_day_ambiguity():
    period = "2023-09-30"
    frame = pd.DataFrame([statement("600000", period, date, value) for date, value in
                          [("2024-01-01", 1), ("2024-01-01", 1), ("2024-02-01", 2),
                           ("2024-02-01", 3), ("2024-03-01", 4)]])
    data = reports(frame)
    assert snapshot(data, period, "2024-01-01").empty
    assert snapshot(data, period, "2024-02-01").roe_wtd.tolist() == [1]
    assert snapshot(data, period, "2024-02-02").empty
    assert snapshot(data, period, "2024-03-02").roe_wtd.tolist() == [4]
    frame.loc[0, "source_update_date"] = "2026-12-31"
    with pytest.raises(ValueError, match="availability"):
        reports(frame)


def test_locked_dates_and_market_width():
    assert periods("2025-05-31") == ("2023-09-30", "2023-06-30")
    assert periods("2025-06-01") == ("2024-03-31", "2023-09-30")
    assert periods("2025-10-01") == ("2024-06-30", "2024-03-31")
    assert periods("2025-12-01") == ("2024-09-30", "2024-06-30")
    c = np.full((22, 4), 11.)
    c[20, :2] = 12
    use = np.ones(4, bool)
    assert breadth(c, 20, use)["open_market"]
    assert not breadth(c, 20, ~use)["open_market"]
    c[0] = 13
    assert not breadth(c, 20, use)["open_market"]


def test_gate_skips_whole_basket_and_previous_book_requires_earlier_release():
    days = list(map(str, np.busday_offset("2024-10-01", np.arange(115))))
    codes = [str(600000+i) for i in range(40)] + ["688000"]
    shape = len(days), len(codes)
    c = 10+np.random.default_rng(10).uniform(-.1, .1, shape)
    s = next(i for i, day in enumerate(days) if day.startswith("2025"))-1
    c[s] = 10.2
    c[s+24] = 9.8
    x = {k: np.full(shape, v) for k, v in
         dict(open=10., high=10.3, low=9.7, volume=3e7, excluded=0, suspended=0,
              unknown_name=0, ex_day=False, amount=5e8).items()}
    x.update(close=c, pre_close=np.vstack((c[0], c[:-1])))
    panel = days, codes, x, [("2024-09-30", dict(zip(codes, codes)))]
    frame = pd.DataFrame([statement(code, p, days[s-40] if i == 39 and p.endswith("06-30") else
                                    "2024-05-01", i) for i, code in enumerate(codes) for p in periods(days[s])])
    res = rank_quality(panel, "2025", frame)
    assert res["coverage"][0]["qualified"] == 39
    assert res["coverage"][1]["qualified"] == 40
    gated = res["plans"]["GATED"]
    assert gated and gated == [dict(p, family="GATED") for p in res["plans"]["JOINT"] if p["index"] == s+1]
    assert all(p["code"] != "688000" for plan in res["plans"].values() for p in plan)
    c[s+1] = 10.1
    assert rank_quality(panel, "2025", frame)["plans"]["GATED"] == gated


def test_quality_requires_frozen_financial_source():
    req = dict(study="UNIVERSE_REPLAY", design="QUALITY", capital=50000, bps=50, protocol=protocol(),
               source_job="1"*32, source_receipt="2"*64, selections={s: "0"*64 for s in ("2025", "2026")},
               files={k: "3"*64 for k in QUALITY_FILES})
    validate_request(req)
    assert len(set(QUALITY_CASES)) == 180
    req["files"].pop("fundamentals.csv.gz")
    with pytest.raises(ValueError):
        validate_request(req)
