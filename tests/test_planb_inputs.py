"""Plan B reuses only a sealed replay and never starts its own worker."""
import json
import sys
import time

import pytest
from sqlalchemy import create_engine

from server.engine import planb_inputs as inputs
from tools import run_causal_research as replay


def test_index_identity_coverage_and_archive_integrity(tmp_path):
    from types import SimpleNamespace
    market = SimpleNamespace(folder=tmp_path, calendar=["2026-01-05", "2026-01-06"], hashes={})
    path = tmp_path / "sse-index.json"
    def bind(symbol="000001.SH", previous=3000):
        data = [[market.calendar[0], symbol, 3000, 2950], [market.calendar[1], symbol, 3200, previous]]
        path.write_text(json.dumps(data))
        return inputs._index_closes(market, replay._hash(path.read_bytes()))
    assert bind() == [3000, 3200]
    digest = market.hashes[path.name]
    with pytest.raises(ValueError, match="coverage"):
        bind("000001.SZ")
    with pytest.raises(ValueError, match="coverage"):
        bind(previous=3010)
    with pytest.raises(ValueError, match="digest mismatch"):
        inputs._index_closes(market, digest)


def test_supplement_requires_frozen_tape_and_matching_auction_and_turnover(tmp_path):
    import numpy as np
    from server.engine.causal_replay import _GRID
    folder = tmp_path / "research"
    folder.mkdir()
    market = replay.Market(None, folder, time.monotonic()+5)
    day, code = "2026-07-23", "002448"
    rows = [[t, 10., 10., 10., 10., 100, 1000] for t in ("09:30",) + _GRID]
    proof = [dict(code=code, date=day, bars=rows, file="data/stock_1m/SZ/002448.parquet",
                  sha256="f"*64, dataset="neigezhu/china-a-share-1min-ohlcv",
                  revision="ba589a11534825044fe5a6b84838f50ba8d8d188")]
    raw = json.dumps(proof).encode()
    digest = replay._hash(raw)
    path = tmp_path / f"planb-tape-{digest}.json"
    path.write_bytes(raw)
    market.daily = {(code, day): dict(suspended=False, open=10., high=10., low=10., close=10.,
                                      volume=24100, amount=241000, auction_open=10.)}
    np.savez(folder / "auction_0930.npz", days=[day], codes=[code], open=[[10.]], volume=[[100]], amount=[[1000]])
    inputs._supplement_minutes(market, digest)
    market.prepare(day, [code])
    assert len(market.get((code, day))) == 241
    # 002382 on July 29 has 6405072.03 in the auction, 6405072 in the minute file.
    auction = dict(days=[day], codes=[code], open=[[10.]], volume=[[100]])
    np.savez(folder / "auction_0930.npz", **auction, amount=[[1000.03]])
    inputs._supplement_minutes(market, digest)
    for amount in (999.99, 1001., np.nan):
        np.savez(folder / "auction_0930.npz", **auction, amount=[[amount]])
        with pytest.raises(ValueError, match="disagrees"):
            inputs._supplement_minutes(market, digest)
    np.savez(folder / "auction_0930.npz", **auction, amount=[[1000.]])
    market.daily[code, day]["volume"] += 1
    with pytest.raises(ValueError, match="disagrees"):
        inputs._supplement_minutes(market, digest)
    path.write_bytes(raw + b" ")
    with pytest.raises(ValueError, match="digest mismatch"):
        inputs._supplement_minutes(market, digest)


def test_opening_only_cannot_populate_a_full_tape_or_hide_bad_first_print():
    from types import SimpleNamespace
    import numpy as np
    day, code = "2026-08-05", "002304"
    rows = [["09:30", 41.94, 41.94, 41.94, 41.94, 21100, 884934],
            ["09:31", 42., 42., 41.72, 41.81, 168800, 7065002],
            ["14:07", 41.22, 41.22, 41.21, 41.21, 21000, 863303]]
    proof = dict(code=code, date=day, bars=rows, file="data/stock_1m/SZ/002304.parquet",
                 sha256="f"*64, dataset="neigezhu/china-a-share-1min-ohlcv",
                 revision="ba589a11534825044fe5a6b84838f50ba8d8d188")
    market = SimpleNamespace(planb_first_minutes={}, daily={(code, day): dict(
        suspended=False, open=41.94, auction_open=41.94, high=42., low=41.21, close=41.21,
        volume=sum(r[5] for r in rows), amount=sum(r[6] for r in rows))})
    auction = dict(days=[day], codes=[code], open=np.array([[41.94]]),
                   volume=np.array([[21100]]), amount=np.array([[884934]]))
    grid = ("09:31", "14:07")
    with pytest.raises(ValueError, match="invalid supplemental minute"):
        inputs._attach_session(market, proof, auction, grid)
    proof["scope"] = "OPENING_ONLY"
    inputs._attach_session(market, proof, auction, grid)
    assert market.planb_first_minutes[code, day] == (41.81, 168800, proof["dataset"])
    rows[1][-1] = 7000000
    market.daily[code, day]["amount"] = sum(r[6] for r in rows)
    with pytest.raises(ValueError, match="invalid opening minute"):
        inputs._attach_session(market, proof, auction, grid)


@pytest.fixture
def archive(tmp_path, monkeypatch):
    monkeypatch.setattr(inputs, "protocol", lambda: "f" * 64)
    original = dict(start="2026-01-05", end="2026-12-30", history_from=2024,
                    **{k + "_digest": "a" * 64 for k in ("archive", "auction", "flow", "reference", "industry")})
    encoded = json.dumps(original, sort_keys=True)
    key = replay._hash(encoded.encode())
    job = key[:32]
    source = tmp_path / job
    source.mkdir()
    day = original["start"]
    minute = day + "-1234567890abcdef"
    hashes = {}
    for name in ("auction_0930.npz", "dividends.json", "flow_evidence.json", "flow_receipts.csv.gz",
                 "industry_evidence.json", "reference_evidence.json", "shares_receipts.csv.gz",
                 "qmt_verified_replay_days.jsonl", "calendar", "shares", "sectors", "daily-" + day):
        data = name.encode()
        (source / (name if "." in name else name + ".csv.gz")).write_bytes(data)
        hashes[name] = replay._hash(data)
    replay.save(source / (minute + ".json"), dict(sources={"test": 1}, bars={"000001": [["09:31", 1]]}))
    hashes[minute] = replay._hash((source / (minute + ".json")).read_bytes())
    replay.save(source / "sources.json", dict(hashes=hashes, daily={day: {"rows": 1}}))
    replay.save(source / "replay.json", dict(request=original, dates=[day], mode="HISTORICAL_REPLAY",
                funding_eligible=False, real_order_authority=False,
                source_hash=replay._hash((source / "sources.json").read_bytes())))
    receipt = replay._hash((source / "replay.json").read_bytes())
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE st_job_v2 (job_id,job_type,status,request_json,idempotency_key,result_ref)")
        conn.exec_driver_sql("INSERT INTO st_job_v2 VALUES (?,?,?,?,?,?)",
                             (job, replay.JOB, "COMPLETED", encoded, key, receipt))
    dest = tmp_path / "new"
    dest.mkdir()
    yield engine, source, dest, original
    engine.dispose()


def test_submit_only_and_protocol_fence(archive, monkeypatch):
    engine, source, _, _ = archive
    registered = []
    monkeypatch.setattr(replay, "create_batch_engine", lambda **kwargs: engine)
    monkeypatch.setattr(replay, "load_project_env", lambda: None)
    monkeypatch.setattr(replay, "enqueue", lambda db, request: registered.append(request))
    monkeypatch.setattr(replay, "worker", lambda *_: pytest.fail("unexpected worker launch"))
    monkeypatch.setattr(sys, "argv", ["study", "--planb-study", source.name])
    replay.main()
    request, = registered
    assert request["study"] == "PLANB_ABLATION" and replay._job_type(request) == replay.JOB
    with pytest.raises(ValueError, match="protocol"):
        replay._job_type(dict(request, capital=1))


def test_refuse_unfinished_wrong_job_and_path(archive):
    engine, source, _, _ = archive
    with pytest.raises(ValueError, match="source job"):
        inputs.request_for(engine, "../" + source.name)
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE st_job_v2 SET status='RUNNING'")
    with pytest.raises(ValueError, match="completed"):
        inputs.request_for(engine, source.name)
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE st_job_v2 SET status='COMPLETED', idempotency_key='stale'")
    with pytest.raises(ValueError, match="incompatible"):
        inputs.request_for(engine, source.name)


def test_resume_reuses_tape_without_updating_source(archive, monkeypatch):
    engine, source, dest, original = archive
    request = inputs.request_for(engine, source.name)
    day = original["start"]

    def hydrate(market, params):
        assert "history_from" not in params and params["start"] == day
        assert market.engine is None
        market.daily_counts = {day: {"rows": 1}}
        market.hashes.update(json.loads((source / "sources.json").read_bytes())["hashes"])
        return [day], [], None, []

    monkeypatch.setattr(replay.Market, "inputs", hydrate)
    for _ in range(2):
        market = replay.Market(None, dest, time.monotonic() + 10)
        inputs._load(market, source, request, original)
        market.prepare(day, ["000001"])
        assert market.get(("000001", day)) == [["09:31", 1]]
        assert (dest / "progress.json").exists() and not (source / "progress.json").exists()
    (dest / "sectors.csv.gz").write_bytes(b"altered")
    with pytest.raises(ValueError, match="sectors"):
        inputs._load(market, source, request, original)


@pytest.mark.parametrize("name", ["sources.json", "replay.json", "daily-2026-01-05.csv.gz", "dividends.json"])
def test_reject_altered_evidence(archive, name):
    engine, source, dest, original = archive
    (source / name).write_bytes(b"altered")
    market = replay.Market(None, dest, time.monotonic() + 10)
    with pytest.raises(ValueError, match="digest mismatch"):
        inputs._load(market, source, inputs.request_for(engine, source.name), original)


def test_planb_binds_verified_cash_to_new_replay_only(archive):
    from types import SimpleNamespace

    from server.engine import replay_actions
    from server.engine.causal_replay import cash_dividend
    from tests.test_replay_actions import _mock, _rows

    _, source, dest, _ = archive
    row, notice, proof = _rows("000969", "AN202606111823459227")
    notice["title"] = "安泰科技:安泰科技股份有限公司2025年权益分派实施公告"
    request = dict(source_start="2026-01-05", end="2026-12-30")
    original = (source / "dividends.json").read_bytes()
    key = ("000969", "2026-06-18")
    path = dest / "planb-dividends.json"
    for batch in ("first", "next"):
        market = replay.Market(_mock([dict(row, batch_id=batch)], [notice]), dest, time.monotonic() + 10)
        market.daily = SimpleNamespace(actions={})
        inputs._supplement_dividends(market, request)
        assert market.hashes[path.name] == replay._hash(path.read_bytes())
        action, = json.loads(path.read_bytes())
        assert market.daily.actions == {key: action}
        assert action["scope"] == "RETROSPECTIVE_SETTLEMENT_ONLY"
        assert action["record_date"] == "2026-06-17" and action["source_batch"] == "first"
        payment = cash_dividend({"dividend": action, "pre_close": 24.45}, 24.65, 100, key[1])
        assert (payment["gross"], payment["tax"], payment["net"]) == (20., 4., 16.)
        assert cash_dividend({"dividend": action, "pre_close": 24.40}, 24.65, 100, key[1]) is None
    assert (source / "dividends.json").read_bytes() == original
    assert not (source / path.name).exists()
    assert replay_actions._verified(row, dict(notice, title="未核验公告"), proof) is None
    replay.save(path, [dict(action, gross_per_share=.21)])
    market.engine = _mock([row], [notice])
    market.daily.actions = {}
    with pytest.raises(ValueError, match="evidence changed"):
        inputs._supplement_dividends(market, request)
    assert not market.daily.actions


def test_reingestion_does_not_overwrite_sealed_events_or_allow_conflicts(archive, monkeypatch):
    from types import SimpleNamespace

    from server.engine import replay_actions

    _, _, dest, _ = archive
    request = dict(source_start="2026-01-05", end="2026-12-30")
    market = replay.Market(None, dest, time.monotonic() + 10)
    old = dict(code="000969", ex_date="2026-06-18", source_batch="old", received_at="old",
               gross_per_share=.2, event_id="issuer-event", scope="RETROSPECTIVE_SETTLEMENT_ONLY")
    market.daily = SimpleNamespace(actions={(old["code"], old["ex_date"]): old})
    latest = dict(old, source_batch="new", received_at="new")
    monkeypatch.setattr(replay_actions, "load_actions", lambda *args: [latest])
    inputs._supplement_dividends(market, request)
    assert market.daily.actions[old["code"], old["ex_date"]] == old
    assert json.loads((dest / "planb-dividends.json").read_bytes()) == []
    latest["gross_per_share"] = .25
    with pytest.raises(ValueError, match="conflicts with archive"):
        inputs._supplement_dividends(market, request)
    latest["ex_date"] = "2026-06-19"
    with pytest.raises(ValueError, match="ambiguous"):
        inputs._supplement_dividends(market, request)
