"""Plan B reuses only a sealed replay and never starts its own worker."""
import json
import sys
import time

import pytest
from sqlalchemy import create_engine

from server.engine import planb_inputs as inputs
from tools import run_causal_research as replay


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
