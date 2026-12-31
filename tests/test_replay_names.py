import gzip
from hashlib import sha256
import json

import numpy as np
import pandas as pd
import pytest

from integrations.bigqmt.reference_capture import SCHEMA, _canonical, _digest
from server.engine import replay_names as names


DAY = "2026-11-23"


def test_east_group_excludes_late_ordinary_name_only_during_warning():
    from server.engine.causal_research import exclude_risk_warnings

    # The 2025-11-14 candidate was archived as eligible following the 2026 removal.
    sessions = ["2024-07-05", "2024-07-09", "2025-11-14", "2026-01-12", "2026-01-14"]
    mask = np.zeros((len(sessions), 2), dtype=bool)
    exclude_risk_warnings(mask, sessions, {"300376": 0, "300375": 1})
    assert mask[:, 0].tolist() == [False, True, True, True, False]
    assert not mask[:, 1].any()


def archive(folder, monkeypatch, *, captured="2026-11-22T11:40:38", duplicate=False):
    scope = dict(observation_date="2026-11-22")
    cap = dict(status="ok", source="gj_big_qmt_inner", read_only=True,
               real_order_authority=False, strategy_identity_status="BOUND")
    rows = [dict(stock_code=c, qmt_code=c+".SZ", exchange="SZ", list_date=20070328, short_name=n)
            for c, n in [("002122","ST汇洲"), ("300351","永贵电器"), ("000972","*ST中基"),
                         ("000001","平安银行"), ("000002","测试退"), ("000003","")]]
    rows.append(dict(stock_code="603955", qmt_code="603955.SH", exchange="SH",
                     list_date=20170310, short_name="大千生态"))
    if duplicate:
        rows.append(rows[0].copy())
    request = dict(method="instrument_details", args=[[r["qmt_code"] for r in rows]], kwargs=dict(iscomplete=True))
    part = dict(schema=SCHEMA, scope=scope, request=request, value=dict(rows=rows),
                evidence=dict(started_at="2026-11-22T11:37:00", captured_at=captured,
                              capabilities_before=cap, capabilities_after=cap))
    part["sha256"] = _digest(part)
    root = folder / _digest(scope)
    root.mkdir()
    path = root / f"partition-{_digest(request)}.json.gz"
    path.write_bytes(gzip.compress(_canonical(part)))
    monkeypatch.setattr(names, "_BATCHES", {DAY: (scope["observation_date"], root.name, _digest([part["sha256"]]))})
    return path


def receipts(tmp_path, monkeypatch):
    archive(tmp_path, monkeypatch)
    digest = sha256(_canonical(names._extract(tmp_path, DAY))).hexdigest()
    monkeypatch.setattr(names, "_FILES", {DAY: digest})
    return names.build_name_evidence(tmp_path, tmp_path)


@pytest.mark.parametrize("dtype", ["int64","bool"])
def test_only_unknown_eligible_rows_change(tmp_path, monkeypatch, dtype):
    meta = receipts(tmp_path, monkeypatch)
    assert names.build_name_evidence(tmp_path, tmp_path) == meta
    part = pd.DataFrame(dict(trade_date=[DAY]*8 + ["2026-11-24"],
        stock_code=["002122","000972","000002","000003","000004","000001","300351","603955","000001"],
        unknown_name=[1,1,1,1,1,0,1,1,1], excluded=[1]*9, suspended=[0]*6+[1,0,0]))
    part = part.astype(dict(unknown_name=dtype, excluded=dtype))
    hashes = {}
    original = part.copy()
    names.apply_names(part, tmp_path, None, hashes)
    assert part.equals(original) and not hashes
    names.apply_names(part, tmp_path, meta, hashes)
    assert part.excluded.tolist() == [0,1,1,1,1,1,1,0,1]
    assert part.unknown_name.tolist() == [0,0,0,1,1,0,1,0,1]
    assert hashes == {meta[DAY]["file"]: meta[DAY]["sha256"]}
    assert part.dtypes.equals(original.dtypes)


def test_ipo_stays_excluded_on_listing_day(tmp_path, monkeypatch):
    day = "2026-10-22"
    observed, scope, _ = names._BATCHES[day]
    doc = dict(trade_date=day, scope=scope, observation_date=observed,
               partitions={"part": observed+"T00:03:42"}, records={"301718":["通则康威","part"]},
               notices={"301718":{"kind": names._NOTICES[day]["301718"][-1]}})
    raw = _canonical(doc)
    meta = names._metadata(doc, raw)
    (tmp_path / meta["file"]).write_bytes(raw)
    monkeypatch.setitem(names._FILES, day, meta["sha256"])
    frame = pd.DataFrame([dict(trade_date=day, stock_code="301718", unknown_name=1, excluded=1, suspended=0)])
    names.apply_names(frame, tmp_path, {day:meta}, {})
    assert frame.unknown_name.tolist() == [0] and frame.excluded.tolist() == [1]


def test_rehashed_substitute_rejected_before_use(tmp_path, monkeypatch):
    meta = receipts(tmp_path, monkeypatch)
    path = tmp_path / meta[DAY]["file"]
    raw = path.read_bytes().replace("*ST中基".encode(), "中基健康".encode())
    path.write_bytes(raw)
    meta[DAY]["sha256"] = sha256(raw).hexdigest()
    with pytest.raises(ValueError, match="digest mismatch"):
        names.apply_names(pd.DataFrame({"trade_date":[DAY]}), tmp_path, meta, {})
    with pytest.raises(ValueError, match="already differs"):
        names.build_name_evidence(tmp_path, tmp_path)


@pytest.mark.parametrize("invalid", ["late","duplicate","tampered"])
def test_bad_archive_never_publishes(tmp_path, monkeypatch, invalid):
    kwargs = dict(captured=DAY+"T09:26:00") if invalid=="late" else {}
    path = archive(tmp_path, monkeypatch, duplicate=invalid=="duplicate", **kwargs)
    if invalid=="tampered":
        doc = json.loads(gzip.decompress(path.read_bytes()))
        doc["value"]["rows"][0]["short_name"] = "汇洲智能"
        path.write_bytes(gzip.compress(_canonical(doc)))
    with pytest.raises(ValueError, match="invalid name partition|ambiguous name"):
        names.build_name_evidence(tmp_path, tmp_path)
    assert not list(tmp_path.glob("names-*.json"))
