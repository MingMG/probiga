"""Bind Plan B to the inputs of a completed, immutable historical replay."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import time

from sqlalchemy import text

from tools import run_causal_research as replay


def protocol():
    modules = (
        "planb_inputs", "planb_study", "planb_auction", "planb_pair", "paper_research",
        "verified_strategy", "solo_risk_guard", "strategy_four_lanes", "strategy_rule_replay",
        "causal_research", "causal_replay", "replay_actions", "replay_archive", "replay_names",
        "market_truth",
    )
    files = [f"server/engine/{name}.py" for name in modules] + [
        replay.SCRIPT, "server/common/research_execution_math.py",
        "server/common/capital_flow_source_contract.py", "server/common/qmt_history_coverage.py",
        "integrations/qmt/datadir.py",
    ]
    digest = hashlib.sha256()
    for name in files:
        digest.update(name.encode() + b"\0")
        digest.update((replay.ROOT / name).read_bytes().replace(b"\r\n", b"\n"))
    return digest.hexdigest()


def _request(job, receipt):
    if not re.fullmatch("[0-9a-f]{32}", job) or not re.fullmatch("[0-9a-f]{64}", receipt):
        raise ValueError("invalid Plan B source identity")
    return dict(study=replay.PLANB, source_job=job, source_receipt=receipt, protocol=protocol(),
                capital=50000, start="2025-12-01", source_start="2026-01-05", end="2026-12-30")


def validate_request(request):
    if request != _request(request.get("source_job", ""), request.get("source_receipt", "")):
        raise ValueError("Plan B protocol changed after registration")


def _source(engine, job):
    if not re.fullmatch("[0-9a-f]{32}", job):
        raise ValueError("invalid Plan B source job")
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT request_json, idempotency_key, result_ref FROM st_job_v2
            WHERE job_id=:job AND job_type=:kind AND status='COMPLETED'
        """), dict(job=job, kind=replay.JOB)).one_or_none()
    if not row:
        raise ValueError("Plan B requires a completed causal replay")
    original = json.loads(row.request_json)
    key = replay._hash(json.dumps(original, sort_keys=True).encode())
    request = _request(job, row.result_ref or "")
    if (key != row.idempotency_key or job != key[:32] or "study" in original
            or original.get("start") != request["source_start"] or original.get("end") != request["end"]
            or not all(re.fullmatch("[0-9a-f]{64}", original.get(k + "_digest", ""))
                       for k in ("archive", "auction", "flow", "reference", "industry"))):
        raise ValueError("incompatible Plan B source protocol")
    return request, original


def request_for(engine, job):
    return _source(engine, job)[0]


def _verified(path: Path, expected):
    data = path.read_bytes()
    if replay._hash(data) != expected:
        raise ValueError(f"Plan B source digest mismatch: {path.name}")
    return data


def _load(market, source, request, original):
    report = json.loads(_verified(source / "replay.json", request["source_receipt"]))
    if (report["request"] != original or report["mode"] != "HISTORICAL_REPLAY"
            or report["funding_eligible"] is not False or report["real_order_authority"] is not False):
        raise ValueError("invalid Plan B source replay")
    manifest = json.loads(_verified(source / "sources.json", report["source_hash"]))
    hashes = manifest["hashes"]
    # Never write progress into the source job. Only copy the inputs read by Market.inputs.
    evidence = {"auction_0930.npz", "dividends.json", "flow_evidence.json", "flow_receipts.csv.gz",
                "industry_evidence.json", "reference_evidence.json", "shares_receipts.csv.gz",
                "qmt_verified_replay_days.jsonl"}
    required = evidence | {"calendar", "sectors", "shares"}
    required.update("daily-" + d for d in sorted(manifest["daily"])[::10])
    if not manifest["daily"] or not required <= hashes.keys():
        raise ValueError("incomplete Plan B input manifest")
    for i, (key, digest) in enumerate(hashes.items()):
        if i % 100 == 0:
            market.progress("Plan B archive", i, len(hashes))
        if re.fullmatch(r"\d{4}-\d\d-\d\d-[0-9a-f]{16}", key):
            # Index the original minute tapes in place. Market.prepare fetches only gaps.
            market._read_minutes(source / (key + ".json"))
            if market.hashes[key] != digest:
                raise ValueError(f"Plan B minute digest mismatch: {key}")
            continue
        if key in evidence or re.fullmatch(r"names-\d{4}-\d\d-\d\d\.json", key):
            name = key
        elif key in {"calendar", "sectors", "shares"} or re.fullmatch(r"daily-\d{4}-\d\d-\d\d", key):
            name = key + ".csv.gz"
        else:
            continue
        path = market.folder / name
        if path.exists():
            _verified(path, digest)
        else:
            tmp = path.with_suffix(".part")
            tmp.write_bytes(_verified(source / name, digest))
            replay._receipt_io(tmp.replace, path)
    # With no engine attached a missing daily partition cannot silently refresh from live SQL.
    inputs = dict(original)
    inputs.pop("history_from", None)
    dates, *_ = market.inputs(inputs)
    if (dates != report["dates"] or market.daily_counts != manifest["daily"]
            or any(market.hashes.get(k) != hashes[k] for k in required)):
        raise ValueError("Plan B archived coverage changed")


def run(engine, folder, request):
    from server.engine import planb_study

    expected, original = _source(engine, request["source_job"])
    if request != expected:
        raise ValueError("Plan B source or protocol changed")
    market = replay.Market(None, folder, time.monotonic() + 1200)
    _load(market, folder.parent / request["source_job"], request, original)
    market.engine = engine
    receipt = planb_study.run(market, request)
    _verified(folder / "replay.json", receipt)
    return receipt
