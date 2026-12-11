"""Compact verified daily PIT fact snapshots shared by daily pool and backtest.

Each verified daily snapshot is keyed strictly by immutable source-batch
identity (never by caller ``decision_at`` or ``requested_at``), stored as
zlib-compressed, SHA-256-verified artifacts via ``FormalAnalysisStore``, and
enforces point-in-time knowledge bounds (``known_at <= decision_at`` and
``fact_cutoff_at <= fact_cutoff_at``) on every load so zero look-ahead is
possible.
"""

from __future__ import annotations

from datetime import date, datetime
import json
from typing import Any, Iterable, Mapping

from sqlalchemy.engine import Engine

from server.common.formal_analysis_store import FormalAnalysisStore


FINANCE_SNAPSHOT_STAGE = "pit_verified_daily_finance_v1"
EVENT_SNAPSHOT_STAGE = "pit_verified_daily_events_v1"
_CHUNK_CODES = 250


def finance_daily_snapshot_generation(
    *,
    as_of_date: date | str,
    seal_id: str,
    batch_root_sha256: str,
) -> str:
    from server.common import pit_facts as pit

    target = pit._date_value(as_of_date, required=True)
    return pit.canonical_hash({
        "schema": "probiga.pit-verified-daily-finance.v1",
        "as_of_date": target.isoformat(),
        "seal_id": str(seal_id),
        "batch_root_sha256": str(batch_root_sha256),
    })


def event_daily_snapshot_generation(
    *,
    source: str,
    batch_id: str,
    batch_root_hash: str,
    window_start: date | str,
    window_end: date | str,
) -> str:
    from server.common import pit_facts as pit

    start = pit._date_value(window_start, required=True)
    end = pit._date_value(window_end, required=True)
    return pit.canonical_hash({
        "schema": "probiga.pit-verified-daily-events.v1",
        "source": str(source),
        "batch_id": str(batch_id),
        "batch_root_hash": str(batch_root_hash),
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
    })


def save_verified_daily_finance_snapshot(
    engine: Engine,
    *,
    as_of_date: date | str,
    seal_id: str,
    batch_root_sha256: str,
    known_at: datetime | str,
    fact_cutoff_at: datetime | str,
    facts: Mapping[str, Any],
    coverage: Mapping[str, Any],
    statuses: Mapping[str, str],
    reasons: Mapping[str, str],
    store: FormalAnalysisStore | None = None,
) -> str:
    """Persist one verified daily finance snapshot keyed by immutable seal identity."""
    from server.common import pit_facts as pit

    target = pit._date_value(as_of_date, required=True)
    known = pit.normalize_decision_at(known_at)
    cutoff = pit.normalize_decision_at(fact_cutoff_at)
    codes = sorted(statuses.keys())
    if not codes:
        raise ValueError("PIT_DAILY_FINANCE_SNAPSHOT_EMPTY")

    generation = finance_daily_snapshot_generation(
        as_of_date=target,
        seal_id=seal_id,
        batch_root_sha256=batch_root_sha256,
    )
    active_store = store or FormalAnalysisStore(engine)
    chunk_digests: dict[str, str] = {}
    for offset in range(0, len(codes), _CHUNK_CODES):
        group = codes[offset:offset + _CHUNK_CODES]
        chunk_key = f"c{offset}"
        chunk_payload = pit._json_safe({
            "codes": group,
            "facts": {c: facts[c] for c in group if c in facts},
            "coverage": {c: coverage[c] for c in group if c in coverage},
            "statuses": {c: statuses[c] for c in group},
            "reasons": {c: reasons.get(c, "") for c in group},
        })
        chunk_digests[chunk_key] = active_store.put(
            generation, FINANCE_SNAPSHOT_STAGE, chunk_key, chunk_payload,
        )
    header = pit._json_safe({
        "schema": "probiga.pit-verified-daily-finance.v1",
        "as_of_date": target.isoformat(),
        "seal_id": str(seal_id),
        "batch_root_sha256": str(batch_root_sha256),
        "known_at": pit._dt_text(known),
        "fact_cutoff_at": pit._dt_text(cutoff),
        "stock_count": len(codes),
        "chunks": chunk_digests,
    })
    active_store.get_or_put(generation, FINANCE_SNAPSHOT_STAGE, "manifest", header)
    return generation


def load_verified_daily_finance_snapshot(
    engine: Engine,
    *,
    as_of_date: date | str,
    seal_id: str,
    batch_root_sha256: str,
    codes: Iterable[str],
    decision_at: datetime | str,
    fact_cutoff_at: datetime | str,
    store: FormalAnalysisStore | None = None,
) -> dict[str, dict[str, Any]] | None:
    """Load verified daily finance facts if present and valid at decision_at."""
    from server.common import pit_facts as pit

    target = pit._date_value(as_of_date, required=True)
    decision = pit.normalize_decision_at(decision_at)
    cutoff = pit.normalize_decision_at(fact_cutoff_at)
    requested = sorted({str(c).strip().zfill(6) for c in codes if str(c).strip()})
    if not requested:
        return None

    generation = finance_daily_snapshot_generation(
        as_of_date=target,
        seal_id=seal_id,
        batch_root_sha256=batch_root_sha256,
    )
    active_store = store or FormalAnalysisStore(engine)
    header = active_store.get(generation, FINANCE_SNAPSHOT_STAGE, "manifest")
    if not isinstance(header, Mapping):
        return None

    snap_known = pit.normalize_decision_at(header["known_at"])
    snap_cutoff = pit.normalize_decision_at(header["fact_cutoff_at"])
    if (
        header.get("as_of_date") != target.isoformat()
        or header.get("seal_id") != str(seal_id)
        or header.get("batch_root_sha256") != str(batch_root_sha256)
        or snap_known > decision
        or snap_cutoff > cutoff
        or snap_cutoff > decision
    ):
        return None

    chunk_map = header.get("chunks") or {}
    digests = list(chunk_map.values())
    artifacts: dict[str, Any] = {}
    for offset in range(0, len(digests), 8):
        artifacts.update(active_store.load_artifacts(digests[offset:offset + 8]))

    req_set = set(requested)
    facts: dict[str, Any] = {}
    coverage: dict[str, Any] = {}
    statuses: dict[str, str] = {}
    reasons: dict[str, str] = {}
    decision_text = pit._dt_text(decision)
    cutoff_text = pit._dt_text(cutoff)

    for key in sorted(chunk_map, key=lambda k: int(k[1:])):
        part = artifacts[chunk_map[key]]
        for code in part["codes"]:
            if code not in req_set:
                continue
            statuses[code] = part["statuses"][code]
            reasons[code] = part["reasons"].get(code, "")
            if code in part["facts"]:
                fact = dict(part["facts"][code])
                if "finance_decision_at" in fact:
                    fact["finance_decision_at"] = decision_text
                if "finance_fact_cutoff_at" in fact:
                    fact["finance_fact_cutoff_at"] = cutoff_text
                facts[code] = fact
            if code in part["coverage"]:
                cov = dict(part["coverage"][code])
                if "decision_at" in cov:
                    cov["decision_at"] = decision_text
                if "fact_cutoff_at" in cov:
                    cov["fact_cutoff_at"] = cutoff_text
                coverage[code] = cov

    if set(statuses) != req_set:
        return None
    return {
        "facts": facts,
        "coverage": coverage,
        "statuses": statuses,
        "reasons": reasons,
    }


def save_verified_daily_event_snapshot(
    engine: Engine,
    *,
    batch: Mapping[str, Any],
    window_start: date | str,
    window_end: date | str,
    received_at: datetime | str,
    fact_cutoff_at: datetime | str,
    facts: Mapping[str, Any],
    coverage_by_code: Mapping[str, Any],
    status_by_code: Mapping[str, str],
    reason_by_code: Mapping[str, str],
    store: FormalAnalysisStore | None = None,
) -> str:
    """Persist one verified daily event snapshot keyed by immutable batch identity."""
    from server.common import pit_facts as pit

    start = pit._date_value(window_start, required=True)
    end = pit._date_value(window_end, required=True)
    received = pit.normalize_decision_at(received_at)
    cutoff = pit.normalize_decision_at(fact_cutoff_at)
    source = str(batch["source"])
    batch_id = str(batch["batch_id"])
    batch_root = str(batch["batch_root_hash"])
    codes = sorted(status_by_code.keys())
    if not codes:
        raise ValueError("PIT_DAILY_EVENT_SNAPSHOT_EMPTY")

    generation = event_daily_snapshot_generation(
        source=source,
        batch_id=batch_id,
        batch_root_hash=batch_root,
        window_start=start,
        window_end=end,
    )
    active_store = store or FormalAnalysisStore(engine)
    chunk_digests: dict[str, str] = {}
    for offset in range(0, len(codes), _CHUNK_CODES):
        group = codes[offset:offset + _CHUNK_CODES]
        chunk_key = f"c{offset}"
        chunk_payload = pit._json_safe({
            "codes": group,
            "facts": {c: facts[c] for c in group if c in facts},
            "coverage_by_code": {c: coverage_by_code[c] for c in group if c in coverage_by_code},
            "status_by_code": {c: status_by_code[c] for c in group},
            "reason_by_code": {c: reason_by_code.get(c, "") for c in group},
        })
        chunk_digests[chunk_key] = active_store.put(
            generation, EVENT_SNAPSHOT_STAGE, chunk_key, chunk_payload,
        )
    header = pit._json_safe({
        "schema": "probiga.pit-verified-daily-events.v1",
        "source": source,
        "batch_id": batch_id,
        "batch_root_hash": batch_root,
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        "received_at": pit._dt_text(received),
        "fact_cutoff_at": pit._dt_text(cutoff),
        "stock_count": len(codes),
        "chunks": chunk_digests,
    })
    active_store.get_or_put(generation, EVENT_SNAPSHOT_STAGE, "manifest", header)
    return generation


def load_verified_daily_event_snapshot(
    engine: Engine,
    *,
    batch: Mapping[str, Any],
    window_start: date | str,
    window_end: date | str,
    codes: Iterable[str],
    decision_at: datetime | str,
    fact_cutoff_at: datetime | str,
    store: FormalAnalysisStore | None = None,
) -> dict[str, dict[str, Any]] | None:
    """Load verified daily event facts if present and valid at decision_at."""
    from server.common import pit_facts as pit

    start = pit._date_value(window_start, required=True)
    end = pit._date_value(window_end, required=True)
    decision = pit.normalize_decision_at(decision_at)
    cutoff = pit.normalize_decision_at(fact_cutoff_at)
    requested = sorted({str(c).strip().zfill(6) for c in codes if str(c).strip()})
    if not requested:
        return None

    source = str(batch.get("source") or "")
    batch_id = str(batch.get("batch_id") or "")
    batch_root = str(batch.get("batch_root_hash") or "")
    if not (source and batch_id and batch_root):
        return None

    generation = event_daily_snapshot_generation(
        source=source,
        batch_id=batch_id,
        batch_root_hash=batch_root,
        window_start=start,
        window_end=end,
    )
    active_store = store or FormalAnalysisStore(engine)
    header = active_store.get(generation, EVENT_SNAPSHOT_STAGE, "manifest")
    if not isinstance(header, Mapping):
        return None

    snap_received = pit.normalize_decision_at(header["received_at"])
    snap_cutoff = pit.normalize_decision_at(header["fact_cutoff_at"])
    if (
        header.get("source") != source
        or header.get("batch_id") != batch_id
        or header.get("batch_root_hash") != batch_root
        or header.get("window_start") != start.isoformat()
        or header.get("window_end") != end.isoformat()
        or snap_received > decision
        or snap_cutoff > cutoff
        or snap_cutoff > decision
    ):
        return None

    chunk_map = header.get("chunks") or {}
    digests = list(chunk_map.values())
    artifacts: dict[str, Any] = {}
    for offset in range(0, len(digests), 8):
        artifacts.update(active_store.load_artifacts(digests[offset:offset + 8]))

    req_set = set(requested)
    facts: dict[str, Any] = {}
    coverage_by_code: dict[str, Any] = {}
    status_by_code: dict[str, str] = {}
    reason_by_code: dict[str, str] = {}

    for key in sorted(chunk_map, key=lambda k: int(k[1:])):
        part = artifacts[chunk_map[key]]
        for code in part["codes"]:
            if code not in req_set:
                continue
            status_by_code[code] = part["status_by_code"][code]
            reason_by_code[code] = part["reason_by_code"].get(code, "")
            if code in part["facts"]:
                facts[code] = part["facts"][code]
            if code in part["coverage_by_code"]:
                coverage_by_code[code] = part["coverage_by_code"][code]

    if set(status_by_code) != req_set:
        return None
    return {
        "facts": facts,
        "coverage_by_code": coverage_by_code,
        "status_by_code": status_by_code,
        "reason_by_code": reason_by_code,
    }
