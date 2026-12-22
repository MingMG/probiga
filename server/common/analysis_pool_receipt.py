"""Canonical receipt for the mutable daily analysis strategy partition.

The two output tables are intentionally mutable daily projections.  A
scheduled producer therefore records a digest of the complete persisted
business payload in ``st_recommended_run_history`` in the same transaction as
the projection replacement.  Consumers can replay the latest completed
producer instead of incorrectly assuming that an older run still owns the
mutable partition.
"""
from __future__ import annotations

import base64
import hashlib
import json
import math
import re
import zlib
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from email.utils import parsedate_to_datetime
from time import monotonic
from typing import Any, Iterable, Mapping
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.exc import OperationalError, SQLAlchemyError

from server.common.analysis_output_schema import (
    ANALYSIS_COLUMN_CONTRACT,
    RECOMMENDATION_COLUMN_CONTRACT,
)
from server.common.analysis_snapshot_codec import (
    SCORE_RECONSTRUCTION_STORAGE_KEY,
    SNAPSHOT_DICTIONARY_ENCODING,
    compact_preliminary_reconstruction,
    compact_score_reconstruction,
    decode_snapshot_payload,
    encode_snapshot_payload,
    expand_preliminary_reconstruction,
    expand_score_reconstruction,
)
from server.common.verified_daily_market_truth import (
    VERIFIED_FREE_DAILY_ROW_SOURCES,
)


ANALYSIS_POOL_RECEIPT_SCHEMA = "probiga.analysis-strategy-pool-publication.v1"
TURNOVER_EVIDENCE_SCHEMA = "probiga.chase-turnover-evidence.v1"
UPPER_LIMIT_EVIDENCE_SCHEMA = "probiga.chase-upper-limit-evidence.v1"
PRELIMINARY_UPPER_SUBJECT_SCHEMA = (
    "probiga.analysis-preliminary-upper-subject.v2"
)
PRELIMINARY_ANALYSIS_SNAPSHOT_SCHEMA = (
    "probiga.analysis-preliminary-full-snapshot.v1"
)
_HISTORICAL_SNAPSHOT_ENCODING = "zlib-base64-canonical-json-v1"
_SCORE_RECONSTRUCTION_ENCODING = "zlib-base64-dictionary-columnar-score-proof-v1"
_PRELIMINARY_RECONSTRUCTION_ENCODING = "zlib-base64-dictionary-columnar-preliminary-proof-v1"
PRELIMINARY_ANALYSIS_SNAPSHOT_ENCODING = SNAPSHOT_DICTIONARY_ENCODING
# Stored inside st_market_field_capture_run.subject_payload (MEDIUMBLOB, 16 MiB).
# Match SCORE_SNAPSHOT_MAX_BYTES (14.5 MiB) so full 5500+ stock live sessions fit
# with >1.5 MiB headroom for the preliminary upper-limit receipt envelope.
PRELIMINARY_ANALYSIS_SNAPSHOT_MAX_BYTES = 14 * 1024 * 1024 + 512 * 1024
# Daily delivery caps the complete checkpoint at 15 MiB. Reserve 512 KiB
# for the publication envelope and scheduler validation evidence.
SCORE_SNAPSHOT_MAX_BYTES = 14 * 1024 * 1024 + 512 * 1024
_SNAPSHOT_WIRE_MAX_BYTES = 128 * 1024 * 1024
_ANALYSIS_READBACK_PAGE_SIZE = 200
_ANALYSIS_READBACK_DEADLINE_SECONDS = 8 * 60
SCORE_SNAPSHOT_SCHEMA = "probiga.analysis-score-snapshot.v1"
DURABLE_SCORE_SNAPSHOT_ENCODING = "formal-analysis-score-shards-v1"
_DURABLE_SCORE_MANIFEST_SCHEMA = "probiga.formal-analysis-score-manifest.v1"
_DURABLE_SCORE_SHARD_SCHEMA = "probiga.formal-analysis-score-shard.v1"
_DURABLE_SCORE_STAGE = "score"
_DURABLE_SCORE_SHARD_ROWS = 128
_DURABLE_SCORE_BATCH_SHARDS = 4
_DURABLE_SCORE_SHARD_BYTES = 8 * 1024 * 1024
_DURABLE_SCORE_HEADER_BYTES = 256 * 1024
_DURABLE_SCORE_MAX_STOCKS = 10_000
_SCORE_SHARED_PROOF_FIELD = "pit_reconstruction_provenance"
_SCORE_HEADER_FIELDS = (
    "trade_date", "decision_at", "run_uid", "build_sha", "stock_count",
    "stock_codes_sha256", "input_proof", "input_decision_at", "execution_evidence",
    "data_excluded_count", "data_blocked_count",
)
_SCORE_PROOF_FIELDS = (
    "membership_snapshot_date", "membership_snapshot_source", "membership_proof_sha256",
    "pit_common_receipt_root_hash", "turnover_full_market_count",
    "turnover_full_market_proof_root_sha256", "flow_input_root_sha256", "flow_input_decision_at",
)
_SCORE_OPTIONAL_METADATA = frozenset({
    "fixed_market_context", "frozen_announcement_source", "frozen_core_inputs",
})
TURNOVER_DIRECT_FORMULA = "EASTMONEY_PUSH2HIS_F61_PERCENT"
_SHANGHAI = ZoneInfo("Asia/Shanghai")
ANALYSIS_POOL_PUBLISHER_TASK_TYPES = frozenset({"analysis_fast"})
PREMARKET_POOL_TASK = "strategy_external_overlay"
DEFAULT_RECOMMEND_TOP_N = 8
MIN_RECOMMEND_TOP_N = 5
MAX_RECOMMEND_TOP_N = 80
_ANALYSIS_FINGERPRINT_FILES = (
    "server/engine/market_truth.py",
    "server/engine/strategy_four_lanes.py",
    "biz/analysis/sync_analysis_fast.py",
    "tools/run_ai_recommendation_premarket.py",
)


def analysis_scoring_fingerprint(script_args: str = "", *, root: Any = None) -> str:
    """Content digest of scoring code + args so unrelated repo commits do not force re-runs."""
    from pathlib import Path

    repo_root = Path(root) if root is not None else Path(__file__).resolve().parents[2]
    h = hashlib.sha256()
    h.update(f"args={str(script_args or '').strip()}\n".encode("utf-8"))
    for rel in _ANALYSIS_FINGERPRINT_FILES:
        p = repo_root / rel
        h.update(f"file={rel}\n".encode("utf-8"))
        if p.is_file():
            h.update(p.read_bytes())
        h.update(b"\n")
    return h.hexdigest()
ANALYSIS_SCORE_PUBLICATION_TASK_TYPES = ANALYSIS_POOL_PUBLISHER_TASK_TYPES | {PREMARKET_POOL_TASK}
FROZEN_INITIAL_ANNOUNCEMENT_SCHEMA = "probiga.frozen-initial-announcement-source.v1"

CANONICAL_ANALYSIS_COLUMNS = tuple(
    name
    for name in ANALYSIS_COLUMN_CONTRACT
    if name not in {"id", "created_at", "updated_at"}
)
CANONICAL_RECOMMENDATION_COLUMNS = tuple(
    name
    for name in RECOMMENDATION_COLUMN_CONTRACT
    if name not in {
        "id",
        "created_at",
        "last_check_time",
        # These are two-phase publication controls.  The candidate fields
        # remain hash-bound while activation deliberately changes only these
        # visible hard gates after scheduler postvalidation succeeds.
        "recommend_status",
        "ordinary_buy_eligible",
        "publication_status",
    }
)


def _canonical_scalar(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("canonical strategy pool contains non-finite decimal")
        normalized = format(value.normalize(), "f")
        return "0" if normalized in {"-0", ""} else normalized
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("canonical strategy pool contains non-finite float")
        normalized = format(Decimal(str(value)).normalize(), "f")
        return "0" if normalized in {"-0", ""} else normalized
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return value
    return str(value)


def _canonical_rows(
    rows: Iterable[Mapping[str, Any]],
    *,
    columns: tuple[str, ...],
) -> list[dict[str, Any]]:
    canonical: list[dict[str, Any]] = []
    identities: set[str] = set()
    for source in rows:
        item = {
            column: _canonical_scalar(source.get(column))
            for column in columns
        }
        stock_code = str(item.get("stock_code") or "").strip()
        if re.fullmatch(r"[0-9]{6}", stock_code) is None:
            raise ValueError("canonical strategy pool stock identity is invalid")
        if stock_code in identities:
            raise ValueError("canonical strategy pool contains duplicate stock identity")
        identities.add(stock_code)
        canonical.append(item)
    canonical.sort(key=lambda item: str(item["stock_code"]))
    return canonical


def canonical_sha256(value: Any) -> str:
    payload = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


# Bind the complete pre-upper recommendation payload.  Only the fields that
# are *owned by the later exact upper-limit recomputation* may be excluded;
# every score, status, price, text explanation, model field and turnover proof
# capable of changing the final recommendation remains in the ordered root.
_PRELIMINARY_UPPER_DERIVED_FIELDS = frozenset(
    {
        "id",
        "created_at",
        "last_check_time",
        "publisher_run_uid",
        "publication_status",
        "upper_limit_evidence_json",
        "chase_risk_status",
        "ordinary_buy_eligible",
        "candidate_ordinary_buy_eligible",
    }
)
_PRELIMINARY_CANDIDATE_FIELDS = (
    "ranking_score",
    *tuple(
        field
        for field in RECOMMENDATION_COLUMN_CONTRACT
        if field not in _PRELIMINARY_UPPER_DERIVED_FIELDS
    ),
)
_PRELIMINARY_CONTEXT_FIELDS = (
    "membership_snapshot_date",
    "membership_snapshot_source",
    "membership_proof_sha256",
    "pit_common_receipt_root_hash",
    "finance_manifest_hash",
    "event_manifest_hash",
    "chase_bar_window_root_sha256",
    "turnover_snapshot_run_id",
    "turnover_snapshot_semantic_sha256",
    "turnover_authority_identity",
    "turnover_authority_sha256",
    "turnover_authority_set_sha256",
    "turnover_collector_build_sha",
    "turnover_collector_binary_sha256",
    "turnover_full_market_count",
    "turnover_full_market_proof_root_sha256",
    "flow_input_root_sha256",
    "flow_input_count",
    "flow_input_min_etl_sync_at",
    "flow_input_max_etl_sync_at",
    "flow_input_decision_at",
)
_PRELIMINARY_GLOBAL_PROOF_FIELDS = tuple(
    field
    for field in _PRELIMINARY_CONTEXT_FIELDS
    if field not in {
        "finance_manifest_hash",
        "event_manifest_hash",
        "chase_bar_window_root_sha256",
    }
)


def _snapshot_scalar(value: Any) -> Any:
    if value is None:
        return None
    item = getattr(value, "item", None)
    if callable(item):
        try:
            value = item()
        except (TypeError, ValueError):
            pass
    if value is None:
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, Decimal) and not value.is_finite():
        return None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Mapping):
        return {str(key): _snapshot_scalar(item) for key, item in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_snapshot_scalar(item) for item in value]
    try:
        if value != value:
            return None
    except Exception:
        pass
    return str(value)


def _score_rows(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    normalized = [
        {str(key): _snapshot_scalar(value) for key, value in sorted(dict(row).items())}
        for row in rows
    ]
    normalized.sort(key=lambda row: str(row.get("stock_code") or ""))
    codes = [str(row.get("stock_code") or "") for row in normalized]
    if any(re.fullmatch(r"[0-9]{6}", code) is None for code in codes) or len(codes) != len(set(codes)):
        raise ValueError("ANALYSIS_SCORE_UNIVERSE_INVALID")
    return normalized


def _score_snapshot_payload(
    *, trade_date: str, decision_at: datetime | str, run_uid: str,
    build_sha: str, analysis_rows: Iterable[Mapping[str, Any]],
    scored_rows: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    """Seal the complete scored universe, including explicitly excluded facts.

    The frozen rows own their PIT revisions. Consumers must not join these
    scores to mutable date partitions or reselect newer financial facts.
    """
    target = str(trade_date)
    if date.fromisoformat(target).isoformat() != target:
        raise ValueError("ANALYSIS_SCORE_DATE_INVALID")
    raw_decision = decision_at.isoformat() if isinstance(decision_at, datetime) else str(decision_at)
    if len(raw_decision) <= 10:
        raise ValueError("ANALYSIS_SCORE_EXACT_DECISION_TIME_REQUIRED")
    decision = datetime.fromisoformat(raw_decision)
    if decision.tzinfo is not None or decision.microsecond or decision.date() < date.fromisoformat(target):
        raise ValueError("ANALYSIS_SCORE_DECISION_TIME_INVALID")
    if re.fullmatch(r"[0-9a-f]{32}", run_uid) is None or re.fullmatch(r"[0-9a-f]{40}", build_sha) is None or build_sha == "0" * 40:
        raise ValueError("ANALYSIS_SCORE_PUBLISHER_INVALID")
    analysis, scores = _score_rows(analysis_rows), _score_rows(scored_rows)
    for row in scores:
        row["membership_snapshot_date"] = row.get("industry_snapshot_date") or row.get("membership_snapshot_date")
        row["membership_snapshot_source"] = row.get("industry_snapshot_source") or row.get("membership_snapshot_source")
    codes = [row["stock_code"] for row in scores]
    if not scores or codes != [row["stock_code"] for row in analysis]:
        raise ValueError("ANALYSIS_SCORE_UNIVERSE_INCOMPLETE")
    proofs = {tuple(row.get(field) for field in _SCORE_PROOF_FIELDS) for row in scores}
    if len(proofs) != 1:
        raise ValueError("ANALYSIS_SCORE_INPUT_BATCH_MISMATCH")
    proof = dict(zip(_SCORE_PROOF_FIELDS, next(iter(proofs))))
    input_decision = datetime.fromisoformat(str(proof["flow_input_decision_at"] or ""))
    if (
        proof["membership_snapshot_date"] != target
        or not proof["membership_snapshot_source"]
        or int(proof["turnover_full_market_count"] or 0) != len(scores)
        or any(re.fullmatch(r"[0-9a-f]{64}", str(proof[field] or "")) is None for field in (
            "membership_proof_sha256", "pit_common_receipt_root_hash",
            "turnover_full_market_proof_root_sha256", "flow_input_root_sha256",
        ))
        or input_decision.tzinfo is not None
        or input_decision.date() < date.fromisoformat(target)
        or input_decision > decision
    ):
        raise ValueError("ANALYSIS_SCORE_INPUT_PROOF_INCOMPLETE")
    execution_evidence = {}
    for row in scores:
        raw_upper = row.get("upper_limit_evidence_json")
        if not raw_upper:
            continue
        upper = json.loads(raw_upper) if isinstance(raw_upper, str) else dict(raw_upper)
        if upper.get("status") != "PASS":
            continue
        upper = validate_upper_limit_evidence(upper)
        captured = datetime.fromisoformat(str(upper["captured_at"]))
        published = datetime.fromisoformat(str(upper["published_at"]))
        stage_known = datetime.fromisoformat(str(upper["stage_known_at"]))
        evidence_decision = datetime.fromisoformat(str(upper["decision_known_at"]))
        if any(value.tzinfo is not None for value in (captured, published, stage_known, evidence_decision)) or not (
            input_decision <= captured <= published <= stage_known <= evidence_decision <= decision
        ):
            raise ValueError("ANALYSIS_SCORE_EXECUTION_EVIDENCE_TIME_MISMATCH")
        evidence_identity = {
            "run_id": upper["snapshot_run_id"],
            "captured_at": captured.isoformat(), "published_at": published.isoformat(),
            "stage_known_at": stage_known.isoformat(),
            "stage_attempt_uid": upper["stage_attempt_uid"],
            "stage_evidence_sha256": upper["stage_evidence_sha256"],
            "preliminary_receipt_sha256": upper.get("preliminary_receipt_payload_sha256"),
            "snapshot_semantic_sha256": upper.get("snapshot_semantic_sha256"),
        }
        evidence_key = str(upper["snapshot_run_id"])
        if evidence_key in execution_evidence and execution_evidence[evidence_key] != evidence_identity:
            raise ValueError("ANALYSIS_SCORE_EXECUTION_EVIDENCE_BATCH_MISMATCH")
        execution_evidence[evidence_key] = evidence_identity
    payload = {
        "schema": SCORE_SNAPSHOT_SCHEMA, "trade_date": target,
        "decision_at": decision.isoformat(timespec="seconds"), "run_uid": run_uid,
        "input_decision_at": input_decision.isoformat(),
        "execution_evidence": [execution_evidence[key] for key in sorted(execution_evidence)],
        "build_sha": build_sha, "stock_count": len(scores), "input_proof": proof,
        "stock_codes_sha256": canonical_sha256(codes),
        "analysis_rows": analysis, "scored_rows": scores,
        "data_excluded_count": sum(bool(row.get("finance_data_exclusion")) for row in scores),
        "data_blocked_count": sum(
            not row.get("finance_data_exclusion") and (
                row.get("finance_pit_status") != "AVAILABLE" or row.get("event_pit_status") != "AVAILABLE"
            ) for row in scores
        ),
    }
    return payload


def _snapshot_json_bytes(payload: Any) -> bytes:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _snapshot_compress(payload: dict) -> bytes:
    wire = encode_snapshot_payload(payload)
    if len(wire) > _SNAPSHOT_WIRE_MAX_BYTES:
        raise ValueError(f"analysis snapshot wire exceeds storage contract: wire_bytes={len(wire)}, limit_bytes={_SNAPSHOT_WIRE_MAX_BYTES}")
    return zlib.compress(wire, level=9)


def _snapshot_expand(compressed: bytes, encoding: str, *, historical_preliminary: bool = False) -> tuple[dict, bytes]:
    if encoding == _HISTORICAL_SNAPSHOT_ENCODING and historical_preliminary:
        # Historical preliminary receipts had no raw-byte ceiling. Applying
        # the newer wire ceiling here would invalidate previously sealed data.
        # Their exact level-9 stream is checked again by the caller.
        wire = zlib.decompress(compressed)
    else:
        inflater = zlib.decompressobj()
        wire = inflater.decompress(compressed, _SNAPSHOT_WIRE_MAX_BYTES)
        if not inflater.eof or inflater.unused_data or inflater.unconsumed_tail:
            raise ValueError("analysis snapshot compression differs")
    if encoding == PRELIMINARY_ANALYSIS_SNAPSHOT_ENCODING:
        payload = decode_snapshot_payload(wire)
        raw = _snapshot_json_bytes(payload)
    elif encoding == _HISTORICAL_SNAPSHOT_ENCODING:
        # Existing immutable receipts keep their original bytes and hashes.
        payload = json.loads(wire)
        raw = wire
    else:
        raise ValueError("analysis snapshot encoding differs")
    if not isinstance(payload, dict):
        raise ValueError("analysis snapshot payload differs")
    return payload, raw


def _score_snapshot_envelope(payload: dict, raw: bytes, compressed: bytes, *, encoding: str = PRELIMINARY_ANALYSIS_SNAPSHOT_ENCODING) -> dict[str, Any]:
    encoded = base64.b64encode(compressed).decode("ascii")
    if len(encoded) > SCORE_SNAPSHOT_MAX_BYTES:
        raise ValueError(
            "ANALYSIS_SCORE_SNAPSHOT_TOO_LARGE: "
            f"encoded_bytes={len(encoded)}, raw_bytes={len(raw)}, "
            f"limit_bytes={SCORE_SNAPSHOT_MAX_BYTES}"
        )
    return {
        "schema": SCORE_SNAPSHOT_SCHEMA, "encoding": encoding,
        "trade_date": payload["trade_date"], "decision_at": payload["decision_at"], "run_uid": payload["run_uid"],
        "build_sha": payload["build_sha"], "stock_count": payload["stock_count"], "stock_codes_sha256": payload["stock_codes_sha256"],
        "input_proof": payload["input_proof"], "payload_sha256": hashlib.sha256(raw).hexdigest(),
        "input_decision_at": payload["input_decision_at"], "execution_evidence": payload["execution_evidence"],
        "data_excluded_count": payload["data_excluded_count"], "data_blocked_count": payload["data_blocked_count"],
        "compressed_sha256": hashlib.sha256(compressed).hexdigest(), "payload_base64": encoded,
    }


def _validate_frozen_announcement_source(
    source: Mapping[str, Any], *, trade_date: str, decision_at: str,
) -> dict[str, Any]:
    from server.common.authoritative_market_clock import STRATEGY_POOL_INITIAL_TIME

    expected_fields = {
        "schema", "task_type", "trade_date", "scheduler_run_uid", "evidence_sha256",
        "input_receipt_root_sha256", "producer_build_sha", "contract_release_id",
        "batch_id", "batch_root_hash", "source", "fact_cutoff_at", "received_at", "finished_at",
    }
    if not isinstance(source, Mapping) or set(source) != expected_fields:
        raise ValueError("ANALYSIS_SCORE_FROZEN_ANNOUNCEMENT_MISMATCH")
    target = date.fromisoformat(trade_date)
    try:
        cutoff = datetime.fromisoformat(decision_at)
        timestamps = tuple(datetime.fromisoformat(source[field]) for field in (
            "fact_cutoff_at", "received_at", "finished_at",
        ))
    except (TypeError, ValueError) as exc:
        raise ValueError("ANALYSIS_SCORE_FROZEN_ANNOUNCEMENT_MISMATCH") from exc
    fact_cutoff, received, finished = timestamps
    if (
        source["schema"] != FROZEN_INITIAL_ANNOUNCEMENT_SCHEMA
        or source["task_type"] != "qmt_announcement_pit" or source["trade_date"] != trade_date
        or cutoff.tzinfo is not None or cutoff.isoformat(timespec="seconds") != decision_at
        or cutoff < datetime.combine(target, STRATEGY_POOL_INITIAL_TIME)
        or any(value.tzinfo is not None for value in timestamps)
        or fact_cutoff.date() != target
        or not fact_cutoff <= received <= finished <= cutoff
        or source["source"] not in {"qmt.announcement", "cninfo.announcement", "eastmoney.announcement"}
        or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", str(source["batch_id"]))
        or not re.fullmatch(r"[0-9a-f]{32}", str(source["scheduler_run_uid"]))
        or any(not re.fullmatch(r"[0-9a-f]{40}", str(source[field])) for field in (
            "producer_build_sha", "contract_release_id",
        ))
        or any(not re.fullmatch(r"[0-9a-f]{64}", str(source[field])) for field in (
            "evidence_sha256", "input_receipt_root_sha256", "batch_root_hash",
        ))
    ):
        raise ValueError("ANALYSIS_SCORE_FROZEN_ANNOUNCEMENT_MISMATCH")
    return dict(source)


def _validate_frozen_core_inputs(
    inputs: Mapping[str, Any], *, initial_announcement: Mapping[str, Any] | None,
) -> dict[str, Any]:
    stages = {
        "kline": "qmt_stock_daily_canonical", "turnover": "target_turnover_snapshot",
        "financial": "stock_finance",
        "announcement": "qmt_announcement_pit" if initial_announcement else "qmt_announcement_premarket_prepare",
    }
    if not isinstance(inputs, Mapping) or set(inputs) != set(stages):
        raise ValueError("ANALYSIS_SCORE_FROZEN_CORE_INPUTS_MISMATCH")
    for key, stage in stages.items():
        item = inputs[key]
        fields = {"stage", "dataset_id", "root"} | ({"input_root"} if key == "announcement" else set())
        if (
            not isinstance(item, Mapping) or set(item) != fields or item["stage"] != stage
            or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", str(item["dataset_id"]))
            or not re.fullmatch(r"[0-9a-f]{64}", str(item["root"]))
            or (key == "announcement" and not re.fullmatch(r"[0-9a-f]{64}", str(item["input_root"])))
        ):
            raise ValueError("ANALYSIS_SCORE_FROZEN_CORE_INPUTS_MISMATCH")
    if initial_announcement and inputs["announcement"] != {
        "stage": "qmt_announcement_pit", "dataset_id": initial_announcement["scheduler_run_uid"],
        "root": initial_announcement["evidence_sha256"], "input_root": initial_announcement["batch_root_hash"],
    }:
        raise ValueError("ANALYSIS_SCORE_FROZEN_CORE_INPUTS_MISMATCH")
    return {key: dict(value) for key, value in inputs.items()}


def _complete_score_snapshot_payload(
    *, trade_date: str, decision_at: datetime | str, run_uid: str,
    build_sha: str, analysis_rows: Iterable[Mapping[str, Any]],
    scored_rows: Iterable[Mapping[str, Any]],
    fixed_market_context: Mapping[str, Any] | None = None,
    frozen_announcement_source: Mapping[str, Any] | None = None,
    frozen_core_inputs: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    payload = _score_snapshot_payload(
        trade_date=trade_date, decision_at=decision_at, run_uid=run_uid,
        build_sha=build_sha, analysis_rows=analysis_rows, scored_rows=scored_rows,
    )
    if fixed_market_context is not None:
        context = dict(fixed_market_context)
        digest = str(context.pop("context_sha256", ""))
        if (
            context.get("trade_date") != trade_date
            or context.get("decision_known_at") != payload["input_decision_at"]
            or canonical_sha256(context) != digest
        ):
            raise ValueError("ANALYSIS_SCORE_FIXED_MARKET_CONTEXT_MISMATCH")
        payload["fixed_market_context"] = {**context, "context_sha256": digest}
    if frozen_announcement_source is not None:
        payload["frozen_announcement_source"] = _validate_frozen_announcement_source(
            frozen_announcement_source, trade_date=trade_date,
            decision_at=payload["input_decision_at"],
        )
    if frozen_core_inputs is not None:
        payload["frozen_core_inputs"] = _validate_frozen_core_inputs(
            frozen_core_inputs, initial_announcement=payload.get("frozen_announcement_source"),
        )
    return payload


def build_score_snapshot(
    *, trade_date: str, decision_at: datetime | str, run_uid: str,
    build_sha: str, analysis_rows: Iterable[Mapping[str, Any]],
    scored_rows: Iterable[Mapping[str, Any]],
    fixed_market_context: Mapping[str, Any] | None = None,
    frozen_announcement_source: Mapping[str, Any] | None = None,
    frozen_core_inputs: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    payload = _complete_score_snapshot_payload(
        trade_date=trade_date, decision_at=decision_at, run_uid=run_uid, build_sha=build_sha,
        analysis_rows=analysis_rows, scored_rows=scored_rows, fixed_market_context=fixed_market_context,
        frozen_announcement_source=frozen_announcement_source, frozen_core_inputs=frozen_core_inputs,
    )
    compact = compact_score_reconstruction(payload)
    if compact is not None:
        # The compact payload pins the shared proof and each row's exact text
        # fragments. It has a distinct identity domain from historical scores.
        return _score_snapshot_envelope(
            compact, _snapshot_json_bytes(compact), _snapshot_compress(compact),
            encoding=_SCORE_RECONSTRUCTION_ENCODING,
        )
    return _score_snapshot_envelope(payload, _snapshot_json_bytes(payload), _snapshot_compress(payload))


def _durable_score_digest(value: Any) -> bool:
    return type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None and value != "0" * 64


def _durable_score_stock_code(value: Any) -> bool:
    return type(value) is str and re.fullmatch(r"[0-9]{6}", value) is not None


def _score_artifact_store(*, store=None, engine=None):
    if store is not None:
        if engine is not None:
            raise ValueError("supply a single formal analysis artifact authority")
        return store
    if engine is None:
        from server.api.routers._engine import get_engine

        engine = get_engine()
    from server.common.formal_analysis_store import FormalAnalysisStore

    return FormalAnalysisStore(engine)


def _score_shard_payload(analysis: list, scores: list, *, shared_field: bool) -> dict[str, Any]:
    scored_rows, mirrored_event_details = [], []
    for item, score in zip(analysis, scores):
        compact = dict(score)
        event_detail = item.get("event_risk_detail")
        if type(event_detail) is str and event_detail == compact.get("event_risk_detail"):
            del compact["event_risk_detail"]
            mirrored_event_details.append(item["stock_code"])
        if shared_field:
            del compact[_SCORE_SHARED_PROOF_FIELD]
        scored_rows.append(compact)
    return {
        "schema": _DURABLE_SCORE_SHARD_SCHEMA,
        "analysis_rows": analysis,
        "scored_rows": scored_rows,
        "mirrored_event_details": mirrored_event_details,
    }


def build_durable_score_snapshot(
    *, store, generation_sha256: str, trade_date: str, decision_at: datetime | str,
    run_uid: str, build_sha: str, analysis_rows: Iterable[Mapping[str, Any]],
    scored_rows: Iterable[Mapping[str, Any]],
    fixed_market_context: Mapping[str, Any] | None = None,
    frozen_announcement_source: Mapping[str, Any] | None = None,
    frozen_core_inputs: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Seal exact bounded rows under a frozen generation and publish only its root."""
    if not _durable_score_digest(generation_sha256):
        raise ValueError("ANALYSIS_SCORE_GENERATION_INVALID")
    payload = _complete_score_snapshot_payload(
        trade_date=trade_date, decision_at=decision_at, run_uid=run_uid, build_sha=build_sha,
        analysis_rows=analysis_rows, scored_rows=scored_rows, fixed_market_context=fixed_market_context,
        frozen_announcement_source=frozen_announcement_source, frozen_core_inputs=frozen_core_inputs,
    )
    analysis, scores = payload.pop("analysis_rows"), payload.pop("scored_rows")
    if len(scores) > _DURABLE_SCORE_MAX_STOCKS:
        raise ValueError("ANALYSIS_SCORE_UNIVERSE_INVALID")

    shared = {}
    proof = scores[0].get(_SCORE_SHARED_PROOF_FIELD)
    if isinstance(proof, dict):
        exact_proof = _snapshot_json_bytes(proof)
        if len(exact_proof) <= 64 * 1024 and all(
            _SCORE_SHARED_PROOF_FIELD in row
            and _snapshot_json_bytes(row[_SCORE_SHARED_PROOF_FIELD]) == exact_proof
            for row in scores
        ):
            shared[_SCORE_SHARED_PROOF_FIELD] = proof

    shards, pending = [], {}
    offset = 0
    while offset < len(scores):
        count = min(_DURABLE_SCORE_SHARD_ROWS, len(scores) - offset)
        while True:
            shard = _score_shard_payload(
                analysis[offset : offset + count], scores[offset : offset + count],
                shared_field=bool(shared),
            )
            if len(_snapshot_json_bytes(shard)) <= _DURABLE_SCORE_SHARD_BYTES:
                break
            if count == 1:
                raise ValueError("ANALYSIS_SCORE_ROW_EXCEEDS_SHARD_BUDGET")
            count //= 2
        pending[f"rows:{len(shards):06d}"] = shard
        shards.append({
            "first_code": analysis[offset]["stock_code"],
            "last_code": analysis[offset + count - 1]["stock_code"],
            "row_count": count,
        })
        offset += count
        if len(pending) == _DURABLE_SCORE_BATCH_SHARDS or offset == len(scores):
            digests = store.put_many(generation_sha256, _DURABLE_SCORE_STAGE, pending)
            for key, desc in zip(pending, shards[-len(pending):]):
                digest = digests.get(key)
                if not _durable_score_digest(digest):
                    raise ValueError("ANALYSIS_SCORE_SHARD_SEAL_INVALID")
                desc["sha256"] = digest
            pending.clear()

    manifest = {
        "schema": _DURABLE_SCORE_MANIFEST_SCHEMA, "generation_sha256": generation_sha256,
        "origin": {"run_uid": run_uid, "build_sha": build_sha},
        "metadata": payload, "shared_scored_fields": shared, "shards": shards,
    }
    return _store_score_manifest(store, manifest)


def _store_score_manifest(store, manifest: dict[str, Any]) -> dict[str, Any]:
    if len(_snapshot_json_bytes(manifest)) > _DURABLE_SCORE_HEADER_BYTES:
        raise ValueError("ANALYSIS_SCORE_MANIFEST_EXCEEDS_BUDGET")
    generation, metadata = manifest["generation_sha256"], manifest["metadata"]
    digest = store.put(generation, _DURABLE_SCORE_STAGE, f"manifest:{metadata['run_uid']}", manifest)
    envelope = {
        "schema": SCORE_SNAPSHOT_SCHEMA, "encoding": DURABLE_SCORE_SNAPSHOT_ENCODING,
        "generation_sha256": generation, "payload_sha256": digest,
        **{field: metadata[field] for field in _SCORE_HEADER_FIELDS},
    }
    return _validate_durable_score_header(envelope, trade_date=metadata["trade_date"])


def _validate_durable_score_header(value: Mapping[str, Any], *, trade_date: str | None) -> dict[str, Any]:
    if (
        set(value) != {"schema", "encoding", "generation_sha256", "payload_sha256", *_SCORE_HEADER_FIELDS}
        or value.get("schema") != SCORE_SNAPSHOT_SCHEMA
        or value.get("encoding") != DURABLE_SCORE_SNAPSHOT_ENCODING
        or any(not _durable_score_digest(value.get(field)) for field in (
            "generation_sha256", "payload_sha256", "stock_codes_sha256",
        ))
        or type(value["trade_date"]) is not str
        or (trade_date is not None and value["trade_date"] != trade_date)
        or re.fullmatch(r"[0-9a-f]{32}", str(value["run_uid"])) is None
        or re.fullmatch(r"[0-9a-f]{40}", str(value["build_sha"])) is None
        or value["build_sha"] == "0" * 40
        or type(value["stock_count"]) is not int
        or not 0 < value["stock_count"] <= _DURABLE_SCORE_MAX_STOCKS
        or any(type(value[field]) is not int or value[field] < 0 for field in (
            "data_excluded_count", "data_blocked_count",
        ))
        or value["data_excluded_count"] + value["data_blocked_count"] > value["stock_count"]
        or type(value["execution_evidence"]) is not list
        or not isinstance(value["input_proof"], dict)
        or set(value["input_proof"]) != set(_SCORE_PROOF_FIELDS)
        or len(_snapshot_json_bytes(value)) > _DURABLE_SCORE_HEADER_BYTES
    ):
        raise ValueError("ANALYSIS_SCORE_DURABLE_HEADER_INVALID")

    target = date.fromisoformat(value["trade_date"])
    decision = datetime.fromisoformat(value["decision_at"])
    input_decision = datetime.fromisoformat(value["input_decision_at"])
    proof = value["input_proof"]
    if (
        target.isoformat() != value["trade_date"]
        or any(item.tzinfo is not None or item.microsecond for item in (decision, input_decision))
        or any(value[key] != instant.isoformat(timespec="seconds") for key, instant in (
            ("decision_at", decision), ("input_decision_at", input_decision),
        ))
        or not target <= input_decision.date() <= decision.date()
        or input_decision > decision
        or proof["membership_snapshot_date"] != value["trade_date"]
        or not proof["membership_snapshot_source"]
        or proof["turnover_full_market_count"] != value["stock_count"]
        or datetime.fromisoformat(proof["flow_input_decision_at"]) != input_decision
        or any(not _durable_score_digest(proof[field]) for field in (
            "membership_proof_sha256", "pit_common_receipt_root_hash",
            "turnover_full_market_proof_root_sha256", "flow_input_root_sha256",
        ))
    ):
        raise ValueError("ANALYSIS_SCORE_DURABLE_HEADER_INVALID")
    return dict(value)


def _read_score_manifest(value: Mapping[str, Any], *, trade_date: str | None, store) -> dict[str, Any]:
    header = _validate_durable_score_header(value, trade_date=trade_date)
    manifest = store.get(header["generation_sha256"], _DURABLE_SCORE_STAGE, f"manifest:{header['run_uid']}")
    if (
        type(manifest) is not dict
        or set(manifest) != {"schema", "generation_sha256", "origin", "metadata", "shared_scored_fields", "shards"}
        or manifest["schema"] != _DURABLE_SCORE_MANIFEST_SCHEMA
        or manifest["generation_sha256"] != header["generation_sha256"]
        or len(_snapshot_json_bytes(manifest)) > _DURABLE_SCORE_HEADER_BYTES
        or canonical_sha256(manifest) != header["payload_sha256"]
    ):
        raise ValueError("ANALYSIS_SCORE_DURABLE_MANIFEST_INVALID")
    origin = manifest["origin"]
    if (
        type(origin) is not dict or set(origin) != {"run_uid", "build_sha"}
        or type(origin["run_uid"]) is not str or re.fullmatch(r"[0-9a-f]{32}", origin["run_uid"]) is None
        or type(origin["build_sha"]) is not str or re.fullmatch(r"[0-9a-f]{40}", origin["build_sha"]) is None
        or origin["build_sha"] == "0" * 40
    ):
        raise ValueError("ANALYSIS_SCORE_DURABLE_ORIGIN_INVALID")
    metadata = manifest["metadata"]
    if (
        type(metadata) is not dict
        or not {"schema", *_SCORE_HEADER_FIELDS} <= set(metadata)
        or set(metadata) - {"schema", *_SCORE_HEADER_FIELDS} - _SCORE_OPTIONAL_METADATA
        or metadata["schema"] != SCORE_SNAPSHOT_SCHEMA
        or any(metadata[field] != header[field] for field in _SCORE_HEADER_FIELDS)
    ):
        raise ValueError("ANALYSIS_SCORE_DURABLE_METADATA_INVALID")
    if "fixed_market_context" in metadata:
        context = dict(metadata["fixed_market_context"])
        digest = context.pop("context_sha256", None)
        if (
            context.get("trade_date") != metadata["trade_date"]
            or context.get("decision_known_at") != metadata["input_decision_at"]
            or canonical_sha256(context) != digest
        ):
            raise ValueError("ANALYSIS_SCORE_FIXED_MARKET_CONTEXT_MISMATCH")
    if "frozen_announcement_source" in metadata:
        _validate_frozen_announcement_source(
            metadata["frozen_announcement_source"], trade_date=metadata["trade_date"],
            decision_at=metadata["input_decision_at"],
        )
    if "frozen_core_inputs" in metadata:
        _validate_frozen_core_inputs(
            metadata["frozen_core_inputs"], initial_announcement=metadata.get("frozen_announcement_source"),
        )

    shared, shards = manifest["shared_scored_fields"], manifest["shards"]
    if (
        type(shared) is not dict
        or set(shared) not in (set(), {_SCORE_SHARED_PROOF_FIELD})
        or (shared and (type(shared[_SCORE_SHARED_PROOF_FIELD]) is not dict or len(_snapshot_json_bytes(shared)) > 65 * 1024))
        or type(shards) is not list or not 0 < len(shards) <= header["stock_count"]
    ):
        raise ValueError("ANALYSIS_SCORE_DURABLE_MANIFEST_INVALID")
    previous, total = "", 0
    for shard in shards:
        if (
            type(shard) is not dict
            or set(shard) != {"first_code", "last_code", "row_count", "sha256"}
            or not _durable_score_stock_code(shard["first_code"])
            or not _durable_score_stock_code(shard["last_code"])
            or not previous < shard["first_code"] <= shard["last_code"]
            or type(shard["row_count"]) is not int
            or not 0 < shard["row_count"] <= _DURABLE_SCORE_SHARD_ROWS
            or (shard["row_count"] == 1) != (shard["first_code"] == shard["last_code"])
            or not _durable_score_digest(shard["sha256"])
        ):
            raise ValueError("ANALYSIS_SCORE_DURABLE_SHARD_DESCRIPTOR_INVALID")
        previous = shard["last_code"]
        total += shard["row_count"]
    if total != header["stock_count"]:
        raise ValueError("ANALYSIS_SCORE_DURABLE_COVERAGE_INVALID")
    return manifest


def rebind_durable_score_snapshot(
    value: Mapping[str, Any], *, store, run_uid: str, build_sha: str,
) -> dict[str, Any]:
    """Bind an existing frozen calculation to a replacement scheduler audit."""
    if (
        type(run_uid) is not str or re.fullmatch(r"[0-9a-f]{32}", run_uid) is None
        or type(build_sha) is not str or re.fullmatch(r"[0-9a-f]{40}", build_sha) is None
        or build_sha == "0" * 40
    ):
        raise ValueError("ANALYSIS_SCORE_PUBLISHER_INVALID")
    manifest = _read_score_manifest(value, trade_date=None, store=store)
    original = manifest["metadata"]
    if original["run_uid"] == run_uid:
        if original["build_sha"] != build_sha:
            raise ValueError("ANALYSIS_SCORE_PUBLISHER_IDENTITY_CHANGED")
        return dict(value)
    members = store.list_members(manifest["generation_sha256"], _DURABLE_SCORE_STAGE)
    if any(members.get(f"rows:{index:06d}") != shard["sha256"] for index, shard in enumerate(manifest["shards"])):
        raise ValueError("ANALYSIS_SCORE_DURABLE_SHARD_MEMBER_MISMATCH")
    return _store_score_manifest(store, {**manifest, "metadata": {**original, "run_uid": run_uid, "build_sha": build_sha}})


def read_score_snapshot_header(
    value: Mapping[str, Any], *, trade_date: str | None = None, store=None, engine=None,
) -> dict[str, Any]:
    """Authenticate durable score metadata without materializing any stock rows."""
    if isinstance(value, Mapping) and value.get("encoding") == DURABLE_SCORE_SNAPSHOT_ENCODING:
        try:
            authority = _score_artifact_store(store=store, engine=engine)
            return _read_score_manifest(value, trade_date=trade_date, store=authority)["metadata"]
        except (TypeError, KeyError, RuntimeError, SQLAlchemyError) as exc:
            raise ValueError("ANALYSIS_SCORE_DURABLE_MANIFEST_INVALID") from exc
    payload = decode_score_snapshot(value, trade_date=trade_date)
    return {key: member for key, member in payload.items() if key not in {"analysis_rows", "scored_rows"}}


def _read_score_shards(store, manifest: Mapping[str, Any]):
    members = store.list_members(manifest["generation_sha256"], _DURABLE_SCORE_STAGE)
    shards = manifest["shards"]
    if any(members.get(f"rows:{index:06d}") != shard["sha256"] for index, shard in enumerate(shards)):
        raise ValueError("ANALYSIS_SCORE_DURABLE_SHARD_MEMBER_MISMATCH")
    for offset in range(0, len(shards), _DURABLE_SCORE_BATCH_SHARDS):
        batch = shards[offset : offset + _DURABLE_SCORE_BATCH_SHARDS]
        artifacts = store.load_artifacts([descriptor["sha256"] for descriptor in batch])
        for descriptor in batch:
            yield descriptor, artifacts[descriptor["sha256"]]


def _decode_durable_score_snapshot(value: Mapping[str, Any], *, trade_date: str | None, store) -> dict[str, Any]:
    manifest = _read_score_manifest(value, trade_date=trade_date, store=store)
    metadata, shared = manifest["metadata"], manifest["shared_scored_fields"]
    analysis, scores, codes = [], [], []
    excluded, blocked = 0, 0
    input_proof = metadata["input_proof"]
    for desc, shard in _read_score_shards(store, manifest):
        if (
            type(shard) is not dict
            or set(shard) != {"schema", "analysis_rows", "scored_rows", "mirrored_event_details"}
            or shard["schema"] != _DURABLE_SCORE_SHARD_SCHEMA
            or len(_snapshot_json_bytes(shard)) > _DURABLE_SCORE_SHARD_BYTES
        ):
            raise ValueError("ANALYSIS_SCORE_DURABLE_SHARD_INVALID")
        items, scored, mirrored = shard["analysis_rows"], shard["scored_rows"], shard["mirrored_event_details"]
        if (
            type(items) is not list or type(scored) is not list or type(mirrored) is not list
            or len(items) != len(scored) or len(items) != desc["row_count"]
            or any(not _durable_score_stock_code(code) for code in mirrored)
            or mirrored != sorted(set(mirrored))
        ):
            raise ValueError("ANALYSIS_SCORE_DURABLE_SHARD_INVALID")
        stock_codes = []
        for item, score in zip(items, scored):
            if type(item) is not dict or type(score) is not dict:
                raise ValueError("ANALYSIS_SCORE_DURABLE_SHARD_ROW_INVALID")
            code = item.get("stock_code")
            if (
                not _durable_score_stock_code(code)
                or (stock_codes and code <= stock_codes[-1])
                or score.get("stock_code") != code
                or any(score.get(field) != input_proof[field] for field in _SCORE_PROOF_FIELDS)
                or set(score) & set(shared)
            ):
                raise ValueError("ANALYSIS_SCORE_DURABLE_ROW_BINDING_INVALID")
            stock_codes.append(code)
        if (
            stock_codes[0] != desc["first_code"] or stock_codes[-1] != desc["last_code"]
            or not set(mirrored) <= set(stock_codes)
        ):
            raise ValueError("ANALYSIS_SCORE_DURABLE_SHARD_COVERAGE_INVALID")
        for item, score in zip(items, scored):
            if item["stock_code"] in mirrored:
                if "event_risk_detail" in score or type(item.get("event_risk_detail")) is not str:
                    raise ValueError("ANALYSIS_SCORE_DURABLE_EVENT_DETAIL_INVALID")
                score["event_risk_detail"] = item["event_risk_detail"]
            score.update(deepcopy(shared))
            excluded += bool(score.get("finance_data_exclusion"))
            blocked += not score.get("finance_data_exclusion") and (
                score.get("finance_pit_status") != "AVAILABLE" or score.get("event_pit_status") != "AVAILABLE"
            )
        codes.extend(stock_codes)
        analysis.extend(items)
        scores.extend(scored)
    if (
        len(codes) != metadata["stock_count"] or canonical_sha256(codes) != metadata["stock_codes_sha256"]
        or excluded != metadata["data_excluded_count"] or blocked != metadata["data_blocked_count"]
    ):
        raise ValueError("ANALYSIS_SCORE_DURABLE_COVERAGE_INVALID")
    return {**metadata, "analysis_rows": analysis, "scored_rows": scores}


class _AuthenticatedDurableScore(dict):
    """An in-process readback bound to one immutable envelope and SQL authority."""

    __slots__ = ("_envelope_sha256", "_authority", "_metadata_sha256", "_projection_rows", "_stock_codes")

    def __init__(self, snapshot: dict[str, Any], envelope: Mapping[str, Any], authority) -> None:
        super().__init__(snapshot)
        self._envelope_sha256 = canonical_sha256(dict(envelope))
        self._authority = authority
        self._metadata_sha256 = canonical_sha256({
            key: value for key, value in snapshot.items() if key not in {"analysis_rows", "scored_rows"}
        })
        self._projection_rows = tuple({
            field: deepcopy(row[field]) for field in CANONICAL_ANALYSIS_COLUMNS if field in row
        } for row in snapshot["analysis_rows"])
        self._stock_codes = tuple(row["stock_code"] for row in snapshot["scored_rows"])


def _reuse_authenticated_score(
    score_snapshot: Mapping[str, Any], decoded_score_snapshot: Mapping[str, Any],
    *, target: str, store=None, engine=None,
) -> dict[str, Any]:
    header = _validate_durable_score_header(score_snapshot, trade_date=target)
    authority = store if store is not None else engine
    if (
        authority is None or (store is not None and engine is not None)
        or not isinstance(decoded_score_snapshot, _AuthenticatedDurableScore)
        or decoded_score_snapshot._authority is not authority
        or decoded_score_snapshot._envelope_sha256 != canonical_sha256(header)
        or any(decoded_score_snapshot.get(key) != header[key] for key in _SCORE_HEADER_FIELDS)
        or decoded_score_snapshot._metadata_sha256 != canonical_sha256({
            key: value for key, value in decoded_score_snapshot.items()
            if key not in {"analysis_rows", "scored_rows"}
        })
    ):
        raise ValueError("ANALYSIS_SCORE_DURABLE_READBACK_IDENTITY_MISMATCH")
    # Only the projection checker uses this cache. Keep its required fields
    # independent from the public mutable rows returned to other consumers.
    return {
        **decoded_score_snapshot,
        "analysis_rows": decoded_score_snapshot._projection_rows,
        "scored_rows": [{"stock_code": code} for code in decoded_score_snapshot._stock_codes],
    }


def decode_score_snapshot(
    value: Mapping[str, Any], *, trade_date: str | None = None, store=None, engine=None,
) -> dict[str, Any]:
    if isinstance(value, Mapping) and value.get("encoding") == DURABLE_SCORE_SNAPSHOT_ENCODING:
        try:
            authority = _score_artifact_store(store=store, engine=engine)
            decoded = _decode_durable_score_snapshot(value, trade_date=trade_date, store=authority)
            return _AuthenticatedDurableScore(decoded, value, store if store is not None else engine)
        except (TypeError, KeyError, RuntimeError, SQLAlchemyError) as exc:
            raise ValueError("ANALYSIS_SCORE_DURABLE_UNAVAILABLE") from exc
    if not isinstance(value, Mapping) or value.get("schema") != SCORE_SNAPSHOT_SCHEMA or value.get("encoding") not in {
        PRELIMINARY_ANALYSIS_SNAPSHOT_ENCODING, _HISTORICAL_SNAPSHOT_ENCODING,
        _SCORE_RECONSTRUCTION_ENCODING,
    }:
        raise ValueError("ANALYSIS_SCORE_SNAPSHOT_MISSING")
    encoded = str(value.get("payload_base64") or "")
    if not encoded or len(encoded) > SCORE_SNAPSHOT_MAX_BYTES:
        raise ValueError("ANALYSIS_SCORE_SNAPSHOT_SIZE_INVALID")
    try:
        compressed = base64.b64decode(encoded, validate=True)
        if hashlib.sha256(compressed).hexdigest() != value.get("compressed_sha256"):
            raise ValueError("analysis snapshot compressed root differs")
        dictionary_proof = value["encoding"] == _SCORE_RECONSTRUCTION_ENCODING
        payload, raw = _snapshot_expand(
            compressed,
            PRELIMINARY_ANALYSIS_SNAPSHOT_ENCODING if dictionary_proof else value["encoding"],
        )
    except (ValueError, TypeError, zlib.error) as exc:
        raise ValueError("ANALYSIS_SCORE_SNAPSHOT_INVALID") from exc
    if not isinstance(payload, dict):
        raise ValueError("ANALYSIS_SCORE_SNAPSHOT_INVALID")
    if (SCORE_RECONSTRUCTION_STORAGE_KEY in payload) != dictionary_proof:
        raise ValueError("ANALYSIS_SCORE_SNAPSHOT_INVALID")
    # The producer validates and canonicalizes the complete scored universe
    # once when the immutable snapshot is sealed. Readers authenticate the
    # exact immutable bytes with both hashes and the envelope; rebuilding every
    # row or serializing the payload again duplicated that work and could
    # exceed the publication lease.
    rebuilt = _score_snapshot_envelope(
        payload,
        raw,
        compressed,
        encoding=value["encoding"],
    )
    if dict(value) != rebuilt or (
        trade_date is not None and payload["trade_date"] != trade_date
    ):
        raise ValueError("ANALYSIS_SCORE_SNAPSHOT_BINDING_MISMATCH")
    if "frozen_announcement_source" in payload:
        _validate_frozen_announcement_source(
            payload["frozen_announcement_source"], trade_date=payload["trade_date"],
            decision_at=payload["input_decision_at"],
        )
    if "frozen_core_inputs" in payload:
        _validate_frozen_core_inputs(
            payload["frozen_core_inputs"], initial_announcement=payload.get("frozen_announcement_source"),
        )
    if dictionary_proof:
        try:
            return expand_score_reconstruction(payload)
        except ValueError as exc:
            raise ValueError("ANALYSIS_SCORE_SNAPSHOT_INVALID") from exc
    return payload


def _preliminary_analysis_snapshot_payload(
    *,
    analysis_rows: Iterable[Mapping[str, Any]],
    candidate_rows: Iterable[Mapping[str, Any]],
    scored_rows: Iterable[Mapping[str, Any]],
    market_mood_score: Any,
    flow_date: str,
    hot_date: str,
) -> dict[str, Any]:
    """Compress the complete reusable output of the expensive pre-analysis."""

    def normalize(
        rows: Iterable[Mapping[str, Any]],
    ) -> list[dict[str, Any]]:
        normalized = [
            {
                str(key): _snapshot_scalar(value)
                for key, value in sorted(dict(row).items())
            }
            for row in rows
        ]
        normalized.sort(key=lambda row: str(row.get("stock_code") or ""))
        codes = [str(row.get("stock_code") or "").zfill(6) for row in normalized]
        if (
            any(re.fullmatch(r"[0-9]{6}", code) is None for code in codes)
            or len(codes) != len(set(codes))
        ):
            raise ValueError("preliminary analysis snapshot code scope differs")
        return normalized

    analysis = normalize(analysis_rows)
    candidates = normalize(candidate_rows)
    scores = normalize(scored_rows)
    if not analysis or len(candidates) > 80:
        raise ValueError("preliminary analysis snapshot coverage differs")
    if {row["stock_code"] for row in scores} != {row["stock_code"] for row in analysis}:
        raise ValueError("preliminary full scoring universe differs")
    payload = {
        "schema": PRELIMINARY_ANALYSIS_SNAPSHOT_SCHEMA,
        "analysis_rows": analysis,
        "candidate_rows": candidates,
        "scored_rows": scores,
        "market_mood_score": _snapshot_scalar(market_mood_score),
        "flow_date": str(flow_date or ""),
        "hot_date": str(hot_date or ""),
    }
    return payload


def _preliminary_snapshot_envelope(payload: dict, raw: bytes, compressed: bytes, *, encoding: str) -> dict[str, Any]:
    encoded = base64.b64encode(compressed).decode("ascii")
    if len(encoded.encode("ascii")) > PRELIMINARY_ANALYSIS_SNAPSHOT_MAX_BYTES:
        raise ValueError(
            "preliminary analysis snapshot exceeds storage contract: "
            f"encoded_bytes={len(encoded)}, raw_bytes={len(raw)}, "
            f"limit_bytes={PRELIMINARY_ANALYSIS_SNAPSHOT_MAX_BYTES}"
        )
    return {
        "schema": PRELIMINARY_ANALYSIS_SNAPSHOT_SCHEMA,
        "encoding": encoding,
        "analysis_row_count": len(payload["analysis_rows"]),
        "candidate_row_count": len(payload["candidate_rows"]),
        "payload_sha256": hashlib.sha256(raw).hexdigest(),
        "compressed_sha256": hashlib.sha256(compressed).hexdigest(),
        "payload_base64": encoded,
    }


def build_preliminary_analysis_snapshot(
    *, analysis_rows: Iterable[Mapping[str, Any]],
    candidate_rows: Iterable[Mapping[str, Any]],
    scored_rows: Iterable[Mapping[str, Any]],
    market_mood_score: Any, flow_date: str, hot_date: str,
) -> dict[str, Any]:
    payload = _preliminary_analysis_snapshot_payload(
        analysis_rows=analysis_rows, candidate_rows=candidate_rows,
        scored_rows=scored_rows, market_mood_score=market_mood_score,
        flow_date=flow_date, hot_date=hot_date,
    )
    raw = _snapshot_json_bytes(payload)
    compact = compact_preliminary_reconstruction(payload)
    if compact is not None:
        return _preliminary_snapshot_envelope(
            payload,
            raw,
            _snapshot_compress(compact),
            encoding=_PRELIMINARY_RECONSTRUCTION_ENCODING,
        )
    return _preliminary_snapshot_envelope(payload, raw, _snapshot_compress(payload), encoding=PRELIMINARY_ANALYSIS_SNAPSHOT_ENCODING)


def decode_preliminary_analysis_snapshot(
    value: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate and expand one hash-bound reusable preliminary snapshot."""

    if not isinstance(value, Mapping):
        raise ValueError("preliminary analysis snapshot is unavailable")
    expected_keys = {
        "schema",
        "encoding",
        "analysis_row_count",
        "candidate_row_count",
        "payload_sha256",
        "compressed_sha256",
        "payload_base64",
    }
    if (
        set(value) != expected_keys
        or value.get("schema") != PRELIMINARY_ANALYSIS_SNAPSHOT_SCHEMA
        or value.get("encoding") not in {
            PRELIMINARY_ANALYSIS_SNAPSHOT_ENCODING,
            _PRELIMINARY_RECONSTRUCTION_ENCODING,
            _HISTORICAL_SNAPSHOT_ENCODING,
        }
    ):
        raise ValueError("preliminary analysis snapshot contract differs")
    encoded = str(value.get("payload_base64") or "")
    if not encoded or len(encoded.encode("ascii")) > PRELIMINARY_ANALYSIS_SNAPSHOT_MAX_BYTES:
        raise ValueError("preliminary analysis snapshot payload differs")
    try:
        compressed = base64.b64decode(encoded, validate=True)
        if hashlib.sha256(compressed).hexdigest() != value.get("compressed_sha256"):
            raise ValueError("analysis snapshot compressed root differs")
        is_compact_proof = value["encoding"] == _PRELIMINARY_RECONSTRUCTION_ENCODING
        payload, raw = _snapshot_expand(
            compressed,
            PRELIMINARY_ANALYSIS_SNAPSHOT_ENCODING if is_compact_proof else value["encoding"],
            historical_preliminary=True,
        )
        if is_compact_proof:
            payload = expand_preliminary_reconstruction(payload)
            raw = _snapshot_json_bytes(payload)
    except (ValueError, TypeError, zlib.error, json.JSONDecodeError) as exc:
        raise ValueError("preliminary analysis snapshot payload differs") from exc
    if (
        not isinstance(payload, dict)
        or payload.get("schema") != PRELIMINARY_ANALYSIS_SNAPSHOT_SCHEMA
        or hashlib.sha256(raw).hexdigest() != value.get("payload_sha256")
        or hashlib.sha256(compressed).hexdigest()
        != value.get("compressed_sha256")
        or not isinstance(payload.get("analysis_rows"), list)
        or not isinstance(payload.get("candidate_rows"), list)
        or not isinstance(payload.get("scored_rows"), list)
        or len(payload["analysis_rows"])
        != int(value.get("analysis_row_count") or 0)
        or len(payload["candidate_rows"])
        != int(value.get("candidate_row_count") or 0)
        or len(payload["candidate_rows"]) > 80
    ):
        raise ValueError("preliminary analysis snapshot root differs")
    rebuilt_payload = _preliminary_analysis_snapshot_payload(
        analysis_rows=payload["analysis_rows"],
        candidate_rows=payload["candidate_rows"],
        scored_rows=payload["scored_rows"],
        market_mood_score=payload.get("market_mood_score"),
        flow_date=str(payload.get("flow_date") or ""),
        hot_date=str(payload.get("hot_date") or ""),
    )
    canonical_raw = _snapshot_json_bytes(rebuilt_payload)
    # Historical preliminary envelopes bound the exact level-9 compressed
    # stream as well as canonical content. Preserve that validation verbatim.
    rebuilt_compressed = zlib.compress(canonical_raw, level=9) if value["encoding"] == _HISTORICAL_SNAPSHOT_ENCODING else compressed
    rebuilt = _preliminary_snapshot_envelope(rebuilt_payload, canonical_raw, rebuilt_compressed, encoding=value["encoding"])
    if raw != canonical_raw or dict(value) != rebuilt:
        raise ValueError("preliminary analysis snapshot content differs")
    return payload


def build_preliminary_upper_subject_receipt(
    *,
    trade_date: date | str,
    decision_at: datetime | str,
    build_sha: str,
    model_version: str,
    min_score: Any,
    candidates: Iterable[Mapping[str, Any]],
    analysis_snapshot: Mapping[str, Any] | None = None,
    top_n: int = DEFAULT_RECOMMEND_TOP_N,
) -> dict[str, Any]:
    """Seal the ordered pre-upper top-80 used as the MyQuant subject."""

    target = (
        trade_date.isoformat()
        if isinstance(trade_date, date)
        else str(trade_date or "").strip()
    )
    try:
        if date.fromisoformat(target).isoformat() != target:
            raise ValueError
    except ValueError as exc:
        raise ValueError("preliminary upper subject trade date is invalid") from exc
    if isinstance(decision_at, datetime):
        decision = decision_at
    else:
        raw_decision = str(decision_at or "").strip()
        try:
            decision = datetime.fromisoformat(raw_decision)
        except ValueError as exc:
            raise ValueError(
                "preliminary upper subject decision time is invalid"
            ) from exc
    if decision.tzinfo is not None or decision.microsecond != 0:
        raise ValueError("preliminary upper subject decision time is invalid")
    build = str(build_sha or "").strip().lower()
    model = str(model_version or "").strip()
    if (
        re.fullmatch(r"[0-9a-f]{40}", build) is None
        or build == "0" * 40
        or not model
        or len(model) > 128
    ):
        raise ValueError("preliminary upper subject build/model identity is invalid")
    ranked: list[dict[str, Any]] = []
    seen: set[str] = set()
    for rank, source in enumerate(candidates, start=1):
        code = str(source.get("stock_code") or "").strip().zfill(6)
        if re.fullmatch(r"(?:0|3|6)[0-9]{5}", code) is None or code in seen:
            raise ValueError("preliminary upper subject stock identity is invalid")
        seen.add(code)
        ranked.append({
            "rank": rank,
            "stock_code": code,
            **{
                field: _canonical_scalar(source.get(field))
                for field in (
                    *_PRELIMINARY_CANDIDATE_FIELDS,
                    *_PRELIMINARY_CONTEXT_FIELDS,
                )
                if field != "stock_code"
            },
        })
    top_n_int = int(top_n)
    if not 1 <= top_n_int <= MAX_RECOMMEND_TOP_N:
        raise ValueError(f"preliminary upper subject top_n out of range: {top_n_int}")
    if len(ranked) > top_n_int:
        raise ValueError(f"preliminary upper subject exceeds {top_n_int} stocks")
    if any(
        re.fullmatch(
            r"[0-9a-f]{64}",
            str(item.get("chase_bar_window_root_sha256") or ""),
        ) is None
        for item in ranked
    ):
        raise ValueError(
            "preliminary upper subject chase bar proof is incomplete"
        )
    ordered_codes = [item["stock_code"] for item in ranked]
    proof_source = ranked
    if not proof_source and analysis_snapshot is not None:
        proof_source = decode_preliminary_analysis_snapshot(analysis_snapshot)["scored_rows"]
    input_proofs = {
        tuple(_canonical_scalar(item.get(field)) for field in _PRELIMINARY_GLOBAL_PROOF_FIELDS)
        for item in proof_source
    }
    if len(input_proofs) != 1:
        raise ValueError("preliminary upper subject input proofs are ambiguous")
    input_proof = dict(zip(
        _PRELIMINARY_GLOBAL_PROOF_FIELDS,
        # This zip is deliberately restricted to facts shared by all 80
        # candidates.  Per-stock finance/event manifests remain bound in the
        # ordered candidate root above.
        next(iter(input_proofs)),
    ))
    sha_fields = (
        "membership_proof_sha256",
        "turnover_snapshot_semantic_sha256",
        "turnover_authority_sha256",
        "turnover_authority_set_sha256",
        "turnover_collector_binary_sha256",
        "turnover_full_market_proof_root_sha256",
        "flow_input_root_sha256",
    )
    if (
        any(
            re.fullmatch(r"[0-9a-f]{64}", str(input_proof.get(field) or ""))
            is None
            for field in sha_fields
        )
        or re.fullmatch(
            r"[0-9a-f]{40}",
            str(input_proof.get("turnover_collector_build_sha") or ""),
        ) is None
        or int(input_proof.get("turnover_full_market_count") or 0) < 3000
        or int(input_proof.get("flow_input_count") or 0) < 3000
        or str(input_proof.get("membership_snapshot_date") or "") != target
        or not str(input_proof.get("membership_snapshot_source") or "")
        or not str(input_proof.get("turnover_snapshot_run_id") or "")
        or not str(input_proof.get("turnover_authority_identity") or "")
    ):
        raise ValueError("preliminary upper subject input proof is incomplete")
    flow_min = datetime.fromisoformat(
        str(input_proof.get("flow_input_min_etl_sync_at") or "")
    )
    flow_max = datetime.fromisoformat(
        str(input_proof.get("flow_input_max_etl_sync_at") or "")
    )
    flow_decision = datetime.fromisoformat(
        str(input_proof.get("flow_input_decision_at") or "")
    )
    close_ready = datetime.combine(date.fromisoformat(target), datetime.min.time()).replace(
        hour=15,
        minute=10,
    )
    if (
        any(item.tzinfo is not None for item in (flow_min, flow_max, flow_decision))
        or flow_min < close_ready
        or flow_max > decision
        or flow_decision != decision
    ):
        raise ValueError("preliminary upper subject flow PIT proof differs")
    code_set_sha256 = canonical_sha256({
        "schema": "probiga.analysis-preliminary-upper-code-set.v1",
        "trade_date": target,
        "stock_codes": sorted(ordered_codes),
    })
    ordered_candidate_sha256 = canonical_sha256({
        "schema": "probiga.analysis-preliminary-upper-ranked-candidates.v1",
        "trade_date": target,
        "candidates": ranked,
    })
    core = {
        "schema": PRELIMINARY_UPPER_SUBJECT_SCHEMA,
        "trade_date": target,
        "decision_at": decision.isoformat(timespec="seconds"),
        "build_sha": build,
        "model_version": model,
        "top_n": top_n_int,
        "min_score": _canonical_scalar(min_score),
        "ordered_stock_codes": ordered_codes,
        "code_set_sha256": code_set_sha256,
        "ordered_candidate_sha256": ordered_candidate_sha256,
        "input_proof": input_proof,
        "ranked_candidates": ranked,
    }
    if analysis_snapshot is not None:
        decode_preliminary_analysis_snapshot(analysis_snapshot)
        core["analysis_snapshot"] = dict(analysis_snapshot)
    return {**core, "receipt_sha256": canonical_sha256(core)}


def validate_preliminary_upper_subject_receipt(
    value: Mapping[str, Any],
) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError("preliminary upper subject receipt must be an object")
    expected_keys = {
        "schema",
        "trade_date",
        "decision_at",
        "build_sha",
        "model_version",
        "top_n",
        "min_score",
        "ordered_stock_codes",
        "code_set_sha256",
        "ordered_candidate_sha256",
        "input_proof",
        "ranked_candidates",
        "receipt_sha256",
    }
    observed_keys = set(value)
    observed_top_n = value.get("top_n")
    if frozenset(observed_keys) not in {
        frozenset(expected_keys),
        frozenset(expected_keys | {"analysis_snapshot"}),
    } or type(observed_top_n) is not int or not 1 <= observed_top_n <= MAX_RECOMMEND_TOP_N:
        raise ValueError("preliminary upper subject receipt contract differs")
    candidates = value.get("ranked_candidates")
    if not isinstance(candidates, list):
        raise ValueError("preliminary upper subject candidates are invalid")
    rebuilt = build_preliminary_upper_subject_receipt(
        trade_date=value.get("trade_date"),
        decision_at=value.get("decision_at"),
        build_sha=str(value.get("build_sha") or ""),
        model_version=str(value.get("model_version") or ""),
        min_score=value.get("min_score"),
        candidates=candidates,
        analysis_snapshot=(
            value.get("analysis_snapshot")
            if "analysis_snapshot" in value
            else None
        ),
        top_n=observed_top_n,
    )
    if dict(value) != rebuilt:
        raise ValueError("preliminary upper subject receipt hash/content differs")
    return rebuilt


def build_turnover_evidence(core: Mapping[str, Any]) -> str:
    unsigned = {**dict(core), "schema": TURNOVER_EVIDENCE_SCHEMA}
    unsigned.pop("proof_sha256", None)
    payload = {**unsigned, "proof_sha256": canonical_sha256(unsigned)}
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _volume_at_lot_precision(value: Decimal) -> Decimal:
    return value.quantize(Decimal("1E2"), rounding=ROUND_HALF_UP)


def validate_turnover_evidence(value: Any) -> dict[str, Any]:
    try:
        payload = json.loads(value) if isinstance(value, str) else dict(value)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("turnover evidence JSON is invalid") from exc
    supplied_hash = str(payload.get("proof_sha256") or "").lower()
    unsigned = dict(payload)
    unsigned.pop("proof_sha256", None)
    stock_code = str(payload.get("stock_code") or "")
    trade_date = str(payload.get("trade_date") or "")
    try:
        parsed_trade_date = date.fromisoformat(trade_date)
        decision_known_at = datetime.fromisoformat(
            str(payload.get("decision_known_at") or "")
        )
    except ValueError as exc:
        raise ValueError("turnover evidence date is invalid") from exc
    if (
        payload.get("schema") != TURNOVER_EVIDENCE_SCHEMA
        or re.fullmatch(r"[0-9]{6}", stock_code) is None
        or parsed_trade_date.isoformat() != trade_date
        or decision_known_at.tzinfo is not None
        or decision_known_at.date() < parsed_trade_date
        or re.fullmatch(r"[0-9a-f]{64}", supplied_hash) is None
        or supplied_hash != canonical_sha256(unsigned)
        or payload.get("status") not in {"PASS", "DATA_BLOCKED"}
    ):
        raise ValueError("turnover evidence identity differs")
    if payload.get("status") == "DATA_BLOCKED":
        if not str(payload.get("reason") or "").startswith("DATA_BLOCKED:"):
            raise ValueError("turnover DATA_BLOCKED evidence differs")
        return payload
    try:
        volume = Decimal(str(payload.get("volume")))
        turnover = Decimal(str(payload.get("turnover_ratio")))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError("turnover evidence values are invalid") from exc
    if not volume.is_finite() or volume < 0 or not turnover.is_finite() or turnover < 0:
        raise ValueError("turnover evidence values are invalid")
    try:
        source_trade_date = date.fromisoformat(
            str(payload.get("source_trade_date") or "")
        )
        captured_at = datetime.fromisoformat(
            str(payload.get("captured_at") or "")
        )
        provider_http_at = parsedate_to_datetime(
            str(payload.get("provider_http_date") or "")
        )
        qmt_received_at = datetime.fromisoformat(
            str(payload.get("qmt_received_at") or "")
        )
        source_values = tuple(
            Decimal(str(payload.get(f"source_{name}")))
            for name in ("open", "high", "low", "close", "volume_shares")
        )
        qmt_values = tuple(
            Decimal(str(payload.get(f"qmt_{name}")))
            for name in ("open", "high", "low", "close", "volume_shares")
        )
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError("direct turnover snapshot inputs are invalid") from exc
    provider_http_local = (
        provider_http_at.astimezone(_SHANGHAI).replace(tzinfo=None)
        if provider_http_at.tzinfo is not None
        else provider_http_at
    )
    target_source = str(payload.get("qmt_data_source") or "")
    target_quality = str(payload.get("qmt_quality_status") or "")
    target_permission = str(payload.get("qmt_permission_status") or "")
    target_provenance_supported = (
        target_source == "gj_big_qmt_inner"
        and target_quality == "QMT_ATTESTED"
        and target_permission == "SUPPORTED"
    ) or (
        target_source == "qmt_datadir"
        and target_quality == "VERIFIED"
        and target_permission == "SUPPORTED"
    ) or (
        target_source in VERIFIED_FREE_DAILY_ROW_SOURCES
        and target_quality == "SOURCE_VERIFIED"
        and target_permission == "SUPPORTED"
    )
    if (
        payload.get("source_table") != "st_market_field_capture_row"
        or payload.get("formula") != TURNOVER_DIRECT_FORMULA
        or payload.get("provider") != "eastmoney.push2his.kline"
        or payload.get("transport_contract") not in {
            "HTTPS_TLS_VERIFIED_DIRECT",
            "HTTPS_TLS_VERIFIED_PINNED_RESOLVE_V1",
        }
        or not str(payload.get("resolved_endpoint") or "").strip()
        or len(str(payload.get("resolved_endpoint") or "")) > 160
        or payload.get("source_field") != "f61"
        or payload.get("unit") != "PERCENT"
        or source_trade_date != parsed_trade_date
        or captured_at.tzinfo is not None
        or captured_at > decision_known_at
        or provider_http_local.tzinfo is not None
        or provider_http_local > decision_known_at
        or qmt_received_at.tzinfo is not None
        or qmt_received_at > decision_known_at
        or not target_provenance_supported
        or not str(payload.get("qmt_batch_id") or "").strip()
        or not str(payload.get("qmt_data_version") or "").strip()
        or (
            payload.get("market_data_authority") == "QMT"
            and volume != qmt_values[-1]
        )
        or (
            payload.get("market_data_authority") != "QMT"
            and (
                source_values[:-1] != qmt_values[:-1]
                or source_values[-1] != _volume_at_lot_precision(qmt_values[-1])
                or volume != source_values[-1]
            )
        )
        or any(not item.is_finite() or item <= 0 for item in source_values)
        or any(not item.is_finite() or item <= 0 for item in qmt_values)
        or turnover
        != turnover.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        or re.fullmatch(
            r"[0-9a-f]{32}", str(payload.get("snapshot_run_id") or "")
        ) is None
        or re.fullmatch(
            r"[0-9a-f]{40}", str(payload.get("collector_build_sha") or "")
        ) is None
        or str(payload.get("collector_build_sha") or "") == "0" * 40
        or payload.get("authority_proof_kind") != "QMT_DAILY_MARKET_TRUTH"
        or not str(payload.get("authority_proof_identity") or "").strip()
        or len(str(payload.get("authority_proof_identity") or "")) > 128
        or any(
            re.fullmatch(r"[0-9a-f]{64}", str(payload.get(name) or ""))
            is None
            for name in (
                "collector_binary_sha256",
                "authority_proof_sha256",
                "authority_set_sha256",
                "raw_payload_sha256",
                "snapshot_row_sha256",
                "snapshot_semantic_sha256",
            )
        )
        or any(
            str(payload.get(name) or "") == "0" * 64
            for name in (
                "collector_binary_sha256",
                "authority_proof_sha256",
                "authority_set_sha256",
            )
        )
    ):
        raise ValueError("direct turnover snapshot proof differs")
    return payload


def build_upper_limit_evidence(core: Mapping[str, Any]) -> str:
    unsigned = {**dict(core), "schema": UPPER_LIMIT_EVIDENCE_SCHEMA}
    unsigned.pop("proof_sha256", None)
    payload = {**unsigned, "proof_sha256": canonical_sha256(unsigned)}
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def validate_upper_limit_evidence(value: Any) -> dict[str, Any]:
    try:
        payload = json.loads(value) if isinstance(value, str) else dict(value)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("upper-limit evidence JSON is invalid") from exc
    unsigned = dict(payload)
    supplied_hash = str(unsigned.pop("proof_sha256", "") or "").lower()
    try:
        trade_date = date.fromisoformat(str(payload.get("trade_date") or ""))
        window_start = date.fromisoformat(
            str(payload.get("window_start_date") or payload.get("trade_date") or "")
        )
        window_end = date.fromisoformat(
            str(payload.get("window_end_date") or payload.get("trade_date") or "")
        )
        decision_at = datetime.fromisoformat(
            str(payload.get("decision_known_at") or "")
        )
        captured_at = datetime.fromisoformat(
            str(payload.get("captured_at") or payload.get("decision_known_at") or "")
        )
    except ValueError as exc:
        raise ValueError("upper-limit evidence date is invalid") from exc
    stock_code = str(payload.get("stock_code") or "")
    subject_identity = str(payload.get("subject_identity") or "")
    preliminary_payload_sha = str(
        payload.get("preliminary_receipt_payload_sha256") or ""
    ).lower()
    if (
        payload.get("schema") != UPPER_LIMIT_EVIDENCE_SCHEMA
        or re.fullmatch(r"[0-9]{6}", stock_code) is None
        or trade_date.isoformat() != str(payload.get("trade_date") or "")
        or decision_at.tzinfo is not None
        or captured_at.tzinfo is not None
        or captured_at > decision_at
        or window_start > window_end
        or window_end != trade_date
        or re.fullmatch(r"[0-9a-f]{64}", supplied_hash) is None
        or supplied_hash != canonical_sha256(unsigned)
        or payload.get("status") not in {"PASS", "DATA_BLOCKED"}
    ):
        raise ValueError("upper-limit evidence identity differs")
    if payload.get("status") == "DATA_BLOCKED":
        if not str(payload.get("reason") or "").startswith("DATA_BLOCKED:"):
            raise ValueError("upper-limit DATA_BLOCKED evidence differs")
        return payload
    if "published_at" in payload:
        try:
            published_at = datetime.fromisoformat(str(payload["published_at"]))
        except (ValueError, TypeError) as exc:
            raise ValueError("upper-limit publication time is invalid") from exc
        if published_at.tzinfo is not None or not captured_at <= published_at <= decision_at:
            raise ValueError("upper-limit publication time differs")
    if "stage_known_at" in payload:
        try:
            stage_known_at = datetime.fromisoformat(str(payload["stage_known_at"]))
        except (ValueError, TypeError) as exc:
            raise ValueError("upper-limit completion time is invalid") from exc
        if (
            "published_at" not in payload
            or stage_known_at.tzinfo is not None
            or not published_at <= stage_known_at <= decision_at
            or re.fullmatch(r"[0-9a-f]{64}", str(payload.get("stage_evidence_sha256") or "")) is None
            or not str(payload.get("stage_attempt_uid") or "")
        ):
            raise ValueError("upper-limit completion proof differs")
    upper_limit_identity = (
        str(payload.get("source_table") or ""),
        str(payload.get("provider") or ""),
        str(payload.get("transport_contract") or ""),
    )
    if (
        payload.get("capture_kind") != "DAILY_UPPER_LIMIT_HISTORY"
        or upper_limit_identity not in {
            (
                "st_market_field_capture_row",
                "myquant.gm.get_history_instruments",
                "MYQUANT_GM_SDK_FIXED_ACTION_V1",
            ),
            (
                "sm_stock_kline+eastmoney.push2ex.zt_pool",
                "eastmoney.push2ex.zt_pool+cn_exchange_limit_rule.v1",
                "HTTPS_TLS_VERIFIED_DIRECT_V1",
            ),
        }
        or payload.get("source_field") != "upper_limit"
        or payload.get("unit") != "PRICE_CNY"
        or payload.get("entitlement_status") != "SUPPORTED"
        or str(payload.get("timezone") or "") != "Asia/Shanghai"
        or not 0 <= int(payload.get("expected_stock_count") if payload.get("expected_stock_count") is not None else -1) <= 80
        or int(payload.get("expected_date_count") or 0) != 21
        or re.fullmatch(
            r"[0-9a-f]{32}", str(payload.get("snapshot_run_id") or "")
        )
        is None
        or any(
            re.fullmatch(r"[0-9a-f]{64}", str(payload.get(name) or ""))
            is None
            for name in (
                "expected_keyset_sha256",
                "subject_sha256",
                "code_set_sha256",
                "trade_dates_sha256",
                "calendar_manifest_sha256",
                "calendar_session_set_sha256",
                "snapshot_semantic_sha256",
                "stock_rows_sha256",
                "provider_response_sha256",
                "canonical_request_sha256",
                "worker_sha256",
            )
        )
        or not str(payload.get("sdk_version") or "").strip()
        or not str(payload.get("python_version") or "").strip()
        or not str(payload.get("subject_identity") or "").strip()
        or len(str(payload.get("subject_identity") or "")) > 128
        or (
            subject_identity.startswith("preview:")
            and (
                re.fullmatch(r"[0-9a-f]{64}", preliminary_payload_sha)
                is None
                or preliminary_payload_sha == "0" * 64
            )
        )
        or (
            not subject_identity.startswith("preview:")
            and bool(preliminary_payload_sha)
        )
        or not str(payload.get("calendar_batch_id") or "").strip()
        or len(str(payload.get("calendar_batch_id") or "")) > 64
    ):
        raise ValueError("direct upper-limit snapshot proof differs")
    return payload


def explicit_database_true(value: Any) -> bool:
    if value is True or value == 1:
        return True
    return str(value or "").strip().lower() in {"1", "true"}


def is_executable_recommendation(row: Mapping[str, Any]) -> bool:
    """The single four-gate definition used by writer and validator."""

    recommend_status = row.get("candidate_recommend_status")
    if not str(recommend_status or "").strip():
        recommend_status = row.get("recommend_status")
    ordinary_eligible = row.get("candidate_ordinary_buy_eligible")
    if ordinary_eligible is None:
        ordinary_eligible = row.get("ordinary_buy_eligible")
    return bool(
        str(recommend_status or "").strip().upper() == "ALLOW"
        and str(row.get("signal_status") or "").strip().upper()
        in {"BUY_READY", "CONFIRM"}
        and str(row.get("chase_risk_status") or "").strip().upper()
        == "ALLOW"
        and explicit_database_true(ordinary_eligible)
    )


def is_research_only_recommendation(row: Mapping[str, Any]) -> bool:
    """Return whether a persisted candidate is explicitly non-executable."""

    candidate_status = row.get("candidate_recommend_status")
    if not str(candidate_status or "").strip():
        candidate_status = row.get("recommend_status")
    candidate_ordinary = row.get("candidate_ordinary_buy_eligible")
    if candidate_ordinary is None:
        candidate_ordinary = row.get("ordinary_buy_eligible")
    return bool(
        str(candidate_status or "").strip().upper() == "SUSPENDED"
        and not explicit_database_true(candidate_ordinary)
        and not is_executable_recommendation(row)
    )


def research_only_publication_is_safe(manifest: Mapping[str, Any]) -> bool:
    """Accept a visible pool with no order authority only when every pick is sealed research-only."""

    try:
        recommendation_count = int(manifest.get("recommendation_count") or 0)
        executable_count = int(manifest.get("executable_count") or 0)
        research_only_count = int(manifest.get("research_only_count") or 0)
    except (TypeError, ValueError):
        return False
    return bool(
        manifest.get("publication_mode") == "RESEARCH_ONLY"
        and recommendation_count > 0
        and executable_count == 0
        and research_only_count == recommendation_count
    )


def publication_is_complete_empty(manifest: Mapping[str, Any]) -> bool:
    """Zero recommendations are valid only after a sealed full-universe score."""
    return bool(
        manifest.get("publication_mode") == "EMPTY"
        and manifest.get("score_snapshot_verified") is True
        and int(manifest.get("analysis_count") or 0) > 0
        and int(manifest.get("analysis_count") or 0) == int(manifest.get("score_stock_count") or 0)
        and int(manifest.get("recommendation_count") or 0) == 0
        and int(manifest.get("executable_count") or 0) == 0
        and int(manifest.get("score_data_blocked_count", -1)) == 0
        and int(manifest.get("score_data_excluded_count") or 0) < int(manifest.get("score_stock_count") or 0)
    )


def _live_publication_gates_aligned(row: Mapping[str, Any]) -> bool:
    status = str(row.get("publication_status") or "").strip().upper()
    live_recommend = str(
        row.get("recommend_status") or ""
    ).strip().upper()
    candidate_recommend = str(
        row.get("candidate_recommend_status") or ""
    ).strip().upper()
    live_ordinary = explicit_database_true(
        row.get("ordinary_buy_eligible")
    )
    candidate_ordinary = explicit_database_true(
        row.get("candidate_ordinary_buy_eligible")
    )
    if status == "PENDING":
        return live_recommend == "PENDING" and not live_ordinary
    if status == "ACTIVE":
        return (
            bool(candidate_recommend)
            and live_recommend == candidate_recommend
            and live_ordinary == candidate_ordinary
        )
    return False


def build_pool_manifest(
    *,
    trade_date: str,
    analysis_rows: Iterable[Mapping[str, Any]],
    recommendation_rows: Iterable[Mapping[str, Any]],
    score_snapshot: Mapping[str, Any] | None = None,
    decoded_score_snapshot: Mapping[str, Any] | None = None,
    store=None,
    engine=None,
) -> dict[str, Any]:
    target = str(trade_date or "").strip()[:10]
    try:
        if date.fromisoformat(target).isoformat() != target:
            raise ValueError
    except ValueError as exc:
        raise ValueError("canonical strategy pool trade_date is invalid") from exc

    analysis = _canonical_rows(
        analysis_rows,
        columns=CANONICAL_ANALYSIS_COLUMNS,
    )
    recommendation_sources = [dict(row) for row in recommendation_rows]
    recommendations = _canonical_rows(
        recommendation_sources,
        columns=CANONICAL_RECOMMENDATION_COLUMNS,
    )
    if decoded_score_snapshot is not None:
        if score_snapshot is None:
            raise ValueError("ANALYSIS_SCORE_DURABLE_READBACK_ENVELOPE_REQUIRED")
        snapshot = _reuse_authenticated_score(
            score_snapshot, decoded_score_snapshot, target=target, store=store, engine=engine,
        )
    elif score_snapshot is not None:
        snapshot = decode_score_snapshot(score_snapshot, trade_date=target, store=store, engine=engine)
    else:
        snapshot = None
    if snapshot is not None:
        frozen_analysis = _canonical_rows(snapshot["analysis_rows"], columns=CANONICAL_ANALYSIS_COLUMNS)
        # A frozen DATETIME can omit zero fractional seconds. Align only the
        # comparison copy so persisted hashes and sealed snapshot bytes stay exact.
        for persisted_row, frozen_row in zip(analysis, frozen_analysis):
            frozen_time = frozen_row["last_news_time"]
            persisted_time = persisted_row["last_news_time"]
            if isinstance(frozen_time, str) and persisted_time == f"{frozen_time}.000000":
                try:
                    normalized = datetime.fromisoformat(frozen_time).isoformat(timespec="microseconds")
                except ValueError:
                    continue
                if normalized == persisted_time:
                    frozen_row["last_news_time"] = normalized
        if frozen_analysis != analysis:
            difference = next(
                (
                    (left, frozen, column)
                    for left, frozen in zip(analysis, frozen_analysis)
                    for column in CANONICAL_ANALYSIS_COLUMNS
                    if left.get(column) != frozen.get(column)
                ),
                (None, None, "row_count"),
            )
            left, frozen, column = difference
            raise ValueError(
                "ANALYSIS_SCORE_PUBLICATION_ROWS_MISMATCH:"
                f"stock={str((left or {}).get('stock_code') or '-')}:"
                f"column={column}:"
                f"persisted={str((left or {}).get(column))[:80]!r}:"
                f"frozen={str((frozen or {}).get(column))[:80]!r}"
            )
        if not {row["stock_code"] for row in recommendations}.issubset({row["stock_code"] for row in snapshot["scored_rows"]}):
            raise ValueError("ANALYSIS_SCORE_RECOMMENDATION_UNIVERSE_MISMATCH")
    publisher_run_uids = sorted({
        str(row.get("publisher_run_uid") or "").strip().lower()
        for row in recommendation_sources
        if str(row.get("publisher_run_uid") or "").strip()
    })
    publication_statuses = sorted({
        str(row.get("publication_status") or "").strip().upper()
        for row in recommendation_sources
        if str(row.get("publication_status") or "").strip()
    })
    membership_proofs = sorted(
        {
            (
                str(row.get("membership_snapshot_date") or "")[:10],
                str(row.get("membership_snapshot_source") or "").strip(),
                str(row.get("membership_proof_sha256") or "")
                .strip()
                .lower(),
            )
            for row in recommendation_sources
            if str(row.get("membership_snapshot_date") or "").strip()
            or str(row.get("membership_snapshot_source") or "").strip()
            or str(row.get("membership_proof_sha256") or "").strip()
        }
    )
    if snapshot is not None:
        expected_publisher = [snapshot["run_uid"]]
        proof = snapshot["input_proof"]
        expected_membership = [(proof["membership_snapshot_date"], proof["membership_snapshot_source"], proof["membership_proof_sha256"])]
        if publisher_run_uids and publisher_run_uids != expected_publisher:
            raise ValueError("ANALYSIS_SCORE_PUBLICATION_RUN_MISMATCH")
        if membership_proofs and membership_proofs != expected_membership:
            raise ValueError("ANALYSIS_SCORE_MEMBERSHIP_MISMATCH")
        publisher_run_uids = expected_publisher
        membership_proofs = expected_membership
    turnover_proofs: list[dict[str, str]] = []
    upper_limit_proofs: list[dict[str, str]] = []
    upper_limit_pass_payloads: list[dict[str, Any]] = []
    for row in recommendation_sources:
        evidence = validate_turnover_evidence(
            row.get("turnover_evidence_json")
        )
        upper_evidence = validate_upper_limit_evidence(
            row.get("upper_limit_evidence_json")
        )
        if (
            evidence["stock_code"]
            != str(row.get("stock_code") or "").strip()
            or evidence["trade_date"] != target
            or upper_evidence["stock_code"]
            != str(row.get("stock_code") or "").strip()
            or upper_evidence["trade_date"] != target
            or (
                str(row.get("chase_risk_status") or "").upper()
                in {"ALLOW", "BLOCK"}
                and (
                    evidence["status"] != "PASS"
                    or upper_evidence["status"] != "PASS"
                )
            )
        ):
            raise ValueError("execution evidence differs from recommendation")
        turnover_proofs.append({
            "stock_code": evidence["stock_code"],
            "proof_sha256": evidence["proof_sha256"],
        })
        upper_limit_proofs.append({
            "stock_code": upper_evidence["stock_code"],
            "proof_sha256": upper_evidence["proof_sha256"],
        })
        if upper_evidence["status"] == "PASS":
            upper_limit_pass_payloads.append(upper_evidence)
    turnover_proofs.sort(key=lambda item: item["stock_code"])
    upper_limit_proofs.sort(key=lambda item: item["stock_code"])
    if upper_limit_pass_payloads:
        recommendation_codes = sorted(
            str(row.get("stock_code") or "").strip()
            for row in recommendation_sources
        )
        expected_code_set_sha256 = canonical_sha256({
            "schema": "probiga.upper-limit-code-set.v1",
            "target_date": target,
            "stock_codes": recommendation_codes,
        })
        immutable_run_identities = {
            (
                str(item.get("snapshot_run_id") or ""),
                str(item.get("subject_identity") or ""),
                str(item.get("subject_sha256") or ""),
                str(item.get("code_set_sha256") or ""),
                str(item.get("trade_dates_sha256") or ""),
                str(item.get("calendar_batch_id") or ""),
                str(item.get("calendar_manifest_sha256") or ""),
                str(item.get("calendar_session_set_sha256") or ""),
                str(item.get("expected_keyset_sha256") or ""),
                str(item.get("snapshot_semantic_sha256") or ""),
                str(item.get("provider_response_sha256") or ""),
                str(item.get("canonical_request_sha256") or ""),
                str(item.get("worker_sha256") or ""),
            )
            for item in upper_limit_pass_payloads
        }
        if (
            len(recommendation_codes) != len(set(recommendation_codes))
            or len(immutable_run_identities) != 1
            or any(
                int(item.get("expected_stock_count") or 0)
                != len(recommendation_codes)
                or str(item.get("code_set_sha256") or "")
                != expected_code_set_sha256
                for item in upper_limit_pass_payloads
            )
        ):
            raise ValueError(
                "upper-limit immutable subject differs from recommendation pool"
            )
    analysis_sha256 = canonical_sha256({
        "trade_date": target,
        "rows": analysis,
    })
    recommendation_sha256 = canonical_sha256({
        "trade_date": target,
        "rows": recommendations,
    })
    executable_count = sum(
        1 for row in recommendation_sources
        if is_executable_recommendation(row)
    )
    research_only_count = sum(
        1 for row in recommendation_sources
        if is_research_only_recommendation(row)
    )
    if not recommendations and snapshot is not None:
        publication_mode = "EMPTY"
    elif executable_count > 0:
        publication_mode = "EXECUTABLE"
    elif (
        recommendation_sources
        and research_only_count == len(recommendation_sources)
    ):
        publication_mode = "RESEARCH_ONLY"
    else:
        publication_mode = "INVALID"
    live_gate_alignment = all(
        _live_publication_gates_aligned(row)
        for row in recommendation_sources
    )
    core = {
        "schema": ANALYSIS_POOL_RECEIPT_SCHEMA,
        "trade_date": target,
        "analysis_count": len(analysis),
        "recommendation_count": len(recommendations),
        "executable_count": executable_count,
        "research_only_count": research_only_count,
        "publication_mode": publication_mode,
        "publisher_run_uids": publisher_run_uids,
        "membership_proofs": [
            {
                "snapshot_date": item[0],
                "source": item[1],
                "proof_sha256": item[2],
            }
            for item in membership_proofs
        ],
        "turnover_proofs": turnover_proofs,
        "upper_limit_proofs": upper_limit_proofs,
        "live_gate_alignment": live_gate_alignment,
        "analysis_sha256": analysis_sha256,
        "recommendation_sha256": recommendation_sha256,
    }
    if snapshot is not None:
        core.update({
            "score_snapshot_verified": True,
            "score_snapshot_sha256": score_snapshot["payload_sha256"],
            "score_stock_count": snapshot["stock_count"],
            "score_input_proof": snapshot["input_proof"],
            "score_data_blocked_count": snapshot["data_blocked_count"],
            "score_data_excluded_count": snapshot["data_excluded_count"],
        })
    return {
        **core,
        # Live two-phase state is deliberately outside the stable digest.
        # Candidate execution fields and publisher UID remain hash-bound.
        "publication_statuses": publication_statuses,
        "canonical_pool_sha256": canonical_sha256(core),
    }


def _read_persisted_analysis_rows(connection: Any, trade_date: str, columns: str) -> list:
    if connection.dialect.name != "mysql":
        return connection.execute(
            text(f"SELECT {columns} FROM stock_analysis_result "
                 "WHERE analysis_date=:trade_date ORDER BY stock_code"),
            {"trade_date": trade_date},
        ).mappings().all()

    from server.common.qmt_announcement_pit import (
        QMTAnnouncementBlocked,
        _live_announcement_read_hint,
        _live_announcement_reply_budget,
    )

    rows = []
    last_code = ""
    deadline = monotonic() + _ANALYSIS_READBACK_DEADLINE_SECONDS
    while True:
        stage = f"analysis-pool-readback:{last_code or 'start'}"
        cursor_filter = "AND stock_code>:last_code " if last_code else ""
        try:
            hint = _live_announcement_read_hint(mysql=True, deadline=deadline, stage=stage)
            statement = text(
                f"SELECT {hint}{columns} FROM stock_analysis_result "
                f"WHERE analysis_date=:trade_date {cursor_filter}ORDER BY stock_code LIMIT :page_limit"
            )
            with _live_announcement_reply_budget(connection, deadline=deadline, stage=stage):
                page = connection.execute(statement, {
                    "trade_date": trade_date, "last_code": last_code,
                    "page_limit": _ANALYSIS_READBACK_PAGE_SIZE + 1,
                }).mappings().all()
        except QMTAnnouncementBlocked as exc:
            # Terminal replay retries database transport errors and retains the
            # first immutable publication. A read deadline is not a rejection.
            cause = getattr(exc.__cause__, "orig", None) or exc
            raise OperationalError(
                f"ANALYSIS_POOL_READBACK_FAILED: {stage}", None, cause,
                connection_invalidated=bool(getattr(connection, "invalidated", False)),
            ) from exc
        # Read one extra row to detect an invalid duplicate at the cursor
        # boundary before using a strict keyset comparison on the next page.
        previous = last_code
        for row in page:
            code = row["stock_code"]
            if not isinstance(code, str) or re.fullmatch(r"[0-9]{6}", code) is None or code <= previous:
                raise ValueError(f"ANALYSIS_POOL_READBACK_STOCK_ORDER_DIFFERS: {stage}")
            previous = code
        if len(page) <= _ANALYSIS_READBACK_PAGE_SIZE:
            rows.extend(page)
            return rows
        rows.extend(page[:_ANALYSIS_READBACK_PAGE_SIZE])
        last_code = rows[-1]["stock_code"]


def read_persisted_pool_manifest(
    connection: Any, trade_date: str, *, score_snapshot: Mapping[str, Any] | None = None,
    decoded_score_snapshot: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    analysis_columns = ", ".join(f"`{name}`" for name in CANONICAL_ANALYSIS_COLUMNS)
    recommendation_read_columns = (
        *CANONICAL_RECOMMENDATION_COLUMNS,
        "recommend_status",
        "ordinary_buy_eligible",
        "publication_status",
    )
    recommendation_columns = ", ".join(
        f"`{name}`" for name in recommendation_read_columns
    )
    analysis_rows = _read_persisted_analysis_rows(connection, trade_date, analysis_columns)
    recommendation_rows = connection.execute(
        text(
            f"SELECT {recommendation_columns} FROM st_recommended_stocks "
            "WHERE pick_date=:trade_date ORDER BY stock_code"
        ),
        {"trade_date": trade_date},
    ).mappings().all()
    return build_pool_manifest(
        trade_date=trade_date,
        analysis_rows=analysis_rows,
        recommendation_rows=recommendation_rows,
        score_snapshot=score_snapshot,
        decoded_score_snapshot=decoded_score_snapshot,
        engine=connection,
    )


def build_publication_receipt(
    *,
    manifest: Mapping[str, Any],
    run_uid: str,
    publisher_task_type: str,
    build_sha: str,
    published_at: datetime | str,
    score_snapshot: Mapping[str, Any],
    store=None,
    engine=None,
) -> dict[str, Any]:
    snapshot = read_score_snapshot_header(
        score_snapshot, trade_date=str(manifest.get("trade_date") or ""), store=store, engine=engine,
    )
    if publisher_task_type not in ANALYSIS_SCORE_PUBLICATION_TASK_TYPES:
        raise ValueError("ANALYSIS_CANONICAL_PUBLISHER_REQUIRED")
    if datetime.fromisoformat(str(published_at)) < datetime.fromisoformat(snapshot["decision_at"]):
        raise ValueError("ANALYSIS_PUBLICATION_PRECEDES_DECISION")
    if snapshot["run_uid"] != run_uid or snapshot["build_sha"] != build_sha or manifest.get("score_snapshot_sha256") != score_snapshot.get("payload_sha256"):
        raise ValueError("ANALYSIS_SCORE_PUBLICATION_BINDING_MISMATCH")
    core = {
        **dict(manifest),
        "run_uid": str(run_uid or "").strip().lower(),
        "publisher_task_type": str(publisher_task_type or "").strip(),
        "build_sha": str(build_sha or "").strip().lower(),
        "published_at": _canonical_scalar(published_at),
        "score_snapshot": dict(score_snapshot),
    }
    return {**core, "receipt_id": canonical_sha256(core)}


def publication_receipt_is_valid(value: Mapping[str, Any], *, store=None, engine=None) -> bool:
    if not isinstance(value, Mapping):
        return False
    supplied = str(value.get("receipt_id") or "").strip().lower()
    core = dict(value)
    core.pop("receipt_id", None)
    try:
        snapshot = read_score_snapshot_header(
            value.get("score_snapshot") or {}, trade_date=str(value.get("trade_date") or ""),
            store=store, engine=engine,
        )
        if datetime.fromisoformat(str(value.get("published_at"))) < datetime.fromisoformat(snapshot["decision_at"]):
            return False
    except (ValueError, TypeError, KeyError):
        return False
    return bool(
        value.get("schema") == ANALYSIS_POOL_RECEIPT_SCHEMA
        and value.get("publisher_task_type") in ANALYSIS_SCORE_PUBLICATION_TASK_TYPES
        and re.fullmatch(r"[0-9a-f]{64}", supplied)
        and supplied == canonical_sha256(core)
        and snapshot["run_uid"] == value.get("run_uid")
        and snapshot["build_sha"] == value.get("build_sha")
        and value.get("score_snapshot_sha256") == value["score_snapshot"].get("payload_sha256")
    )


__all__ = [
    "ANALYSIS_POOL_RECEIPT_SCHEMA",
    "ANALYSIS_POOL_PUBLISHER_TASK_TYPES",
    "SCORE_SNAPSHOT_SCHEMA",
    "DURABLE_SCORE_SNAPSHOT_ENCODING",
    "PRELIMINARY_UPPER_SUBJECT_SCHEMA",
    "TURNOVER_DIRECT_FORMULA",
    "TURNOVER_EVIDENCE_SCHEMA",
    "CANONICAL_ANALYSIS_COLUMNS",
    "CANONICAL_RECOMMENDATION_COLUMNS",
    "build_pool_manifest",
    "build_score_snapshot",
    "build_durable_score_snapshot",
    "rebind_durable_score_snapshot",
    "build_preliminary_analysis_snapshot",
    "build_publication_receipt",
    "build_preliminary_upper_subject_receipt",
    "build_turnover_evidence",
    "canonical_sha256",
    "decode_preliminary_analysis_snapshot",
    "decode_score_snapshot",
    "read_score_snapshot_header",
    "explicit_database_true",
    "is_executable_recommendation",
    "is_research_only_recommendation",
    "publication_receipt_is_valid",
    "publication_is_complete_empty",
    "research_only_publication_is_safe",
    "read_persisted_pool_manifest",
    "validate_turnover_evidence",
    "validate_preliminary_upper_subject_receipt",
]
