#!/usr/bin/env python3
"""Coordinate one build-bound QMT Windows edge release bootstrap.

Linux appends a per-attempt quiescence hold before cutover, then the root broker
appends the matching activation grant only after the privileged schema cutover.
The Windows edge consumes that grant, proves a fresh scheduler identity,
captures native QMT catalog/calendar evidence, and appends a separate audit
receipt.  No mode in this tool allows Linux to call QMT.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import re
from socket import gethostname
import subprocess
import stat
import sys
import time
from typing import Any, Callable

from sqlalchemy import text


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from integrations.bigqmt import bridge as bigqmt_bridge
from integrations.bigqmt.release_identity import (
    STRATEGY_RELEASE_PROTOCOL,
    validate_strategy_release_payload,
)
from integrations.qmt import bridge
from integrations.qmt.local_history import (
    get_local_history_engine,
    validate_local_history_tables,
)
from server.common.qmt_attestation_contract import canonical_digest
from server.common.qmt_edge_release_receipt import (
    QmtEdgeReleaseReceiptError,
    build_qmt_edge_release_activation_grant,
    build_qmt_edge_release_quiescence_hold,
    build_qmt_edge_release_receipt,
    build_qmt_edge_release_request,
    check_qmt_edge_release_activation,
    insert_qmt_edge_release_activation_grant,
    insert_qmt_edge_release_quiescence_hold,
    insert_qmt_edge_release_receipt,
    insert_qmt_edge_release_request,
    load_existing_qmt_edge_release_request,
    load_latest_qmt_edge_release_quiescence_hold,
    load_qmt_edge_release_request,
    qmt_reference_validity_hours,
    validate_qmt_edge_release_receipt,
)
from server.common.qmt_history_coverage import validate_coverage_schema
from server.common.qmt_stock_catalog import (
    CATALOG_RETIREMENT_RECONCILIATION_SCHEMA,
)
from server.common.scheduler_runtime_health import (
    DEFAULT_SCHEDULER_POLL_SECONDS,
    QMT_WINDOWS_EDGE_ROLE,
    check_qmt_windows_edge_identity,
    check_qmt_windows_edge_release_receipt,
)
from server.common import qmt_edge_release_recovery as recovery


BIGQMT_STRATEGY_SOURCE = (
    ROOT
    / "integrations"
    / "bigqmt"
    / "qmt_strategy"
    / "probiga_big_qmt_bridge.py"
)
INDEX_WEIGHT_PUBLICATION_RECEIPT_SCHEMA = (
    "probiga.qmt-index-weight-publication-receipt.v1"
)
RETIREMENT_RECONCILIATION_SCHEMA = (
    CATALOG_RETIREMENT_RECONCILIATION_SCHEMA
)


def _require_activation_grant_root() -> None:
    """Keep the migrator credential unavailable to Windows/runtime callers."""

    if (
        os.name != "posix"
        or not hasattr(os, "geteuid")
        or os.geteuid() != 0
    ):
        raise PermissionError(
            "QMT edge activation grants require the root production broker"
        )


def _create_activation_grant_engine() -> Any:
    """Open and attest the fixed root-only production migrator identity."""

    _require_activation_grant_root()
    from tools.env_config import load_project_env
    from tools.prepare_strategy_governance_schema import (
        EXPECTED_MIGRATOR_USER,
        MIGRATOR_OPTION_FILE,
        _create_migrator_engine,
        _read_option_credential,
        _require_root_execution,
        _runtime_ssl_ca,
    )

    # Reuse the schema broker's protected option-file, fixed TLS endpoint and
    # complete MySQL 8.4 target attestation.  Root is checked before loading
    # project configuration so a Windows/runtime caller cannot even attempt to
    # open the protected migrator credential.
    _require_root_execution()
    load_project_env()
    credential = _read_option_credential(
        MIGRATOR_OPTION_FILE,
        expected_user=EXPECTED_MIGRATOR_USER.split("@", 1)[0],
    )
    ssl_ca = _runtime_ssl_ca()
    if credential.path.samefile(ssl_ca):
        raise RuntimeError("QMT edge activation credential aliases the TLS CA")
    engine = _create_migrator_engine(credential, ssl_ca)
    try:
        with engine.connect() as connection:
            _attest_activation_grant_connection(connection)
        return engine
    except BaseException:
        engine.dispose()
        raise


def _attest_activation_grant_connection(connection: Any) -> None:
    """Bind grant authority to the exact connection that will INSERT it."""

    from server.common.scheduler_task_history_schema import (
        QMT_EDGE_RELEASE_ACTIVATION_SESSION_USER,
    )
    from tools.prepare_strategy_governance_schema import (
        DATABASE_NAME,
        EXPECTED_MIGRATOR_USER,
        _read_sa_state,
        _validate_target_state,
    )

    if EXPECTED_MIGRATOR_USER != QMT_EDGE_RELEASE_ACTIVATION_SESSION_USER:
        raise RuntimeError("QMT edge activation migrator identity contract differs")
    state = _read_sa_state(connection)
    _validate_target_state(
        state,
        expected_user=EXPECTED_MIGRATOR_USER,
        require_database=True,
        expected_trust=0,
        require_trigger_session=True,
    )
    identities = connection.execute(text(
        "SELECT CURRENT_USER() AS activation_grant_current_identity, "
        "USER() AS activation_grant_session_identity, "
        "DATABASE() AS activation_grant_database_name"
    )).mappings().all()
    if len(identities) != 1:
        raise RuntimeError("QMT edge activation migrator identity is unavailable")
    identity = identities[0]
    if (
        str(identity.get("activation_grant_current_identity") or "")
        != EXPECTED_MIGRATOR_USER
        or str(identity.get("activation_grant_session_identity") or "")
        != EXPECTED_MIGRATOR_USER
        or str(identity.get("activation_grant_database_name") or "")
        != DATABASE_NAME
    ):
        raise RuntimeError("QMT edge activation migrator identity differs")


def _create_recovery_runtime_engine() -> Any:
    """Read the existing fixed protected runtime configuration, never CLI URLs."""
    _require_activation_grant_root()
    from tools.env_config import create_tool_engine, load_project_env

    protected = Path("/opt/ProBigA/.env")
    parent = protected.parent
    if protected.is_symlink() or parent.is_symlink() or parent.resolve() != parent:
        raise RuntimeError("recovery runtime configuration path differs")
    info = protected.stat()
    parent_info = parent.stat()
    if (
        not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1
        or stat.S_IMODE(info.st_mode) != 0o640 or parent_info.st_uid != 0
        or stat.S_IMODE(parent_info.st_mode) != 0o755
    ):
        raise RuntimeError("recovery runtime configuration is not protected")
    load_project_env(protected)
    return create_tool_engine()


def _validated_runtime_env_file(value: str) -> Path:
    """Accept one explicit ordinary project .env for read-only controllers."""
    path = Path(value)
    if not path.is_absolute() or path.name != ".env":
        raise RuntimeError("runtime environment must be an absolute .env path")
    parent = path.parent
    if path.is_symlink() or parent.is_symlink():
        raise RuntimeError("runtime environment path must not contain a symlink")
    try:
        resolved = path.resolve(strict=True)
        resolved_parent = parent.resolve(strict=True)
        info = path.stat()
    except OSError as exc:
        raise RuntimeError("runtime environment path is unavailable") from exc
    if resolved != path or resolved_parent != parent or not stat.S_ISREG(info.st_mode):
        raise RuntimeError("runtime environment path is not an ordinary file")
    return path


def _assert_recovery_database_identity(connection: Any, seal: dict[str, Any]) -> None:
    rows = connection.execute(text(
        "SELECT @@server_uuid AS server_uuid, DATABASE() AS database_name"
    )).mappings().all()
    if len(rows) != 1 or (
        rows[0]["server_uuid"] != seal.get("trigger_inventory_server_uuid")
        or rows[0]["database_name"] != seal.get("trigger_inventory_seal_database")
    ):
        raise RuntimeError("RECOVERY_BLOCKED: runtime and protected ledger databases differ")


def _load_reusable_reference_capture(
    connection: Any,
    *,
    now: datetime,
) -> tuple[
    dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]
] | None:
    """Return the newest still-current immutable catalog/calendar receipt."""

    rows = connection.execute(
        text(
            "SELECT output FROM st_scheduled_task_history "
            "WHERE task_type='qmt_edge_release_bootstrap' "
            "AND status='success' ORDER BY finished_at DESC LIMIT 20"
        )
    ).mappings().all()
    for row in rows:
        try:
            payload = json.loads(str(row.get("output") or ""))
            verified = validate_qmt_edge_release_receipt(
                connection,
                payload,
                expected_build_sha=str(payload["build_sha"]),
                expected_host_name=str(payload["host_name"]),
                expected_scheduler_instance_id=str(
                    payload["scheduler_instance_id"]
                ),
            )
            reference_captured_at = datetime.fromisoformat(
                str(verified["catalog_captured_at"])
            )
            age_hours = (now - reference_captured_at).total_seconds() / 3600.0
            if not 0 <= age_hours <= qmt_reference_validity_hours():
                continue
            batch_id = str(verified["catalog_batch_id"])
            catalog = {"batch_id": batch_id}
            calendar = {
                "batch_id": batch_id,
                "start_date": str(verified["calendar_start_date"]),
                "end_date": str(verified["calendar_end_date"]),
            }
            catalog_insert = {
                "batch_id": batch_id,
                "manifest_hash": str(verified["catalog_manifest_hash"]),
            }
            calendar_insert = {
                "batch_id": batch_id,
                "manifest_hash": str(verified["calendar_manifest_hash"]),
            }
            summary = {
                "mode": "REUSED_VERIFIED",
                "batch_id": batch_id,
                "source_release_build_sha": str(verified["build_sha"]),
                "source_captured_at": str(verified["catalog_captured_at"]),
                "age_hours": round(max(0.0, age_hours), 3),
                "catalog_manifest_hash": str(
                    verified["catalog_manifest_hash"]
                ),
                "calendar_manifest_hash": str(
                    verified["calendar_manifest_hash"]
                ),
            }
            return catalog, calendar, catalog_insert, calendar_insert, summary
        except Exception:
            continue
    return None


def _validated_reference_capture(
    capture: Any,
    *,
    expected_build_sha: str,
) -> tuple[
    dict[str, Any],
    dict[str, Any],
    dict[str, Any],
    dict[str, Any],
    dict[str, Any],
]:
    """Validate exactly the workload published, without unrelated index gates."""

    def incomplete() -> None:
        raise RuntimeError("QMT immutable reference capture is incomplete")

    if not isinstance(capture, dict):
        incomplete()
    tables = capture.get("tables")
    catalog = capture.get("stock_catalog")
    calendar = capture.get("trade_calendar")
    publication = capture.get("index_weight_publication")
    catalog_only = capture.get("mode") == "catalog_only"
    if not all(
        isinstance(value, dict)
        for value in (tables, catalog, calendar, publication)
    ):
        incomplete()
    catalog_insert = tables.get("qmt_stock_catalog_batch")
    calendar_insert = tables.get("qmt_trade_calendar_batch")
    raw_publish = tables.get("qmt_index_weight")
    business_publish = tables.get("si_index_constituent")
    if not all(
        isinstance(value, dict)
        for value in ((catalog_insert, calendar_insert) if catalog_only
                      else (catalog_insert, calendar_insert, raw_publish, business_publish))
    ):
        incomplete()
    expected_sha = str(expected_build_sha or "").strip().lower()
    batch_values = [
        capture.get("batch_id"),
        catalog.get("batch_id"),
        calendar.get("batch_id"),
        catalog_insert.get("batch_id"),
        calendar_insert.get("batch_id"),
    ]
    if (
        re.fullmatch(r"[0-9a-f]{40}", expected_sha) is None
        or expected_sha == "0" * 40
        or capture.get("release_build_sha") != expected_sha
        or any(not isinstance(value, str) for value in batch_values)
        or len(set(batch_values)) != 1
        or re.fullmatch(
            r"qmt_rel_[0-9a-f]{40}_[0-9]{14}",
            batch_values[0],
        ) is None
        or catalog_insert.get("status") != "INSERTED"
        or calendar_insert.get("status") != "INSERTED"
        or (not catalog_only and (publication.get("schema")
        != INDEX_WEIGHT_PUBLICATION_RECEIPT_SCHEMA
        or publication.get("atomic") is not True))
    ):
        incomplete()

    def validate_manifest(
        manifest: dict[str, Any], inserted: dict[str, Any],
    ) -> str:
        manifest_hash = inserted.get("manifest_hash")
        inserted_manifest = {
            key: value
            for key, value in inserted.items()
            if key not in {"status", "manifest_hash"}
        }
        if (
            not isinstance(manifest_hash, str)
            or re.fullmatch(r"[0-9a-f]{64}", manifest_hash) is None
            or inserted_manifest != manifest
            or canonical_digest(manifest) != manifest_hash
        ):
            incomplete()
        return manifest_hash

    catalog_manifest_hash = validate_manifest(catalog, catalog_insert)
    calendar_manifest_hash = validate_manifest(calendar, calendar_insert)

    if catalog_only:
        proof = capture.get("reference_capture")
        retirement = capture.get("retirement_reconciliation")
        if (capture.get("status") != "success" or not isinstance(proof, dict)
                or proof.get("schema") != "probiga.qmt-reference-capture.v1"
                or re.fullmatch(r"[0-9a-f]{64}", str(proof.get("sha256") or "")) is None
                or type(proof.get("partition_count")) is not int or proof["partition_count"] <= 0
                or proof.get("collector_build_sha") != batch_values[0][8:48]):
            incomplete()
        if retirement is not None and (
            not isinstance(retirement, dict)
            or retirement.get("schema")
            != RETIREMENT_RECONCILIATION_SCHEMA
            or retirement.get("source") != "baostock.query_stock_basic"
            or type(retirement.get("row_count")) is not int
            or retirement["row_count"] <= 0
            or re.fullmatch(
                r"[0-9a-f]{64}",
                str(retirement.get("retirement_batch_id") or ""),
            ) is None
        ):
            incomplete()
        return catalog, calendar, catalog_insert, calendar_insert, {
            "capture_status": "success", "workload": "STOCK_CATALOG_NATIVE_CALENDAR",
            "batch_id": batch_values[0], "catalog_manifest_hash": catalog_manifest_hash,
            "calendar_manifest_hash": calendar_manifest_hash, "source_capture": proof,
            "retirement_reconciliation": retirement,
        }

    # A full index publication remains strictly validated. It cannot borrow
    # the stock workload's reduced prerequisites or claim unavailable weights.
    if batch_values[0][8:48] != expected_sha:
        incomplete()

    count_names = (
        "expected_index_count",
        "successful_index_count",
        "preserved_index_count",
        "returned_rows",
    )
    counts = {name: publication.get(name) for name in count_names}
    if any(type(value) is not int or value < 0 for value in counts.values()):
        incomplete()
    expected_count = counts["expected_index_count"]
    successful_count = counts["successful_index_count"]
    preserved_count = counts["preserved_index_count"]
    returned_rows = counts["returned_rows"]
    if (
        expected_count <= 0
        or successful_count <= 0
        or returned_rows <= 0
        or expected_count != successful_count + preserved_count
    ):
        incomplete()

    def symbol_list(name: str, expected_size: int) -> list[str]:
        value = publication.get(name)
        if (
            not isinstance(value, list)
            or len(value) != expected_size
            or any(
                not isinstance(item, str)
                or re.fullmatch(r"[0-9]{6}\.(?:SH|SZ|BJ)", item) is None
                for item in value
            )
            or len(set(value)) != len(value)
        ):
            incomplete()
        return value

    expected = symbol_list("expected_index_qmt_codes", expected_count)
    successful = symbol_list("successful_index_qmt_codes", successful_count)
    preserved = symbol_list("preserved_index_qmt_codes", preserved_count)
    if (
        set(successful) & set(preserved)
        or set(successful) | set(preserved) != set(expected)
    ):
        incomplete()

    per_index = publication.get("per_index")
    if not isinstance(per_index, list) or len(per_index) != expected_count:
        incomplete()
    successful_set = set(successful)
    preserved_set = set(preserved)
    observed: list[str] = []
    observed_rows = 0
    for item in per_index:
        if not isinstance(item, dict):
            incomplete()
        symbol = item.get("index_qmt_code")
        row_count = item.get("returned_rows")
        if (
            not isinstance(symbol, str)
            or item.get("index_code") != symbol.split(".", 1)[0]
            or type(row_count) is not int
            or row_count < 0
        ):
            incomplete()
        observed.append(symbol)
        observed_rows += row_count
        if symbol in successful_set:
            valid_partition = (
                row_count > 0
                and item.get("source_status") == "NON_EMPTY"
                and item.get("publication_action") == "REPLACE_PARTITION"
            )
        elif symbol in preserved_set:
            valid_partition = (
                row_count == 0
                and item.get("source_status") == "EMPTY_OR_FAILED"
                and item.get("publication_action")
                == "PRESERVE_PREVIOUS_PARTITION"
            )
        else:
            valid_partition = False
        if not valid_partition:
            incomplete()
    if observed != expected or observed_rows != returned_rows:
        incomplete()

    ratio = publication.get("coverage_ratio")
    if (
        isinstance(ratio, bool)
        or not isinstance(ratio, (int, float))
        or not math.isfinite(float(ratio))
        or abs(float(ratio) - successful_count / expected_count) > 1e-12
    ):
        incomplete()
    raw_accepted_rows = raw_publish.get("accepted_rows")
    business_accepted_rows = business_publish.get("accepted_rows")
    if (
        type(raw_accepted_rows) is not int
        or type(business_accepted_rows) is not int
    ):
        incomplete()
    if publication.get("coverage_complete") is True:
        valid_state = (
            capture.get("status") == "success"
            and successful_count == expected_count
            and preserved_count == 0
            and publication.get("coverage_status") == "COMPLETE"
            and publication.get("publication_status") == "FULL_ATOMIC_REPLACE"
            and publication.get("publication_scope") == "ALL_QMT_INDEXES"
            and raw_publish.get("status") == "REPLACED_QMT_ROWS_COMPLETE"
            and business_publish.get("status")
            == "REPLACED_QMT_ROWS_COMPLETE"
        )
    elif publication.get("coverage_complete") is False:
        valid_state = (
            capture.get("status") == "partial"
            and successful_count < expected_count
            and preserved_count > 0
            and publication.get("coverage_status") == "PARTIAL"
            and publication.get("publication_status")
            == "PARTIAL_ATOMIC_PARTITION_REPLACE"
            and publication.get("publication_scope") == "SUCCESSFUL_INDEXES"
            and raw_publish.get("status")
            == "REPLACED_SUCCESSFUL_PARTITIONS"
            and business_publish.get("status")
            == "REPLACED_SUCCESSFUL_PARTITIONS"
        )
    else:
        valid_state = False
    if (
        not valid_state
        or raw_accepted_rows != returned_rows
        or business_accepted_rows != returned_rows
    ):
        incomplete()
    summary = {
        "capture_status": capture["status"],
        "batch_id": batch_values[0],
        "catalog_manifest_hash": catalog_manifest_hash,
        "calendar_manifest_hash": calendar_manifest_hash,
        "index_weight_publication": {
            key: publication[key]
            for key in (
                "schema",
                "coverage_status",
                "coverage_complete",
                "expected_index_count",
                "successful_index_count",
                "preserved_index_count",
                "coverage_ratio",
                "returned_rows",
                "publication_status",
                "publication_scope",
                "atomic",
            )
        } | {
            "publication_receipt_hash": canonical_digest(publication),
            "qmt_index_weight_accepted_rows": raw_accepted_rows,
            "si_index_constituent_accepted_rows": business_accepted_rows,
        },
    }
    return catalog, calendar, catalog_insert, calendar_insert, summary


def validate_bigqmt_strategy_release(
    payload: dict[str, Any],
    *,
    expected_build_sha: str,
    expected_source_sha256: str | None = None,
    expected_git_blob: str | None = None,
    expected_artifact_sha256: str | None = None,
) -> dict[str, Any]:
    """Prove QMT is serving the exact build's frozen strategy bytes."""
    return validate_strategy_release_payload(
        payload,
        expected_build_sha=expected_build_sha,
        root=ROOT,
        source_path=BIGQMT_STRATEGY_SOURCE,
        expected_source_sha256=expected_source_sha256,
        expected_git_blob=expected_git_blob,
        expected_artifact_sha256=expected_artifact_sha256,
    )


def _git_head(root: Path = ROOT) -> str:
    result = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"],
        text=True,
        encoding="utf-8",
        errors="strict",
        capture_output=True,
        check=True,
        timeout=30,
    )
    return result.stdout.strip().lower()


def append_release_request(
    engine: Any, *, expected_build_sha: str, now: datetime | None = None,
) -> dict[str, Any]:
    payload = build_qmt_edge_release_request(
        build_sha=expected_build_sha,
        requested_at=(now or datetime.now()).replace(microsecond=0),
    )
    with engine.begin() as connection:
        result = insert_qmt_edge_release_request(connection, payload)
    return {"mode": "request", **result, "database_writes": True}


def append_release_request_with_quiescence(
    engine: Any,
    *,
    expected_build_sha: str,
    deployment_attempt_id: str,
    now: datetime | None = None,
    compatibility_install: bool = False,
) -> dict[str, Any]:
    """Atomically publish a per-attempt hold and the legacy SHA request.

    The hold is inserted first.  The legacy request is inserted second in the
    same transaction so an old updater can discover the target SHA, while a
    new updater can distinguish permission to quiesce from permission to run.
    """

    requested_at = (now or datetime.now()).replace(microsecond=0)
    with recovery.release_control_connection(engine) as connection:
        if compatibility_install:
            _attest_activation_grant_connection(connection)
        if recovery.has_protected_context(connection):
            raise RuntimeError("legacy compatibility handoff disabled after protected recovery context")
        request = load_existing_qmt_edge_release_request(
            connection,
            expected_build_sha=expected_build_sha,
        )
        request_exists = request is not None
        if request is None:
            request = build_qmt_edge_release_request(
                build_sha=expected_build_sha,
                requested_at=requested_at,
            )
        hold = build_qmt_edge_release_quiescence_hold(
            build_sha=expected_build_sha,
            deployment_attempt_id=deployment_attempt_id,
            requested_at=requested_at,
        )
        hold_result = insert_qmt_edge_release_quiescence_hold(connection, hold)
        request_result = (
            {"status": "idempotent", **request}
            if request_exists
            else insert_qmt_edge_release_request(connection, request)
        )
    status = (
        "idempotent"
        if hold_result["status"] == request_result["status"] == "idempotent"
        else "inserted"
    )
    return {
        "mode": "request-compatibility-quiescence" if compatibility_install else "request-quiescence",
        **({"compatibility_install": True} if compatibility_install else {}),
        "status": status,
        "build_sha": hold_result["build_sha"],
        "deployment_attempt_id": hold_result["deployment_attempt_id"],
        "request_run_uid": request_result["request_run_uid"],
        "hold_run_uid": hold_result["hold_run_uid"],
        "hold_hash": hold_result["hold_hash"],
        "release_request_status": request_result["status"],
        "quiescence_hold_status": hold_result["status"],
        "activation_granted": False,
        "real_order": False,
        "database_writes": True,
    }


def _append_release_activation_grant(
    engine: Any,
    *,
    expected_build_sha: str,
    deployment_attempt_id: str | None,
    mode: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    with recovery.release_control_connection(engine) as connection:
        _attest_activation_grant_connection(connection)
        hold = load_latest_qmt_edge_release_quiescence_hold(
            connection,
            expected_build_sha=expected_build_sha,
            expected_deployment_attempt_id=deployment_attempt_id,
        )
        global_hold = recovery.latest_hold(connection)
        if global_hold is None or global_hold["hold_hash"] != hold["hold_hash"]:
            raise RuntimeError("release activation attempt is not globally latest")
        grant = build_qmt_edge_release_activation_grant(
            hold=hold,
            granted_at=(now or datetime.now()).replace(microsecond=0),
        )
        result = insert_qmt_edge_release_activation_grant(connection, grant)
    return {
        "mode": mode,
        **result,
        "activation_granted": True,
        "database_writes": True,
    }


def append_release_activation_grant(
    engine: Any,
    *,
    expected_build_sha: str,
    deployment_attempt_id: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Authorize only the explicitly named newest hold after schema cutover."""

    return _append_release_activation_grant(
        engine,
        expected_build_sha=expected_build_sha,
        deployment_attempt_id=deployment_attempt_id,
        mode="activation-grant",
        now=now,
    )


def append_latest_release_activation_grant(
    engine: Any,
    *,
    expected_build_sha: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Recoverably grant the latest hold when the attempt ID was lost."""

    return _append_release_activation_grant(
        engine,
        expected_build_sha=expected_build_sha,
        deployment_attempt_id=None,
        mode="activation-grant-latest",
        now=now,
    )


def repair_release_activation(
    engine: Any,
    runtime_engine: Any,
    *,
    expected_build_sha: str,
    deployment_attempt_id: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Finish an exact activation after a completed coordinated cutover.

    A prior terminal grant may be followed by a new target only through the
    protected granted-supersession context. The new hold fences the predecessor
    immediately and remains non-writing until its own exact grant is appended.
    """

    from server.common import qmt_edge_release_receipt as ledger

    target = ledger._build_sha(expected_build_sha)
    attempt = ledger._deployment_attempt_id(deployment_attempt_id)
    at = (now or datetime.now()).replace(microsecond=0)
    wrote = False
    with runtime_engine.connect() as runtime:
        target_seal = (
            ledger._validate_qmt_edge_release_activation_trigger_seal(
                runtime, expected_build_sha=target
            )
        )
        _assert_recovery_database_identity(runtime, target_seal)
    with recovery.release_control_connection(engine) as connection:
        _attest_activation_grant_connection(connection)
        ready, detail = check_qmt_edge_release_activation(
            connection,
            expected_build_sha=target,
            expected_deployment_attempt_id=attempt,
            activation_seal=target_seal,
        )
        if ready:
            hold = detail["hold"]
            grant = detail["grant"]
            return {
                "mode": "repair-activation",
                "status": "READY",
                "build_sha": target,
                "deployment_attempt_id": hold["deployment_attempt_id"],
                "activation_granted": True,
                "reason_code": "",
                "request_run_uid": hold["request_run_uid"],
                "hold_run_uid": hold["hold_run_uid"],
                "grant_run_uid": grant["grant_run_uid"],
                "database_writes": False,
            }

        latest = recovery.latest_hold(connection)
        target_hold: dict[str, Any] | None = None
        if latest is None:
            if recovery.has_protected_context(connection):
                raise RuntimeError(
                    "RECOVERY_BLOCKED: protected history has no latest hold"
                )
            request = ledger.build_qmt_edge_release_request(
                build_sha=target, requested_at=at
            )
            target_hold = ledger.build_qmt_edge_release_quiescence_hold(
                build_sha=target,
                deployment_attempt_id=attempt,
                requested_at=at,
            )
            ledger.insert_qmt_edge_release_request(connection, request)
            ledger.insert_qmt_edge_release_quiescence_hold(
                connection, target_hold
            )
            wrote = True
        elif latest["build_sha"] == target:
            context = recovery.load_context(connection, latest)
            if context is None and recovery.has_protected_context(connection):
                raise RuntimeError(
                    "RECOVERY_BLOCKED: target hold has no protected context"
                )
            target_hold = latest
        else:
            predecessor_context = recovery.load_context(connection, latest)
            if predecessor_context is None:
                raise RuntimeError(
                    "RECOVERY_BLOCKED: predecessor context is missing"
                )
            terminal = _release_terminal(
                connection, latest, predecessor_context
            )
            if terminal is None:
                raise RuntimeError(
                    "RECOVERY_BLOCKED: predecessor activation is pending"
                )
            if terminal[0] != "grant":
                raise RuntimeError(
                    "RECOVERY_BLOCKED: predecessor was aborted"
                )
            chain = recovery.load_context_chain(connection, latest)
            if target in {
                predecessor_hold["build_sha"]
                for predecessor_hold, _context in chain
            }:
                raise RuntimeError(
                    "RECOVERY_BLOCKED: target already appears in protected history"
                )
            original = _forward_original(predecessor_context)
            target_hold = ledger.build_qmt_edge_release_quiescence_hold(
                build_sha=target,
                deployment_attempt_id=attempt,
                requested_at=at,
            )
            context = recovery.build_granted_supersession_context(
                hold=target_hold,
                predecessor_hold=latest,
                predecessor_context=predecessor_context,
                predecessor_grant=terminal[1],
                predecessor_seal_hash=original["seal_hash"],
                superseded_at=at,
            )
            request = ledger.build_qmt_edge_release_request(
                build_sha=target, requested_at=at
            )
            ledger.insert_qmt_edge_release_quiescence_hold(
                connection, target_hold
            )
            recovery.insert_granted_supersession_context(
                connection, context
            )
            ledger.insert_qmt_edge_release_request(connection, request)
            wrote = True

        if target_hold is None:
            raise RuntimeError("RECOVERY_BLOCKED: target hold is unavailable")
        _require_existing_release_request(connection, target)
        grant = ledger.build_qmt_edge_release_activation_grant(
            hold=target_hold, granted_at=at
        )
        ledger.insert_qmt_edge_release_activation_grant(connection, grant)
        wrote = True
        ready, detail = check_qmt_edge_release_activation(
            connection,
            expected_build_sha=target,
            expected_deployment_attempt_id=target_hold["deployment_attempt_id"],
            activation_seal=target_seal,
        )
        if not ready or detail.get("status") != "READY":
            raise RuntimeError(
                "RECOVERY_BLOCKED: repaired activation did not read back"
            )
    final_hold = detail["hold"]
    final_grant = detail["grant"]
    return {
        "mode": "repair-activation",
        "status": "READY",
        "build_sha": target,
        "deployment_attempt_id": final_hold["deployment_attempt_id"],
        "activation_granted": True,
        "reason_code": "",
        "request_run_uid": final_hold["request_run_uid"],
        "hold_run_uid": final_hold["hold_run_uid"],
        "grant_run_uid": final_grant["grant_run_uid"],
        "database_writes": wrote,
    }


def _require_existing_release_request(
    connection: Any, expected_build_sha: str
) -> dict[str, Any]:
    """Return the exact request already bound to the selected target hold."""

    request = load_existing_qmt_edge_release_request(
        connection, expected_build_sha=expected_build_sha
    )
    if request is None:
        raise RuntimeError("RECOVERY_BLOCKED: target release request is missing")
    return request


def append_recoverable_release_request(
    engine: Any, runtime_engine: Any, *, expected_build_sha: str,
    prior_build_sha: str, deployment_attempt_id: str,
    prior_linux_build_sha: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Pin a live prior writer from the trusted candidate before stopping it.

    A native data bootstrap receipt is data readiness, not runtime handoff
    authority. The prior activation terminal, sealed schema, unique fresh
    process identity and exact stopped receipt retain the writer boundary.
    """
    from server.common import qmt_edge_release_receipt as ledger

    target_build_sha = ledger._build_sha(expected_build_sha)
    prior_build_sha = ledger._build_sha(prior_build_sha)
    finalized_linux_sha = (
        ledger._build_sha(prior_linux_build_sha) if prior_linux_build_sha is not None else None
    )
    prior_identity = ({
        "prior_build_sha": prior_build_sha,
        "prior_linux_build_sha": finalized_linux_sha,
    } if finalized_linux_sha is not None else {})
    if target_build_sha == prior_build_sha:
        raise RuntimeError("RECOVERY_BLOCKED: handoff target equals prior")
    at = (now or datetime.now()).replace(microsecond=0)
    with recovery.release_control_connection(engine) as connection:
        _attest_activation_grant_connection(connection)
        hold = ledger.build_qmt_edge_release_quiescence_hold(
            build_sha=target_build_sha, deployment_attempt_id=deployment_attempt_id,
            requested_at=at,
        )
        # Replay must reuse the exact frozen context, never a later heartbeat.
        previous_context = recovery._row(connection, recovery.context_uid(deployment_attempt_id))
        if previous_context is not None:
            current_hold = recovery.latest_hold(connection)
            if current_hold is None or current_hold["deployment_attempt_id"] != deployment_attempt_id:
                raise RuntimeError("RECOVERY_BLOCKED: replayed handoff is not latest")
            context = recovery.load_context(connection, current_hold)
            if (context is None or context["schema"] != recovery.CONTEXT_SCHEMA
                    or context["build_sha"] != target_build_sha):
                raise RuntimeError("RECOVERY_BLOCKED: replayed handoff identity differs")
            actual_prior = context["prior_build_sha"]
            if actual_prior != prior_build_sha:
                if finalized_linux_sha is None:
                    raise RuntimeError("RECOVERY_BLOCKED: replayed handoff identity differs")
                _attest_frozen_handoff_prior(
                    connection, runtime_engine, finalized_windows_sha=prior_build_sha,
                    finalized_linux_sha=finalized_linux_sha, actual_windows_sha=actual_prior,
                    controller_build_sha=target_build_sha,
                )
            if finalized_linux_sha is not None:
                prior_identity["handoff_prior_build_sha"] = actual_prior
            return {**prior_identity, "mode": "request-recoverable-quiescence", "status": "idempotent",
                    "context": context, "activation_granted": False, "database_writes": False}
        previous_hold = recovery.latest_hold(connection)
        previous_context = recovery.load_context(connection, previous_hold) if previous_hold else None
        terminal = _release_terminal(connection, previous_hold, previous_context) if previous_hold else None
        if terminal is None:
            raise RuntimeError("RECOVERY_BLOCKED: prior code activation terminal unavailable")
        original = _forward_original(previous_context) if previous_context is not None else None
        if terminal[0] == "grant":
            actual_prior = previous_hold["build_sha"]
        elif original is not None:
            actual_prior = original["build_sha"]
        else:
            raise RuntimeError("RECOVERY_BLOCKED: prior abort identity or schema differs")
        if actual_prior == target_build_sha:
            raise RuntimeError("RECOVERY_BLOCKED: handoff target equals prior")
        if actual_prior != prior_build_sha and (finalized_linux_sha is None or original is None):
            reason = (
                "prior code activation identity differs" if terminal[0] == "grant"
                else "prior abort identity or schema differs"
            )
            raise RuntimeError(f"RECOVERY_BLOCKED: {reason}")
        if actual_prior == prior_build_sha:
            seal = _attest_forward_prior_database(connection, runtime_engine, prior_build_sha=prior_build_sha)
        with runtime_engine.connect() as runtime:
            if actual_prior != prior_build_sha:
                component = _attest_granted_prior_component(
                    runtime, finalized_windows_sha=prior_build_sha,
                    finalized_linux_sha=finalized_linux_sha, actual_windows_sha=actual_prior,
                    controller_build_sha=target_build_sha,
                )
                _assert_split_prior_git_ancestry(actual_prior, target_build_sha)
                seal = _attest_split_prior_database(
                    connection, runtime, actual_windows_sha=actual_prior,
                    controller_build_sha=target_build_sha, component=component,
                )
            seal_hash = recovery.seal_identity_hash(seal)
            if terminal[0] == "abort" and original["seal_hash"] != seal_hash:
                raise RuntimeError("RECOVERY_BLOCKED: prior abort identity or schema differs")
            identity_ok, identity = check_qmt_windows_edge_identity(
                runtime, expected_build_sha=actual_prior,
            )
            if not identity_ok:
                raise RuntimeError("RECOVERY_BLOCKED: fresh prior Windows writer identity unavailable")
            prior = identity["current"]
            if actual_prior != prior_build_sha and prior["host_name"] != original["host_name"]:
                raise RuntimeError("RECOVERY_BLOCKED: registered prior Windows host differs")
        context = recovery.build_context(
            hold=hold, prior_build_sha=prior["build_sha"],
            prior_host_name=prior["host_name"], prior_pid=prior["pid"],
            prior_instance_id=prior["instance_id"],
            prior_seal_hash=seal_hash, captured_at=at,
        )
        ledger.insert_qmt_edge_release_quiescence_hold(connection, hold)
        recovery.insert_context(connection, context)
        request = ledger.load_existing_qmt_edge_release_request(connection, expected_build_sha=target_build_sha)
        if request is None:
            ledger.insert_qmt_edge_release_request(connection, ledger.build_qmt_edge_release_request(
                build_sha=target_build_sha, requested_at=at,
            ))
    if finalized_linux_sha is not None:
        prior_identity["handoff_prior_build_sha"] = actual_prior
    return {**prior_identity, "mode": "request-recoverable-quiescence", "status": "inserted",
            "context": context, "activation_granted": False, "database_writes": True}


def _release_terminal(
    connection: Any, hold: dict[str, Any], context: dict[str, Any] | None,
) -> tuple[str, dict[str, Any]] | None:
    """Classify one exact terminal; malformed or unknown rows never look absent."""
    from server.common import qmt_edge_release_receipt as ledger

    row = recovery._row(
        connection,
        ledger.qmt_edge_release_activation_run_uid(hold["deployment_attempt_id"]),
    )
    if row is None:
        return None
    expected_task_id = ledger._reference_task_id(connection)
    try:
        grant = ledger._validated_release_activation_row(
            row, expected_hold=hold, expected_task_id=expected_task_id,
        )
    except ledger.QmtEdgeReleaseReceiptError as grant_error:
        if context is not None:
            abort = recovery.load_abort(
                connection, context, expected_task_id=expected_task_id,
            )
            if abort is not None:
                return "abort", abort
        raise RuntimeError("RECOVERY_BLOCKED: release terminal is unknown or malformed") from grant_error
    return "grant", grant


def _forward_original(context: dict[str, Any]) -> dict[str, Any]:
    if context.get("schema") == recovery.CONTEXT_SCHEMA:
        return {
            "build_sha": context["prior_build_sha"],
            "host_name": context["prior_host_name"],
            "pid": context["prior_pid"],
            "instance_id": context["prior_instance_id"],
            "seal_hash": context["prior_seal_hash"],
        }
    if context.get("schema") in {
        recovery.FORWARD_CONTEXT_SCHEMA,
        recovery.GRANTED_SUPERSESSION_SCHEMA,
    }:
        return {
            "build_sha": context["original_prior_build_sha"],
            "host_name": context["original_prior_host_name"],
            "pid": context["original_prior_pid"],
            "instance_id": context["original_prior_instance_id"],
            "seal_hash": context["original_prior_seal_hash"],
        }
    raise RuntimeError("RECOVERY_BLOCKED: recovery context schema differs")


def _protected_prior_build_shas(
    connection: Any,
    hold: dict[str, Any],
    *,
    include_superseded: bool,
    expected_task_id: int | None = None,
) -> tuple[str, ...]:
    """Return valid read-only starting builds for the protected transition.

    A failed coordinated handoff may have advanced the Windows checkout to an
    intermediate granted candidate before the next release starts.  That
    candidate is still a valid read-only starting point for the newest
    protected target, but it is never a writer: the latest hold fences every
    superseded build and the target still requires its own exact grant.  A
    plain forward-only chain retains its stricter original-build-only rule.
    """
    from server.common import qmt_edge_release_receipt as ledger

    result: list[str] = []
    for _, context in recovery.load_context_chain(
        connection,
        hold,
        expected_task_id=expected_task_id,
    ):
        if context.get("schema") == recovery.CONTEXT_SCHEMA:
            value = context.get("prior_build_sha")
        elif include_superseded:
            value = context.get("supersedes_build_sha")
        else:
            continue
        candidate = ledger._build_sha(value)
        if candidate not in result:
            result.append(candidate)
    if not result:
        raise RuntimeError("RECOVERY_BLOCKED: protected prior lineage is empty")
    return tuple(result)


def _attest_forward_prior_database(
    connection: Any, runtime_engine: Any, *, prior_build_sha: str,
) -> dict[str, Any]:
    _require_activation_grant_root()
    # A changed trigger contract must be interpreted by its own retained code.
    # The child runs actual C; this process keeps its actual candidate identity.
    seal = _read_retained_contract_seal(prior_build_sha)
    _assert_recovery_database_identity(connection, seal)
    return seal


def _attest_granted_prior_component(
    runtime_connection: Any, *, finalized_windows_sha: str,
    finalized_linux_sha: str, actual_windows_sha: str,
    controller_build_sha: str,
) -> dict[str, Any]:
    from server.common.component_release_attestation import load_component_attestation

    finalized = load_component_attestation(runtime_connection, finalized_linux_sha)
    actual = load_component_attestation(runtime_connection, actual_windows_sha)
    controller = load_component_attestation(runtime_connection, controller_build_sha)
    # The granted Windows upgrade is the actual prior; a coordinated successor
    # may advance its contract after the existing seal, ancestry and writer checks.
    if (
        finalized["linux_build_sha"] != finalized_linux_sha
        or finalized["windows_build_sha"] != finalized_windows_sha
        or any(
            component["scope"] != "COORDINATED"
            or component["parent_linux_build_sha"] != finalized_linux_sha
            or any(component[key] != sha for key in (
                "linux_build_sha", "windows_build_sha", "contract_build_sha",
            ))
            for component, sha in ((actual, actual_windows_sha), (controller, controller_build_sha))
        )
    ):
        raise RuntimeError("RECOVERY_BLOCKED: granted prior component lineage or contract differs")
    return actual


def _attest_split_prior_database(
    connection: Any, runtime_connection: Any, *, actual_windows_sha: str,
    controller_build_sha: str, component: dict[str, Any],
) -> dict[str, Any]:
    from server.engine.strategy_governance import _validate_trigger_contract_metadata

    _require_activation_grant_root()
    if os.environ.get("PROBIGA_DEPLOYMENT_MODE", "").strip().lower() == "production" and (
        os.environ.get("PROBIGA_BUILD_COMMIT_SHA", "").strip().lower() != controller_build_sha
    ):
        raise RuntimeError("RECOVERY_BLOCKED: handoff controller build differs")
    # Attest the predecessor's physical seal without claiming its code is the
    # currently executing controller. The signed manifest binds that predecessor.
    seal = _validate_trigger_contract_metadata(
        runtime_connection, build_sha=actual_windows_sha,
        runtime_build_sha=controller_build_sha,
        component_manifest_sha256=component["manifest_sha256"],
    )
    _assert_recovery_database_identity(connection, seal)
    return seal


def _assert_split_prior_git_ancestry(actual_windows_sha: str, target_build_sha: str) -> None:
    production = os.environ.get("PROBIGA_DEPLOYMENT_MODE", "").strip().lower() == "production"
    git = "git"
    env = {
        "PATH": "/usr/sbin:/usr/bin:/sbin:/bin",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_ATTR_NOSYSTEM": "1",
        "GIT_OPTIONAL_LOCKS": "0",
        "GIT_TERMINAL_PROMPT": "0",
    }
    if production:
        expected_root = Path("/opt/ProBigA-releases") / target_build_sha
        if ROOT != expected_root or os.environ.get("PROBIGA_CODE_ROOT") != str(expected_root):
            raise RuntimeError("RECOVERY_BLOCKED: handoff Git root differs from controller")
        _retained_root_path(ROOT, directory=True)
        git = "/usr/bin/git"
    else:
        env.update({key: os.environ[key] for key in ("PATH", "SYSTEMROOT", "WINDIR", "PATHEXT") if key in os.environ})
    try:
        result = subprocess.run(
            [git, "--no-replace-objects", "-c", f"core.hooksPath={os.devnull}",
             "-c", "core.fsmonitor=false", "merge-base", "--is-ancestor",
             actual_windows_sha, target_build_sha],
            cwd=ROOT, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, timeout=10, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError("RECOVERY_BLOCKED: handoff Git ancestry unavailable") from exc
    if result.returncode == 1:
        raise RuntimeError("RECOVERY_BLOCKED: target is not a descendant of the granted Windows prior")
    if result.returncode != 0:
        raise RuntimeError("RECOVERY_BLOCKED: handoff Git ancestry unavailable")


def _attest_frozen_handoff_prior(
    connection: Any, runtime_engine: Any, *, finalized_windows_sha: str,
    finalized_linux_sha: str | None, actual_windows_sha: str,
    controller_build_sha: str,
) -> None:
    if actual_windows_sha != finalized_windows_sha and finalized_linux_sha is None:
        raise RuntimeError("RECOVERY_BLOCKED: original prior build differs")
    seal = _attest_forward_prior_database(
        connection, runtime_engine, prior_build_sha=finalized_windows_sha,
    )
    if actual_windows_sha != finalized_windows_sha:
        # A pending handoff already fenced the actual prior. A later schema
        # seal can retain only the finalized contract, so do not re-attest the
        # stopped process or require its earlier schema entry to still exist.
        with runtime_engine.connect() as runtime:
            _assert_recovery_database_identity(runtime, seal)
            _attest_granted_prior_component(
                runtime, finalized_windows_sha=finalized_windows_sha,
                finalized_linux_sha=finalized_linux_sha, actual_windows_sha=actual_windows_sha,
                controller_build_sha=controller_build_sha,
            )


def _retained_root_path(path: Path, *, directory: bool = False) -> None:
    for parent in reversed(path.parents):
        info = parent.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
            raise RuntimeError("retained contract parent is unsafe")
    info = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    if not kind(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
        raise RuntimeError("retained contract artifact is unsafe")
    if not directory and info.st_nlink != 1:
        raise RuntimeError("retained contract artifact has multiple links")


def _retained_contract_runtime(build_sha: str) -> tuple[Path, Path, dict[str, str]]:
    """Validate the fixed retained checkout and interpreter before execution."""
    from server.common.release_manifest import load_release_manifest

    if re.fullmatch(r"[0-9a-f]{40}", build_sha) is None or build_sha == "0" * 40:
        raise RuntimeError("retained contract build is invalid")
    code = Path("/opt/ProBigA-releases") / build_sha
    venv_root = Path("/var/lib/probiga/release-venvs")
    venv = venv_root / build_sha
    _retained_root_path(code, directory=True)
    _retained_root_path(venv_root, directory=True)
    link = venv.lstat()
    resolved = venv.resolve(strict=True)
    if (not stat.S_ISLNK(link.st_mode) or link.st_uid != 0
            or resolved.parent != venv_root or not resolved.name.startswith(f"build-{build_sha}-")):
        raise RuntimeError("retained contract interpreter link differs")
    _retained_root_path(resolved, directory=True)
    for root in (code, resolved):
        for parent, directories, files in os.walk(root, followlinks=False):
            for name in (*directories, *files):
                item = Path(parent) / name
                if item.is_symlink():
                    if root == code or item.lstat().st_uid != 0:
                        raise RuntimeError("retained contract symlink differs")
                    target = item.resolve(strict=True)
                    _retained_root_path(target, directory=target.is_dir())
                else:
                    _retained_root_path(item, directory=item.is_dir())
    env = {"PATH": "/usr/sbin:/usr/bin:/sbin:/bin", "LANG": "C.UTF-8",
           "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null",
           "GIT_OPTIONAL_LOCKS": "0", "PYTHONDONTWRITEBYTECODE": "1",
           "PYTHONSAFEPATH": "1", "PROBIGA_DEPLOYMENT_MODE": "production",
           "PROBIGA_BUILD_COMMIT_SHA": build_sha, "PROBIGA_EXPECTED_GIT_SHA": build_sha,
           "PROBIGA_CODE_ROOT": str(code),
           "PROBIGA_COMPONENT_RELEASE_PATH": f"/var/lib/probiga/release-artifacts/{build_sha}/component-release.json"}
    git = ["/usr/bin/git", "-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false",
           "-c", "core.attributesFile=/dev/null", "-C", str(code)]

    def inspect(*args: str) -> str:
        result = subprocess.run(git + list(args), env=env, stdin=subprocess.DEVNULL,
                                capture_output=True, timeout=60, check=True)
        return result.stdout.decode("utf-8", errors="strict").strip()

    if inspect("rev-parse", "HEAD") != build_sha:
        raise RuntimeError("retained contract checkout identity differs")
    tree = inspect("rev-parse", f"{build_sha}^{{tree}}")
    if re.fullmatch(r"[0-9a-f]{40,64}", tree) is None:
        raise RuntimeError("retained contract tree identity differs")
    inspect("diff", "--no-ext-diff", "--no-textconv", "--cached", "--quiet")
    inspect("diff", "--no-ext-diff", "--no-textconv", "--ignore-cr-at-eol", "--quiet")
    if inspect("ls-files", "--others", "--exclude-standard", "-z") != "probiga.release.json\x00":
        raise RuntimeError("retained contract untracked content differs")
    manifest = load_release_manifest(code)
    tree_digest = hashlib.sha256(json.dumps({"kind": "git-tree", "tree": tree}, separators=(",", ":")).encode()).hexdigest()
    if manifest["release_id"] != build_sha or manifest["source_tree_hash"] != tree_digest:
        raise RuntimeError("retained contract manifest identity differs")
    for name, expected in ((".probiga.gitsha", build_sha), (".release-tree.sha256", tree_digest)):
        if (resolved / name).read_text(encoding="utf-8").strip() != expected:
            raise RuntimeError("retained contract interpreter artifact differs")
    env["PROBIGA_RELEASE_TREE_SHA256"] = tree_digest
    python = resolved / "bin/python"
    if not os.access(python, os.X_OK):
        raise RuntimeError("retained contract interpreter is unavailable")
    return code, python, env


_RETAINED_SEAL_READER = """
import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from server.common.release_manifest import verify_runtime_release_manifest
from server.engine.strategy_governance import validate_privileged_trigger_migration_seal
from tools.run_qmt_windows_edge_release_bootstrap import _create_recovery_runtime_engine
if verify_runtime_release_manifest(Path(sys.argv[1]))['verified'] is not True:
    raise RuntimeError('retained release manifest differs')
engine = _create_recovery_runtime_engine()
try:
    with engine.connect() as connection:
        seal = validate_privileged_trigger_migration_seal(connection, expected_build_sha=sys.argv[2])
    fields = ('attested_build_sha', 'trigger_inventory_server_uuid',
              'trigger_inventory_seal_database', 'trigger_inventory_contract_hash',
              'trigger_inventory_table_comment')
    print(json.dumps({key: seal[key] for key in fields}, sort_keys=True, separators=(',', ':')))
finally:
    engine.dispose()
"""


def _read_retained_contract_seal(build_sha: str) -> dict[str, Any]:
    _require_activation_grant_root()
    try:
        code, python, env = _retained_contract_runtime(build_sha)
        # Isolated -B imports of strategy_governance on cold page cache can take ~90s under load.
        result = subprocess.run([str(python), "-I", "-B", "-", str(code), build_sha],
                                input=_RETAINED_SEAL_READER, text=True, encoding="utf-8",
                                env=env, cwd=code, capture_output=True, timeout=300, check=True)
        if len(result.stdout.encode("utf-8")) > 16384:
            raise ValueError("oversized seal")
        seal = json.loads(result.stdout)
        if (not isinstance(seal, dict) or set(seal) != {
                "attested_build_sha", "trigger_inventory_server_uuid", "trigger_inventory_seal_database",
                "trigger_inventory_contract_hash", "trigger_inventory_table_comment"}
                or any(not isinstance(value, str) or not value for value in seal.values())
                or seal["attested_build_sha"] != build_sha
                or seal["trigger_inventory_seal_database"] != "probiga"
                or re.fullmatch(r"[0-9a-f]{64}", seal["trigger_inventory_contract_hash"]) is None
                or re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", seal["trigger_inventory_server_uuid"]) is None):
            raise ValueError("seal identity differs")
        recovery.seal_identity_hash(seal)
        return seal
    except Exception:
        # The child may contain database-driver diagnostics. Never echo them.
        raise RuntimeError("RECOVERY_BLOCKED: retained contract attestation failed") from None


def append_forward_release_request(
    engine: Any, runtime_engine: Any, *, expected_build_sha: str,
    prior_build_sha: str, deployment_attempt_id: str,
    prior_linux_build_sha: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Supersede or renew the latest pending target without reviving a writer."""
    from server.common import qmt_edge_release_receipt as ledger

    target = ledger._build_sha(expected_build_sha)
    prior = ledger._build_sha(prior_build_sha)
    finalized_linux_sha = (
        ledger._build_sha(prior_linux_build_sha) if prior_linux_build_sha is not None else None
    )
    attempt = ledger._deployment_attempt_id(deployment_attempt_id)
    if target == prior:
        raise RuntimeError("RECOVERY_BLOCKED: forward target equals original prior")
    base = {
        "mode": "request-forward-quiescence", "build_sha": target,
        "prior_build_sha": prior, "deployment_attempt_id": attempt,
        "activation_granted": False,
    }
    if finalized_linux_sha is not None:
        base["prior_linux_build_sha"] = finalized_linux_sha
    at = (now or datetime.now()).replace(microsecond=0)
    with recovery.release_control_connection(engine) as connection:
        _attest_activation_grant_connection(connection)
        latest = recovery.latest_hold(connection)
        if latest is None:
            return {**base, "status": "not_applicable", "context": None,
                    "database_writes": False}
        context = recovery.load_context(connection, latest)
        if context is None:
            if recovery.has_protected_context(connection):
                raise RuntimeError("RECOVERY_BLOCKED: legacy intent after protected handoff")
            _release_terminal(connection, latest, None)
            return {**base, "status": "not_applicable", "context": None,
                    "database_writes": False}

        assert context is not None
        chain = recovery.load_context_chain(connection, latest)
        terminal = _release_terminal(connection, latest, context)
        if terminal is not None:
            return {**base, "status": "not_applicable", "context": None,
                    "database_writes": False}
        # No superseded target may have acquired a terminal after the chain was
        # appended. Such a row cannot authorize writes, but it makes history
        # inconsistent and blocks further transitions.
        for old_hold, old_context in chain:
            if old_hold["hold_run_uid"] == latest["hold_run_uid"]:
                continue
            if _release_terminal(connection, old_hold, old_context) is not None:
                raise RuntimeError("RECOVERY_BLOCKED: superseded hold has a terminal")
        original = _forward_original(chain[-1][1])
        actual_prior = original["build_sha"]
        if actual_prior == target:
            raise RuntimeError("RECOVERY_BLOCKED: forward target equals original prior")
        if actual_prior != prior and finalized_linux_sha is None:
            raise RuntimeError("RECOVERY_BLOCKED: original prior build differs")
        if finalized_linux_sha is not None:
            base["handoff_prior_build_sha"] = actual_prior

        if latest["deployment_attempt_id"] == attempt:
            if latest["build_sha"] != target or context.get("schema") != recovery.FORWARD_CONTEXT_SCHEMA:
                raise RuntimeError("RECOVERY_BLOCKED: replayed forward identity differs")
            _attest_frozen_handoff_prior(
                connection, runtime_engine, finalized_windows_sha=prior,
                finalized_linux_sha=finalized_linux_sha, actual_windows_sha=actual_prior,
                controller_build_sha=target,
            )
            return {**base, "status": "idempotent",
                    "hold_run_uid": latest["hold_run_uid"],
                    "hold_hash": latest["hold_hash"], "context": context,
                    "database_writes": False}

        if (
            recovery._row(connection, recovery.context_uid(attempt)) is not None
            or recovery._row(connection, ledger.qmt_edge_release_quiescence_run_uid(attempt)) is not None
        ):
            raise RuntimeError("RECOVERY_BLOCKED: forward attempt was already used")
        protected_builds = {old_hold["build_sha"] for old_hold, _ in chain}
        protected_attempts = {old_hold["deployment_attempt_id"] for old_hold, _ in chain}
        # The root broker uses a unique attempt on every invocation. A retry
        # of the globally latest pending target must keep the frozen prior
        # lineage, not recapture a stopped edge or revive an older candidate.
        # Only this latest build may repeat; full chain validation above also
        # rejects non-consecutive repetitions in every reader.
        if (
            target in protected_builds and target != latest["build_sha"]
        ) or attempt in protected_attempts:
            raise RuntimeError("RECOVERY_BLOCKED: forward supersession repeats protected history")

        _attest_frozen_handoff_prior(
            connection, runtime_engine, finalized_windows_sha=prior,
            finalized_linux_sha=finalized_linux_sha, actual_windows_sha=actual_prior,
            controller_build_sha=target,
        )
        if actual_prior != prior:
            _assert_split_prior_git_ancestry(actual_prior, target)
        hold = ledger.build_qmt_edge_release_quiescence_hold(
            build_sha=target, deployment_attempt_id=attempt, requested_at=at,
        )
        forward = recovery.build_forward_context(
            hold=hold, superseded_hold=latest, superseded_context=context,
            superseded_at=at,
        )
        hold_result = ledger.insert_qmt_edge_release_quiescence_hold(connection, hold)
        recovery.insert_forward_context(connection, forward)
        request = ledger.load_existing_qmt_edge_release_request(
            connection, expected_build_sha=target,
        )
        if request is None:
            ledger.insert_qmt_edge_release_request(
                connection,
                ledger.build_qmt_edge_release_request(build_sha=target, requested_at=at),
            )
    return {
        **base, "status": "inserted",
        "hold_run_uid": hold_result["hold_run_uid"],
        "hold_hash": hold_result["hold_hash"], "context": forward,
        "database_writes": True,
    }


def append_precutover_abort(
    engine: Any, runtime_engine: Any, *, expected_build_sha: str,
    target_build_sha: str, deployment_attempt_id: str,
    prior_build_sha: str | None = None, prior_linux_build_sha: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Broker calls only after unchanged-schema, pre-cutover rollback proof."""
    from server.common import qmt_edge_release_receipt as ledger

    if (prior_build_sha is None) != (prior_linux_build_sha is None):
        raise RuntimeError("RECOVERY_BLOCKED: both finalized prior builds are required for abort")
    if prior_linux_build_sha is not None:
        prior_build_sha = ledger._build_sha(prior_build_sha)
        prior_linux_build_sha = ledger._build_sha(prior_linux_build_sha)
        expected_build_sha = ledger._build_sha(expected_build_sha)
        target_build_sha = ledger._build_sha(target_build_sha)
        if expected_build_sha != target_build_sha:
            raise RuntimeError("RECOVERY_BLOCKED: abort controller differs from target")
    with recovery.release_control_connection(engine) as connection:
        _attest_activation_grant_connection(connection)
        if recovery._row(connection, ledger.qmt_edge_release_quiescence_run_uid(deployment_attempt_id)) is None:
            return {"mode": "abort-precutover", "status": "not_required",
                    "build_sha": target_build_sha, "deployment_attempt_id": deployment_attempt_id,
                    "database_writes": False}
        latest = recovery.latest_hold(connection)
        if latest is None or latest["build_sha"] != target_build_sha:
            raise RuntimeError("RECOVERY_BLOCKED: latest target differs")
        actual_prior = expected_build_sha
        if prior_linux_build_sha is None:
            with runtime_engine.connect() as runtime:
                seal = ledger._validate_qmt_edge_release_activation_trigger_seal(
                    runtime, expected_build_sha=actual_prior,
                )
            _assert_recovery_database_identity(connection, seal)
        else:
            if latest["deployment_attempt_id"] != deployment_attempt_id:
                raise RuntimeError("RECOVERY_BLOCKED: abort attempt is not globally latest")
            context = recovery.load_context(connection, latest)
            if context is None or context["schema"] != recovery.CONTEXT_SCHEMA:
                raise RuntimeError("RECOVERY_BLOCKED: abort requires a recoverable handoff context")
            actual_prior = context["prior_build_sha"]
            if actual_prior == prior_build_sha:
                seal = _attest_forward_prior_database(
                    connection, runtime_engine, prior_build_sha=actual_prior,
                )
            else:
                with runtime_engine.connect() as runtime:
                    component = _attest_granted_prior_component(
                        runtime, finalized_windows_sha=prior_build_sha,
                        finalized_linux_sha=prior_linux_build_sha, actual_windows_sha=actual_prior,
                        controller_build_sha=expected_build_sha,
                    )
                    seal = _attest_split_prior_database(
                        connection, runtime, actual_windows_sha=actual_prior,
                        controller_build_sha=expected_build_sha, component=component,
                    )
        result = recovery.insert_abort(
            connection, expected_attempt=deployment_attempt_id,
            prior_build_sha=actual_prior,
            prior_seal_hash=recovery.seal_identity_hash(seal),
            now=(now or datetime.now()).replace(microsecond=0),
        )
    return {"mode": "abort-precutover", **result, "database_writes": True}


def select_update_target(engine: Any, *, expected_build_sha: str) -> dict[str, Any]:
    """Select the protected release intent, never the moving Git branch tip."""
    from server.common import qmt_edge_release_receipt as ledger

    expected_build_sha = ledger._build_sha(expected_build_sha)
    base = {
        "mode": "select-update-target",
        "build_sha": expected_build_sha,
        "prior_build_shas": [],
        "database_writes": False,
        "writer_authorized": False,
    }
    with engine.connect() as connection:
        hold = recovery.latest_hold(connection)
        if hold is None:
            return {**base, "status": "NO_REQUEST", "target_build_sha": None}
        context = recovery.load_context(connection, hold)
        target = hold["build_sha"]
        if context is None:
            if recovery.has_protected_context(connection):
                raise RuntimeError("RECOVERY_BLOCKED: legacy intent after protected handoff")
        else:
            original = _forward_original(context)
            if original["host_name"] != gethostname():
                raise RuntimeError("RECOVERY_BLOCKED: registered prior Windows host differs")
            prior_build_shas = _protected_prior_build_shas(
                connection,
                hold,
                include_superseded=(
                    context["schema"] == recovery.GRANTED_SUPERSESSION_SCHEMA
                ),
                expected_task_id=ledger._reference_task_id(connection),
            )
            base["prior_build_shas"] = list(prior_build_shas)
            if context["schema"] == recovery.FORWARD_CONTEXT_SCHEMA:
                terminal = _release_terminal(connection, hold, context)
                if terminal is not None and terminal[0] != "grant":
                    raise RuntimeError("RECOVERY_BLOCKED: forward terminal differs")
            elif recovery.load_abort(connection, context) is not None:
                target = original["build_sha"]
            if expected_build_sha not in (*prior_build_shas, target):
                raise RuntimeError("RECOVERY_BLOCKED: checkout outside protected handoff")
        result = {**base, "status": "SELECTED", "target_build_sha": target}
        if context is not None:
            if context["schema"] == recovery.FORWARD_CONTEXT_SCHEMA:
                result.update(
                    {"handoff_kind": recovery.FORWARD_SCOPE, "context": context}
                )
            elif context["schema"] == recovery.GRANTED_SUPERSESSION_SCHEMA:
                result.update(
                    {
                        "handoff_kind": recovery.GRANTED_SUPERSESSION_SCOPE,
                        "context": context,
                    }
                )
        return result


def read_release_transition(
    engine: Any, *, expected_build_sha: str, target_build_sha: str,
) -> dict[str, Any]:
    """Read-only switch hint; READY_TO_SWITCH never grants database writes.

    Full target seal/activation is still mandatory AFTER switching to target
    code. This lets schema-contract changes be interpreted by the target code
    without overwriting the old checkout during the uncommitted hold window.
    """
    from server.common import qmt_edge_release_receipt as ledger

    expected_build_sha = ledger._build_sha(expected_build_sha)
    target_build_sha = ledger._build_sha(target_build_sha)
    base = {
        "mode": "check-transition",
        "build_sha": expected_build_sha,
        "target_build_sha": target_build_sha,
        "prior_build_shas": [],
        "database_writes": False,
        "writer_authorized": False,
    }
    with engine.connect() as connection:
        hold = recovery.latest_hold(connection)
        if hold is None:
            return {**base, "status": "NO_REQUEST", "context": None}
        context = recovery.load_context(connection, hold)
        if context is None:
            if recovery.has_protected_context(connection):
                return {**base, "status": "RECOVERY_BLOCKED_LEGACY", "context": None}
            if hold["build_sha"] != target_build_sha:
                return {**base, "status": "NO_REQUEST", "context": None}
            terminal = recovery._row(connection, ledger.qmt_edge_release_activation_run_uid(
                hold["deployment_attempt_id"]
            ))
            if terminal is None:
                return {**base, "status": "LEGACY_PENDING", "context": None}
            ledger._validated_release_activation_row(
                terminal, expected_hold=hold,
                expected_task_id=ledger._reference_task_id(connection),
            )
            return {**base, "status": "LEGACY_READY_TO_SWITCH", "context": None}
        original = _forward_original(context)
        if original["host_name"] != gethostname():
            raise RuntimeError("RECOVERY_BLOCKED: registered prior Windows host differs")
        prior_build_shas = _protected_prior_build_shas(
            connection,
            hold,
            include_superseded=(
                context["schema"] == recovery.GRANTED_SUPERSESSION_SCHEMA
            ),
            expected_task_id=ledger._reference_task_id(connection),
        )
        base["prior_build_shas"] = list(prior_build_shas)
        if expected_build_sha not in prior_build_shas:
            raise RuntimeError("RECOVERY_BLOCKED: prior checkout was already replaced")
        if context["schema"] == recovery.FORWARD_CONTEXT_SCHEMA:
            if hold["build_sha"] != target_build_sha:
                raise RuntimeError("RECOVERY_BLOCKED: forward target differs")
            terminal = _release_terminal(connection, hold, context)
            if terminal is None:
                return {**base, "status": "PENDING", "context": context}
            if terminal[0] != "grant":
                raise RuntimeError("RECOVERY_BLOCKED: forward terminal differs")
            return {**base, "status": "READY_TO_SWITCH", "context": context}
        abort = recovery.load_abort(connection, context)
        if abort is not None:
            seal = ledger._validate_qmt_edge_release_activation_trigger_seal(
                connection, expected_build_sha=expected_build_sha,
            )
            if recovery.seal_identity_hash(seal) != context["prior_seal_hash"]:
                raise RuntimeError("RECOVERY_BLOCKED: prior schema seal changed")
            return {**base, "status": "RESUME_PRIOR", "context": context}
        if hold["build_sha"] != target_build_sha:
            return {**base, "status": "NO_REQUEST", "context": None}
        terminal = recovery._row(connection, ledger.qmt_edge_release_activation_run_uid(
            hold["deployment_attempt_id"]
        ))
        if terminal is None:
            return {**base, "status": "PENDING", "context": context}
        ledger._validated_release_activation_row(
            terminal, expected_hold=hold,
            expected_task_id=ledger._reference_task_id(connection),
        )
        return {**base, "status": "READY_TO_SWITCH", "context": context}


def read_release_activation(
    engine: Any,
    *,
    expected_build_sha: str,
    expected_deployment_attempt_id: str | None = None,
) -> dict[str, Any]:
    try:
        with engine.connect() as connection:
            _ready, detail = check_qmt_edge_release_activation(
                connection,
                expected_build_sha=expected_build_sha,
                expected_deployment_attempt_id=expected_deployment_attempt_id,
            )
    except QmtEdgeReleaseReceiptError:
        if not (
            os.name == "nt"
            and expected_deployment_attempt_id is None
            and str(os.environ.get("PROBIGA_CO_LOCATED_WINDOWS_QMT") or "").strip() == "1"
        ):
            raise
        from server.api.scheduler_runtime import _co_located_windows_qmt_ready

        prev_root = os.environ.get("PROBIGA_CODE_ROOT")
        if not str(prev_root or "").strip():
            os.environ["PROBIGA_CODE_ROOT"] = str(ROOT)
        try:
            ok, reason = _co_located_windows_qmt_ready(
                engine, build_sha=expected_build_sha,
            )
        finally:
            if prev_root is None:
                os.environ.pop("PROBIGA_CODE_ROOT", None)
        if not ok:
            raise
        return {
            "mode": "check-activation",
            "status": "READY",
            "build_sha": str(expected_build_sha or "").strip().lower(),
            "activation_granted": True,
            "co_located_windows_qmt": True,
            "reason": reason,
            "database_writes": False,
        }
    return {
        "mode": "check-activation",
        **detail,
        "database_writes": False,
    }


def read_release_request(
    engine: Any, *, expected_build_sha: str,
) -> dict[str, Any]:
    with engine.connect() as connection:
        payload = load_qmt_edge_release_request(
            connection, expected_build_sha=expected_build_sha
        )
    return {"mode": "check-request", **payload, "database_writes": False}


def check_loaded_strategy_ready(
    *,
    expected_build_sha: str,
    bigqmt_capabilities_runner: Callable[..., dict[str, Any]] = (
        bigqmt_bridge.capabilities
    ),
    platform_name: str | None = None,
    git_head: str | None = None,
) -> dict[str, Any]:
    """Read-only proof that QMT already runs the requested exact strategy.

    This probe intentionally does not require a release receipt.  It lets the
    updater resume after a user completed an interactive QMT reload while the
    scheduler was paused, avoiding a second UI stop/reopen cycle before the
    immutable receipt can be bootstrapped.
    """

    current_platform = os.name if platform_name is None else platform_name
    if current_platform != "nt":
        raise RuntimeError("QMT strategy readiness probe is Windows-edge only")
    if os.environ.get("PROBIGA_SCHEDULER_EXECUTOR_ROLE") != QMT_WINDOWS_EDGE_ROLE:
        raise RuntimeError("QMT Windows edge executor role is not bound")
    observed_sha = str(git_head or _git_head()).strip().lower()
    expected_sha = str(expected_build_sha or "").strip().lower()
    if observed_sha != expected_sha:
        raise RuntimeError("QMT Windows edge checkout differs from requested build")
    # Transport/IPC failure is not evidence that the loaded identity differs
    # and therefore must not authorize an interactive stop/reload.  Let it
    # propagate so the CLI returns its fail-closed unavailable exit code.
    capabilities = bigqmt_capabilities_runner(timeout=60)
    try:
        strategy_release = validate_bigqmt_strategy_release(
            capabilities,
            expected_build_sha=expected_sha,
        )
    except Exception as exc:
        return {
            "mode": "check-strategy",
            "status": "NOT_READY",
            "expected_build_sha": expected_sha,
            "strategy_release": None,
            "strategy_error": str(exc)[:500],
            "database_writes": False,
            "qmt_calls": True,
        }
    return {
        "mode": "check-strategy",
        "status": "READY",
        "expected_build_sha": expected_sha,
        "strategy_release": strategy_release,
        "database_writes": False,
        "qmt_calls": True,
    }


def check_existing_release_ready(
    primary_engine: Any,
    *,
    expected_build_sha: str,
    expected_poll_seconds: int = DEFAULT_SCHEDULER_POLL_SECONDS,
    bigqmt_capabilities_runner: Callable[..., dict[str, Any]] = (
        bigqmt_bridge.capabilities
    ),
    platform_name: str | None = None,
    git_head: str | None = None,
) -> dict[str, Any]:
    """Read-only proof that this exact edge release is already healthy.

    The five-minute Windows updater calls this before stopping its scheduler or
    opening QMT.  A durable receipt alone is insufficient because the QMT model
    can be changed independently; the live model must also return the exact
    frozen build/source/artifact identity.
    """

    current_platform = os.name if platform_name is None else platform_name
    if current_platform != "nt":
        raise RuntimeError("QMT release readiness probe is Windows-edge only")
    if os.environ.get("PROBIGA_SCHEDULER_EXECUTOR_ROLE") != QMT_WINDOWS_EDGE_ROLE:
        raise RuntimeError("QMT Windows edge executor role is not bound")
    observed_sha = str(git_head or _git_head()).strip().lower()
    expected_sha = str(expected_build_sha or "").strip().lower()
    if observed_sha != expected_sha:
        raise RuntimeError("QMT Windows edge checkout differs from requested build")

    with primary_engine.connect() as connection:
        ready, receipt = check_qmt_windows_edge_release_receipt(
            connection,
            expected_build_sha=expected_sha,
            expected_poll_seconds=expected_poll_seconds,
        )
    if not ready:
        errors = [str(item) for item in receipt.get("errors") or ()]
        if {"scheduler_runtime_query_failed", "release_receipt_query_failed"} & set(
            errors
        ):
            raise RuntimeError(
                "QMT exact-release readiness database proof is unavailable"
            )
        return {
            "mode": "check-ready",
            "status": "NOT_READY",
            "expected_build_sha": expected_sha,
            "release_receipt": receipt,
            "strategy_release": None,
            "database_writes": False,
            "qmt_calls": False,
        }

    try:
        simulation_entries = _simulation_entry_release_proof(expected_sha)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        simulation_entries = {
            "status": "NOT_READY", "errors": [f"SIMULATION_ENTRY_PROOF_UNAVAILABLE:{type(exc).__name__}"],
        }
    if simulation_entries.get("status") != "READY":
        return {
            "mode": "check-ready", "status": "NOT_READY", "expected_build_sha": expected_sha,
            "release_receipt": receipt, "strategy_release": None,
            "simulation_entries": simulation_entries, "database_writes": False, "qmt_calls": False,
        }
    capabilities = bigqmt_capabilities_runner(timeout=60)
    try:
        strategy_release = validate_bigqmt_strategy_release(
            capabilities,
            expected_build_sha=expected_sha,
        )
    except RuntimeError as exc:
        return {
            "mode": "check-ready",
            "status": "NOT_READY",
            "expected_build_sha": expected_sha,
            "release_receipt": receipt,
            "strategy_release": None,
            "strategy_error": str(exc),
            "database_writes": False,
            "qmt_calls": True,
        }
    return {
        "mode": "check-ready",
        "status": "READY",
        "expected_build_sha": expected_sha,
        "release_receipt": receipt,
        "strategy_release": strategy_release,
        "simulation_entries": simulation_entries,
        "database_writes": False,
        "qmt_calls": True,
    }


def _wait_for_identity(
    engine: Any,
    *,
    expected_build_sha: str,
    expected_scheduler_instance_id: str,
    expected_poll_seconds: int,
    timeout_seconds: int,
    sleep: Callable[[float], None],
) -> dict[str, Any]:
    deadline = time.monotonic() + max(1, int(timeout_seconds))
    latest: dict[str, Any] = {}
    while True:
        with engine.connect() as connection:
            passed, latest = check_qmt_windows_edge_identity(
                connection,
                expected_build_sha=expected_build_sha,
                expected_poll_seconds=expected_poll_seconds,
            )
        if (
            passed
            and isinstance(latest.get("current"), dict)
            and latest["current"].get("instance_id")
            == expected_scheduler_instance_id
        ):
            return latest
        if time.monotonic() >= deadline:
            raise RuntimeError(
                "exact started QMT Windows edge heartbeat is unavailable: "
                + ",".join(str(item) for item in latest.get("errors") or ())
            )
        sleep(min(5.0, max(0.0, deadline - time.monotonic())))


def _require_bootstrap_instance(
    identity: dict[str, Any], *, expected_scheduler_instance_id: str,
) -> dict[str, Any]:
    current = identity.get("current")
    if (
        identity.get("errors")
        or not isinstance(current, dict)
        or current.get("instance_id") != expected_scheduler_instance_id
    ):
        raise RuntimeError("QMT Windows edge started scheduler instance differs")
    return current


def _require_bootstrap_receipt_instance(
    detail: dict[str, Any], *, expected_scheduler_instance_id: str,
) -> None:
    _require_bootstrap_instance(
        detail.get("identity") or {},
        expected_scheduler_instance_id=expected_scheduler_instance_id,
    )
    receipt = detail.get("receipt")
    if (
        not isinstance(receipt, dict)
        or receipt.get("scheduler_instance_id") != expected_scheduler_instance_id
    ):
        raise RuntimeError("QMT Windows edge release receipt instance differs")


def _initialize_windows_state_directories(expected_build_sha: str) -> None:
    """Prepare the fixed Windows state scopes for every authorized apply."""

    windows_root = Path(os.environ.get("SystemRoot", ""))
    program_data = Path(os.environ.get("ProgramData", ""))
    if (
        re.fullmatch(r"[0-9a-f]{40}", expected_build_sha) is None
        or not windows_root.is_absolute()
        or not program_data.is_absolute()
    ):
        raise RuntimeError("QMT Windows state initialization arguments invalid")
    command = [
        str(windows_root / "System32/WindowsPowerShell/v1.0/powershell.exe"),
        "-NoLogo", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
        "-File", str(ROOT / "tools/initialize_qmt_windows_state.ps1"),
        "-StateInitializationRoot", str(ROOT),
        "-StateInitializationBuildSha", expected_build_sha,
    ]
    try:
        completed = subprocess.run(
            command, check=True, capture_output=True, text=True, encoding="utf-8",
            timeout=60, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        receipt = json.loads(completed.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        raise RuntimeError("QMT Windows state initialization failed") from None
    expected_roots = [
        str(program_data / "ProBigA" / scope)
        for scope in (
            "qmt-local-gap-repair", "qmt-model-reload", "scheduler", "jobs",
            "qmt-full-market-history",
        )
    ]
    if receipt != {
        "schema": "probiga.qmt-windows-state.v1",
        "status": "ready",
        "build_sha": expected_build_sha,
        "production_root": str(ROOT),
        "state_roots": expected_roots,
    }:
        raise RuntimeError("QMT Windows state initialization readback differs")


def _simulation_entry_release_proof(expected_build_sha: str) -> dict[str, Any]:
    from tools.install_qmt_simulation_entries import resolve_big_qmt_home, validate_installed_entries
    return validate_installed_entries(qmt_home=resolve_big_qmt_home(required=True),
                                      expected_build_sha=expected_build_sha)


def _install_simulation_entry_release(expected_build_sha: str) -> dict[str, Any]:
    from tools.install_qmt_simulation_entries import install_entries, resolve_big_qmt_home
    return install_entries(qmt_home=resolve_big_qmt_home(required=True),
                           expected_build_sha=expected_build_sha)


def run_release_bootstrap(
    primary_engine: Any,
    *,
    expected_build_sha: str,
    expected_scheduler_instance_id: str,
    expected_poll_seconds: int = DEFAULT_SCHEDULER_POLL_SECONDS,
    heartbeat_timeout_seconds: int = 240,
    local_engine: Any | None = None,
    sync_runner: Callable[..., dict[str, Any]] | None = None,
    ping_runner: Callable[..., dict[str, Any]] = bridge.ping,
    capabilities_runner: Callable[..., dict[str, Any]] = bridge.capabilities,
    bigqmt_capabilities_runner: Callable[..., dict[str, Any]] = (
        bigqmt_bridge.capabilities
    ),
    now: datetime | None = None,
    sleep: Callable[[float], None] = time.sleep,
    platform_name: str | None = None,
    host_name: str | None = None,
    git_head: str | None = None,
) -> dict[str, Any]:
    """Run only on the capable Windows edge after a Linux release request."""

    current_platform = os.name if platform_name is None else platform_name
    if current_platform != "nt":
        raise RuntimeError("QMT release bootstrap is Windows-edge only")
    if os.environ.get("PROBIGA_SCHEDULER_EXECUTOR_ROLE") != QMT_WINDOWS_EDGE_ROLE:
        raise RuntimeError("QMT Windows edge executor role is not bound")
    observed_sha = str(git_head or _git_head()).strip().lower()
    expected_sha = str(expected_build_sha or "").strip().lower()
    if observed_sha != expected_sha:
        raise RuntimeError("QMT Windows edge checkout differs from requested build")
    expected_host = str(host_name or gethostname()).strip()
    if re.fullmatch(
        re.escape(expected_host) + r"-[1-9][0-9]*",
        expected_scheduler_instance_id,
    ) is None:
        raise RuntimeError("QMT Windows edge expected scheduler instance is invalid")

    activation = read_release_activation(primary_engine, expected_build_sha=expected_sha)
    if activation.get("status") != "READY":
        raise RuntimeError("QMT Windows edge apply requires the exact activation grant")

    with primary_engine.connect() as connection:
        request = load_qmt_edge_release_request(
            connection, expected_build_sha=expected_sha
        )
    identity = _wait_for_identity(
        primary_engine,
        expected_build_sha=expected_sha,
        expected_scheduler_instance_id=expected_scheduler_instance_id,
        expected_poll_seconds=expected_poll_seconds,
        timeout_seconds=heartbeat_timeout_seconds,
        sleep=sleep,
    )
    current = _require_bootstrap_instance(
        identity, expected_scheduler_instance_id=expected_scheduler_instance_id,
    )
    if current.get("host_name") != expected_host:
        raise RuntimeError("QMT Windows edge heartbeat host differs")

    # A retry for the same live process reuses its receipt and must not make
    # another expensive native reference capture.
    with primary_engine.connect() as connection:
        already_ready, existing = check_qmt_windows_edge_release_receipt(
            connection,
            expected_build_sha=expected_sha,
            expected_poll_seconds=expected_poll_seconds,
        )
    _require_bootstrap_instance(
        existing.get("identity") or {},
        expected_scheduler_instance_id=expected_scheduler_instance_id,
    )
    if already_ready:
        _require_bootstrap_receipt_instance(
            existing,
            expected_scheduler_instance_id=expected_scheduler_instance_id,
        )
    # Formal apply always verifies/prepares state, including an idempotent
    # receipt. Read-only --check-ready never invokes this initializer.
    _initialize_windows_state_directories(expected_sha)
    # Preparation is a bounded subprocess; refresh identity after that wait
    # before returning an existing receipt or making any native QMT call.
    with primary_engine.connect() as connection:
        prepared_ok, identity = check_qmt_windows_edge_identity(
            connection,
            expected_build_sha=expected_sha,
            expected_poll_seconds=expected_poll_seconds,
        )
    if not prepared_ok:
        raise RuntimeError("QMT Windows edge scheduler changed during state preparation")
    current = _require_bootstrap_instance(
        identity, expected_scheduler_instance_id=expected_scheduler_instance_id,
    )
    if current.get("host_name") != expected_host:
        raise RuntimeError("QMT Windows edge heartbeat host differs")
    # Static simulation artifacts have this one release owner. A compatible
    # unchanged native bridge or idempotent receipt never skips their install.
    simulation_entries = _install_simulation_entry_release(expected_sha)
    if already_ready:
        return {
            "mode": "bootstrap",
            "status": "idempotent",
            "expected_build_sha": expected_sha,
            "identity": identity,
            "release_receipt": existing,
            "simulation_entries": simulation_entries,
            "static_artifact_writes": True,
            "database_writes": False,
            "qmt_calls": False,
        }

    owned_local_engine = local_engine is None
    target_local_engine = local_engine or get_local_history_engine()
    try:
        local_schema = validate_local_history_tables(target_local_engine)
    finally:
        if owned_local_engine:
            target_local_engine.dispose()
    with primary_engine.connect() as connection:
        # The Windows edge deliberately connects as the least-privilege
        # runtime identity.  MySQL hides information_schema.TRIGGERS rows from
        # an account without TRIGGER, so asking this connection to re-attest
        # the privileged seal produces a false "inventory differs" failure.
        # Linux installs and validates the four immutable triggers before it
        # appends the build-bound request consumed above; here the edge proves
        # the complete runtime-visible table/index/foreign-key contract.
        coverage_schema = validate_coverage_schema(
            connection, require_triggers=False
        )

    bigqmt_capabilities = bigqmt_capabilities_runner(timeout=180)
    bigqmt_strategy_release = validate_bigqmt_strategy_release(
        bigqmt_capabilities,
        expected_build_sha=expected_sha,
    )
    # MiniQMT is being retired by the broker.  Keep its probe as compatibility
    # evidence only; the release authority is the build-bound BigQMT strategy.
    try:
        ping = ping_runner(timeout=60)
        capabilities = capabilities_runner(timeout=180)
        miniqmt_compatibility = {
            "status": "AVAILABLE",
            "ping": ping,
            "capabilities": capabilities,
        }
    except Exception as exc:
        miniqmt_compatibility = {
            "status": "UNAVAILABLE",
            "error_type": type(exc).__name__,
        }
    capability_evidence = {
        "schema": "probiga.qmt-windows-edge-capability-proof.v1",
        "reference_provider": "BIGQMT_STRATEGY",
        "miniqmt_compatibility": miniqmt_compatibility,
        "bigqmt_strategy_release": bigqmt_strategy_release,
        "coverage_schema": coverage_schema,
    }

    reference = None
    reference_checked_at = (now or datetime.now()).replace(microsecond=0)
    if sync_runner is None:
        with primary_engine.connect() as connection:
            reference = _load_reusable_reference_capture(
                connection,
                now=reference_checked_at,
            )
    if reference is None:
        if sync_runner is None:
            from tools.sync_guojin_qmt_reference_data import sync_reference_data

            sync_runner = sync_reference_data
        capture = sync_runner(
            start_year=1990,
            end_year=datetime.now().year + 1,
            iscomplete=True,
            refresh_timeout=900,
            skip_refresh=True,
            skip_calendar=False,
            dry_run=False,
            historical_instrument_archive="",
            release_build_sha=expected_sha,
            catalog_only=True,
        )
        reference = _validated_reference_capture(
            capture,
            expected_build_sha=expected_sha,
        )
    catalog, calendar, catalog_insert, calendar_insert, capture_summary = reference
    capability_evidence["reference_capture"] = capture_summary
    captured_at = (now or datetime.now()).replace(microsecond=0)

    receipt = build_qmt_edge_release_receipt(
        build_sha=expected_sha,
        request_run_uid=request["request_run_uid"],
        requested_at=request["requested_at"],
        host_name=str(current["host_name"]),
        scheduler_instance_id=str(current["instance_id"]),
        catalog_batch_id=str(catalog["batch_id"]),
        catalog_manifest_hash=str(catalog_insert["manifest_hash"]),
        calendar_batch_id=str(calendar["batch_id"]),
        calendar_manifest_hash=str(calendar_insert["manifest_hash"]),
        calendar_start_date=str(calendar["start_date"]),
        calendar_end_date=str(calendar["end_date"]),
        local_history_schema_hash=canonical_digest(local_schema),
        qmt_capability_hash=canonical_digest(capability_evidence),
        captured_at=captured_at,
    )
    # Prove that the just-built receipt resolves to the actual immutable
    # catalog/calendar rows before appending the irreversible audit ledger
    # row.  A bad reference can then be retried instead of poisoning this
    # build/instance's idempotent receipt identity.
    with primary_engine.connect() as connection:
        current_ok, current_identity = check_qmt_windows_edge_identity(
            connection,
            expected_build_sha=expected_sha,
            expected_poll_seconds=expected_poll_seconds,
        )
        if not current_ok:
            raise RuntimeError("QMT Windows edge scheduler changed during bootstrap")
        _require_bootstrap_instance(
            current_identity,
            expected_scheduler_instance_id=expected_scheduler_instance_id,
        )
        validate_qmt_edge_release_receipt(
            connection,
            receipt,
            expected_build_sha=expected_sha,
            expected_host_name=str(current["host_name"]),
            expected_scheduler_instance_id=str(current["instance_id"]),
        )
    with primary_engine.begin() as connection:
        inserted = insert_qmt_edge_release_receipt(connection, receipt)
    with primary_engine.connect() as connection:
        passed, verified = check_qmt_windows_edge_release_receipt(
            connection,
            expected_build_sha=expected_sha,
            expected_poll_seconds=expected_poll_seconds,
        )
    if not passed:
        raise RuntimeError("QMT release receipt readback failed")
    _require_bootstrap_receipt_instance(
        verified,
        expected_scheduler_instance_id=expected_scheduler_instance_id,
    )
    return {
        "mode": "bootstrap",
        "status": inserted["status"],
        "expected_build_sha": expected_sha,
        "identity": identity,
        "release_receipt": verified,
        "simulation_entries": simulation_entries,
        "static_artifact_writes": True,
        "reference_capture": capture_summary,
        "database_writes": True,
        "qmt_calls": True,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--request", action="store_true")
    modes.add_argument("--request-quiescence", action="store_true")
    modes.add_argument("--request-compatibility-quiescence", action="store_true")
    modes.add_argument("--request-recoverable-quiescence", action="store_true")
    modes.add_argument("--request-forward-quiescence", action="store_true")
    modes.add_argument("--abort-precutover", action="store_true")
    modes.add_argument("--check-transition", action="store_true")
    modes.add_argument("--select-update-target", action="store_true")
    modes.add_argument("--activation-grant", action="store_true")
    modes.add_argument("--activation-grant-latest", action="store_true")
    modes.add_argument("--repair-activation", action="store_true")
    modes.add_argument("--check-activation", action="store_true")
    modes.add_argument("--check-request", action="store_true")
    modes.add_argument("--check-ready", action="store_true")
    modes.add_argument("--check-strategy", action="store_true")
    modes.add_argument("--bootstrap", action="store_true")
    parser.add_argument("--expected-build-sha", required=True)
    parser.add_argument("--expected-scheduler-instance-id")
    parser.add_argument("--deployment-attempt-id")
    parser.add_argument("--target-build-sha")
    parser.add_argument("--prior-build-sha")
    parser.add_argument("--prior-linux-build-sha")
    parser.add_argument("--runtime-env-file")
    parser.add_argument("--expected-poll-seconds", type=int, default=60)
    parser.add_argument("--heartbeat-timeout-seconds", type=int, default=240)
    parser.add_argument("--compact", action="store_true")
    args = parser.parse_args(argv)
    if args.bootstrap and not args.expected_scheduler_instance_id:
        parser.error("--expected-scheduler-instance-id is required for bootstrap")
    if not args.bootstrap and args.expected_scheduler_instance_id is not None:
        parser.error("--expected-scheduler-instance-id is only valid for bootstrap")
    if (
        args.request_quiescence or args.activation_grant
        or args.repair_activation
        or args.request_compatibility_quiescence
        or args.request_recoverable_quiescence or args.abort_precutover
        or args.request_forward_quiescence
    ) and not args.deployment_attempt_id:
        parser.error(
            "--deployment-attempt-id is required for this coordination mode"
        )
    if (
        args.deployment_attempt_id
        and not (
            args.request_quiescence
            or args.request_compatibility_quiescence
            or args.activation_grant
            or args.repair_activation
            or args.check_activation
            or args.request_recoverable_quiescence
            or args.request_forward_quiescence
            or args.abort_precutover
        )
    ):
        parser.error(
            "--deployment-attempt-id is only valid for coordination modes"
        )
    transition_mode = args.abort_precutover or args.check_transition
    if bool(args.target_build_sha) != bool(transition_mode):
        parser.error("--target-build-sha is required only for pre-cutover handoff modes")
    quiescence_mode = args.request_forward_quiescence or args.request_recoverable_quiescence
    if quiescence_mode and not args.prior_build_sha:
        parser.error("--prior-build-sha is required for release quiescence")
    if args.prior_build_sha and not (quiescence_mode or args.abort_precutover):
        parser.error("--prior-build-sha is only valid for release quiescence or abort")
    if args.prior_linux_build_sha and not (quiescence_mode or args.abort_precutover):
        parser.error("--prior-linux-build-sha is only valid for release quiescence or abort")
    if args.abort_precutover and bool(args.prior_build_sha) != bool(args.prior_linux_build_sha):
        parser.error("pre-cutover abort requires both prior build arguments when supplied")
    if args.runtime_env_file and not (args.check_transition or args.check_activation):
        parser.error("--runtime-env-file is only valid for read-only transition checks")
    from tools.env_config import create_tool_engine, load_project_env

    engine = None
    runtime_engine = None
    try:
        if (
            args.activation_grant
            or args.activation_grant_latest
            or args.repair_activation
            or args.request_recoverable_quiescence
            or args.request_forward_quiescence
            or args.abort_precutover
            or args.request_compatibility_quiescence
        ):
            engine = _create_activation_grant_engine()
            if (
                args.repair_activation
                or args.request_recoverable_quiescence
                or args.request_forward_quiescence
                or args.abort_precutover
            ):
                runtime_engine = _create_recovery_runtime_engine()
        else:
            if args.runtime_env_file:
                load_project_env(_validated_runtime_env_file(args.runtime_env_file))
            else:
                load_project_env()
            if os.name == "nt" and os.environ.get("PROBIGA_DEPLOYMENT_MODE", "").strip().lower() == "production":
                from tools.run_scheduler_daemon import bind_windows_code_identity
                bind_windows_code_identity()
            engine = create_tool_engine()
        expected_env_sha = (
            os.environ.get("PROBIGA_BUILD_COMMIT_SHA", "").strip().lower()
        )
        if os.environ.get("PROBIGA_DEPLOYMENT_MODE", "").strip().lower() == "production":
            from server.common.component_release import runtime_component_build_sha
            expected_component_sha = runtime_component_build_sha("windows")
        else:
            expected_component_sha = expected_env_sha
        controller_transition = bool(
            args.check_transition and args.runtime_env_file
            and expected_component_sha == str(args.target_build_sha or "").lower()
        )
        # Request lookup is read-only: the protected target may differ from
        # the currently installed Windows code. No lookup authorizes a writer.
        query_other_build = args.check_request or controller_transition
        if expected_component_sha and expected_component_sha != args.expected_build_sha.lower() and not query_other_build:
            raise RuntimeError("expected Windows build differs from release component")
        if args.request_recoverable_quiescence:
            result = append_recoverable_release_request(
                engine, runtime_engine, expected_build_sha=args.expected_build_sha,
                prior_build_sha=args.prior_build_sha,
                deployment_attempt_id=args.deployment_attempt_id,
                prior_linux_build_sha=args.prior_linux_build_sha,
            )
        elif args.request_forward_quiescence:
            result = append_forward_release_request(
                engine, runtime_engine, expected_build_sha=args.expected_build_sha,
                prior_build_sha=args.prior_build_sha,
                deployment_attempt_id=args.deployment_attempt_id,
                prior_linux_build_sha=args.prior_linux_build_sha,
            )
        elif args.abort_precutover:
            result = append_precutover_abort(
                engine, runtime_engine, expected_build_sha=args.expected_build_sha,
                target_build_sha=args.target_build_sha,
                deployment_attempt_id=args.deployment_attempt_id,
                prior_build_sha=args.prior_build_sha,
                prior_linux_build_sha=args.prior_linux_build_sha,
            )
        elif args.select_update_target:
            result = select_update_target(engine, expected_build_sha=args.expected_build_sha)
        elif args.check_transition:
            result = read_release_transition(
                engine, expected_build_sha=args.expected_build_sha,
                target_build_sha=args.target_build_sha,
            )
        elif args.request:
            result = append_release_request(
                engine, expected_build_sha=args.expected_build_sha
            )
        elif args.request_quiescence or args.request_compatibility_quiescence:
            result = append_release_request_with_quiescence(
                engine,
                expected_build_sha=args.expected_build_sha,
                deployment_attempt_id=args.deployment_attempt_id,
                compatibility_install=args.request_compatibility_quiescence,
            )
        elif args.activation_grant:
            result = append_release_activation_grant(
                engine,
                expected_build_sha=args.expected_build_sha,
                deployment_attempt_id=args.deployment_attempt_id,
            )
        elif args.repair_activation:
            result = repair_release_activation(
                engine,
                runtime_engine,
                expected_build_sha=args.expected_build_sha,
                deployment_attempt_id=args.deployment_attempt_id,
            )
        elif args.activation_grant_latest:
            result = append_latest_release_activation_grant(
                engine,
                expected_build_sha=args.expected_build_sha,
            )
        elif args.check_activation:
            result = read_release_activation(
                engine,
                expected_build_sha=args.expected_build_sha,
                expected_deployment_attempt_id=args.deployment_attempt_id,
            )
        elif args.check_request:
            result = read_release_request(
                engine, expected_build_sha=args.expected_build_sha
            )
        elif args.check_ready:
            result = check_existing_release_ready(
                engine,
                expected_build_sha=args.expected_build_sha,
                expected_poll_seconds=args.expected_poll_seconds,
            )
        elif args.check_strategy:
            result = check_loaded_strategy_ready(
                expected_build_sha=args.expected_build_sha,
            )
        else:
            activation = read_release_activation(
                engine,
                expected_build_sha=args.expected_build_sha,
            )
            if activation.get("status") != "READY":
                result = {
                    **activation,
                    "mode": "bootstrap",
                    "qmt_calls": False,
                }
            else:
                result = run_release_bootstrap(
                    engine,
                    expected_build_sha=args.expected_build_sha,
                    expected_scheduler_instance_id=args.expected_scheduler_instance_id,
                    expected_poll_seconds=args.expected_poll_seconds,
                    heartbeat_timeout_seconds=args.heartbeat_timeout_seconds,
                )
    except Exception as exc:
        read_only_mode = any((args.check_transition, args.select_update_target,
                              args.check_activation, args.check_request,
                              args.check_ready, args.check_strategy))
        result = {
            "status": "UNAVAILABLE",
            "error_type": type(exc).__name__,
            "error": str(exc)[:500],
            # A publisher error (including a lost COMMIT acknowledgement)
            # cannot prove that earlier table transactions wrote nothing.
            "database_writes": False if read_only_mode else None,
            "database_write_status": "NO_WRITES" if read_only_mode else "UNKNOWN_REQUIRES_READBACK",
        }
        serialized = json.dumps(result, ensure_ascii=False, sort_keys=True)
        if args.request_forward_quiescence:
            print(serialized, file=sys.stderr)
        print(serialized)
        return 2
    finally:
        if engine is not None:
            engine.dispose()
        if runtime_engine is not None:
            runtime_engine.dispose()
    print(json.dumps(
        result,
        ensure_ascii=False,
        sort_keys=True,
        indent=None if args.compact else 2,
        default=str,
    ))
    if (
        (args.check_ready or args.check_strategy)
        and result.get("status") == "NOT_READY"
    ):
        return 4
    if result.get("status") in ("PENDING", "LEGACY_PENDING"):
        return 4
    if result.get("status") == "RECOVERY_BLOCKED_LEGACY":
        return 5
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
