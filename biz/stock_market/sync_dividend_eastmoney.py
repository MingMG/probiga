"""Complete native Eastmoney dividend event acquisition with retained source audit.

Only this provider writes the formal dividend dataset. A complete, twice-read
pagination set proves native event presence/absence. Missing source fields stay
NULL and explicitly degrade source quality; they never become invented plans.
"""
from __future__ import annotations
import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime
import gc
import hashlib
import json
import math
from pathlib import Path
import re
import sys
import time
from typing import Any, Iterable, Mapping
from zoneinfo import ZoneInfo
import requests
from sqlalchemy import text
ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from server.common.qmt_stock_catalog import load_target_stock_catalog, validate_stock_catalog_runtime_schema
from server.common.stock_dividend_schema import validate_stock_dividend_schema
from tools.env_config import create_tool_engine, load_project_env
SHANGHAI = ZoneInfo("Asia/Shanghai")
PROVIDER_ID = "eastmoney_stock_dividend"
RECEIPT_SCHEMA = "probiga.stock-dividend-eastmoney-receipt.v1"
PAGE_SIZE = 500
MAX_PAGES = 1000
MAX_RECEIPT_BYTES = 24000
# Request only immutable dividend event/financial columns from Eastmoney.
# Excluding daily-changing derived fields (EX_DIVIDEND_DAYS, DIVIDENT_RATIO,
# post-hoc *_CLOSE_ADJCHRATE) prevents all 57k historical rows from churning
# every calendar day while keeping every stored payload lossless and verbatim.
IMMUTABLE_SOURCE_COLUMNS = (
    "SECUCODE,SECURITY_CODE,SECURITY_NAME_ABBR,ORG_CODE,SECURITY_INNER_CODE,"
    "MARKET_TYPE,IS_KCB,REPORT_DATE,PLAN_NOTICE_DATE,NOTICE_DATE,PUBLISH_DATE,"
    "EQUITY_RECORD_DATE,EX_DIVIDEND_DATE,ASSIGN_PROGRESS,IMPL_PLAN_PROFILE,"
    "PRETAX_BONUS_RMB,BONUS_RATIO,IT_RATIO,BONUS_IT_RATIO,BASIC_EPS,BVPS,"
    "PER_CAPITAL_RESERVE,PER_UNASSIGN_PROFIT,PNP_YOY_RATIO,TOTAL_SHARES"
)
SOURCE_IDENTITY = {
    "schema": "probiga.eastmoney-dividend-source.v1",
    "endpoint": "https://datacenter-web.eastmoney.com/api/data/v1/get",
    "report_name": "RPT_SHAREBONUS_DET", "columns": IMMUTABLE_SOURCE_COLUMNS, "filter": "",
    "sort_columns": "SECURITY_CODE,REPORT_DATE", "sort_types": "1,1",
    "page_size": PAGE_SIZE, "complete_passes": 2,
    "identity_fields": ["SECUCODE", "REPORT_DATE"], "timeout_seconds": 25, "retries": 2,
}
ROW_COLUMNS = ("event_id", "stock_code", "qmt_code", "report_period", "report_date", "plan_notice_date",
               "dividend_plan", "ex_dividend_date", "assign_progress", "data_source", "data_version",
               "source_payload_json", "quality_status")
NATIVE_REQUIRED = frozenset({"SECUCODE", "SECURITY_CODE", "REPORT_DATE", "PLAN_NOTICE_DATE", "NOTICE_DATE",
                             "EX_DIVIDEND_DATE", "ASSIGN_PROGRESS", "IMPL_PLAN_PROFILE"})

def _canonical_json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False, default=str)

def _digest(value):
    return hashlib.sha256(_canonical_json(value).encode("utf8")).hexdigest()


def _digest_json_array(raw_json_strings: Iterable[str]) -> str:
    """Compute SHA-256 of a canonical JSON array without materializing all parsed dicts."""
    digest = hashlib.sha256(b"[")
    first = True
    for item in raw_json_strings:
        if not first:
            digest.update(b",")
        first = False
        digest.update(item.encode("utf8"))
    digest.update(b"]")
    return digest.hexdigest()

def _code(value):
    code = str(value or "").strip()
    if not re.fullmatch(r"[0-9]{6}", code):
        raise RuntimeError("DIVIDEND_STOCK_IDENTITY_INVALID")
    return code

def code_set_hash(codes):
    return hashlib.sha256("\n".join(sorted({_code(code) for code in codes})).encode("ascii")).hexdigest()

def _receipt(payload):
    result = {**payload, "receipt_id": _digest(payload)}
    if len(_canonical_json(result).encode("utf8")) > MAX_RECEIPT_BYTES:
        raise RuntimeError("DIVIDEND_RECEIPT_EXCEEDS_SCHEDULER_STORAGE")
    return result

def validate_runtime_schema(engine):
    result = validate_stock_dividend_schema(engine)
    return {**result, "schema_hash": _digest(result)}

@dataclass(frozen=True)
class DividendUniverse:
    as_of: str
    codes: tuple[str, ...]
    code_set_hash: str
    catalog_batch_id: str
    catalog_manifest_hash: str
    catalog_member_set_hash: str
    catalog_captured_at: str


def load_authoritative_universe(
    engine: Any,
    *,
    as_of: str,
    known_at: datetime,
) -> DividendUniverse:
    """Bind acquisition and readback to the same immutable catalog revision.

    si_all_code is mutable current state: an IPO arriving after this catalog
    was captured must not invalidate a reproducible catalog-bound collection.
    The provider still fetches and retains its complete native event set,
    including events outside this scope; it never claims those codes were
    members of this frozen catalog. No live terminal is needed here.
    """

    validate_stock_catalog_runtime_schema(engine)
    catalog, catalog_codes = load_target_stock_catalog(
        engine,
        target_date=as_of,
        decision_known_at=known_at.replace(tzinfo=None),
    )
    qmt_codes = tuple(sorted(_code(code) for code in catalog_codes))
    if len(set(qmt_codes)) != len(qmt_codes):
        raise RuntimeError("immutable QMT dividend universe contains duplicates")
    if not qmt_codes:
        raise RuntimeError("authoritative dividend universe is empty")
    return DividendUniverse(
        as_of=as_of,
        codes=qmt_codes,
        code_set_hash=code_set_hash(qmt_codes),
        catalog_batch_id=catalog.batch_id,
        catalog_manifest_hash=catalog.manifest_hash,
        catalog_member_set_hash=catalog.member_set_hash,
        catalog_captured_at=catalog.captured_at,
    )


def _day(value, *, nullable=False):
    if value is None and nullable:
        return None
    if not isinstance(value, (str, date, datetime)):
        raise RuntimeError("DIVIDEND_NATIVE_DATE_INVALID")
    raw = str(value)
    result = date.fromisoformat(raw[:10]).isoformat()
    if raw not in (result, result + " 00:00:00"):
        raise RuntimeError("DIVIDEND_NATIVE_DATE_INVALID")
    return result


def normalize_native_row(raw: Mapping[str, Any], *, as_of: str | None = None) -> dict:
    if not isinstance(raw, dict) or NATIVE_REQUIRED - raw.keys():
        raise RuntimeError("DIVIDEND_NATIVE_FIELDS_ABSENT")
    code = _code(raw["SECURITY_CODE"])
    qmt_code = str(raw["SECUCODE"])
    exchange = "SH" if code.startswith(("60", "68")) else "SZ" if code.startswith(("00", "30")) else "BJ"
    if qmt_code != code + "." + exchange:
        raise RuntimeError("DIVIDEND_NATIVE_SECURITY_MISMATCH")
    period, notice, plan_notice = (_day(raw[name]) for name in ("REPORT_DATE", "NOTICE_DATE", "PLAN_NOTICE_DATE"))
    if as_of is not None and (notice > as_of or plan_notice > as_of):
        raise RuntimeError("DIVIDEND_SOURCE_NOTICE_AFTER_CUTOFF")
    plan, progress = raw["IMPL_PLAN_PROFILE"], raw["ASSIGN_PROGRESS"]
    for value in (plan, progress):
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise RuntimeError("DIVIDEND_NATIVE_TEXT_INVALID")
    if plan is not None and len(plan) > 512 or progress is not None and len(progress) > 64:
        raise RuntimeError("DIVIDEND_NATIVE_TEXT_EXCEEDS_STORAGE")
    source_json = _canonical_json(raw)
    if len(source_json.encode("utf8")) > 64 * 1024:
        raise RuntimeError("DIVIDEND_NATIVE_ROW_EXCEEDS_STORAGE")
    return {"event_id": _digest([PROVIDER_ID, qmt_code, period]), "stock_code": code,
            "qmt_code": qmt_code, "report_period": period, "report_date": notice,
            "plan_notice_date": plan_notice, "dividend_plan": plan,
            "ex_dividend_date": _day(raw["EX_DIVIDEND_DATE"], nullable=True),
            "assign_progress": progress, "data_source": PROVIDER_ID,
            "data_version": _digest(raw), "source_payload_json": source_json,
            "quality_status": "SOURCE_FIELDS_MISSING" if plan is None or progress is None else "COMPLETE"}


def canonical_dividend_rows(rows: Iterable[Mapping[str, Any]]) -> list[dict]:
    result, seen = [], set()
    for row in rows:
        if set(ROW_COLUMNS) - row.keys():
            raise RuntimeError("DIVIDEND_EVENT_COLUMNS_MISSING")
        try:
            raw = json.loads(row["source_payload_json"])
        except (TypeError, ValueError) as exc:
            raise RuntimeError("DIVIDEND_SOURCE_JSON_INVALID") from exc
        expected = normalize_native_row(raw)
        supplied = {key: (_day(row[key], nullable=True) if key in (
            "report_period", "report_date", "plan_notice_date", "ex_dividend_date") else row[key]) for key in ROW_COLUMNS}
        if supplied != expected:
            raise RuntimeError("DIVIDEND_EVENT_SOURCE_BINDING_DIFFERS")
        if expected["event_id"] in seen:
            raise RuntimeError("DIVIDEND_DUPLICATE_SOURCE_EVENT")
        seen.add(expected["event_id"])
        result.append(expected)
    return sorted(result, key=lambda row: row["event_id"])


class EastmoneyDividendProvider:
    def __init__(self, *, fetch_page=None):
        self._fetch_page = fetch_page

    def page(self, number: int) -> dict:
        if self._fetch_page is not None:
            payload = self._fetch_page(number)
        else:
            with requests.Session() as session:
                session.trust_env = False
                for attempt in range(SOURCE_IDENTITY["retries"] + 1):
                    try:
                        response = session.get(SOURCE_IDENTITY["endpoint"], params={
                            "reportName": SOURCE_IDENTITY["report_name"], "columns": SOURCE_IDENTITY["columns"],
                            "sortColumns": SOURCE_IDENTITY["sort_columns"], "sortTypes": "1,1",
                            "pageNumber": number, "pageSize": PAGE_SIZE, "source": "WEB", "client": "WEB",
                        }, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://data.eastmoney.com/yjfp/"}, timeout=25)
                        response.raise_for_status()
                        payload = response.json()
                        break
                    except (requests.RequestException, ValueError):
                        if attempt == SOURCE_IDENTITY["retries"]:
                            raise
                        time.sleep(0.5)
        if not isinstance(payload, dict) or payload.get("success") is not True or payload.get("code") != 0:
            raise RuntimeError("DIVIDEND_NATIVE_PAGE_NOT_SUCCESS")
        result = payload.get("result")
        if not isinstance(result, dict):
            raise RuntimeError("DIVIDEND_NATIVE_PAGINATION_MISSING")
        count, pages, rows = result.get("count"), result.get("pages"), result.get("data")
        version = payload.get("version")
        if (type(count) is not int or count <= 0 or type(pages) is not int or not 1 <= pages <= MAX_PAGES
            or pages != (count + PAGE_SIZE - 1) // PAGE_SIZE or not 1 <= number <= pages
            or not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows)
            or len(rows) != min(PAGE_SIZE, count - (number - 1) * PAGE_SIZE)
            or not isinstance(version, str) or not re.fullmatch(r"[0-9a-f]{32}", version)):
            raise RuntimeError("DIVIDEND_NATIVE_PAGINATION_INVALID")
        return {"page": number, "count": count, "pages": pages, "version": version, "rows": rows}

    def full_snapshot(self, *, as_of: str) -> tuple[list[dict], dict]:
        passes, retained = [], None
        for pass_index in range(2):
            # Drop pass-0 raw rows before fetching pass-1 so peak RSS never holds two full copies.
            retained = None
            gc.collect()
            first = self.page(1)
            pages = [first]
            with ThreadPoolExecutor(max_workers=4) as pool:
                pages.extend(pool.map(self.page, range(2, first["pages"] + 1)))
            raw_rows, receipts, seen, ordered = [], [], set(), []
            for page in pages:
                if (page["count"], page["pages"]) != (first["count"], first["pages"]):
                    raise RuntimeError("DIVIDEND_NATIVE_PAGINATION_DRIFT")
                page_rows = page.pop("rows")
                ids = []
                for raw in page_rows:
                    # Capture the complete native inventory, including dates
                    # announced ahead of the current calendar day. Eligibility
                    # is checked separately before the strategy projection.
                    row = normalize_native_row(raw)
                    if row["event_id"] in seen:
                        raise RuntimeError("DIVIDEND_DUPLICATE_SOURCE_EVENT")
                    seen.add(row["event_id"])
                    ordered.append((row["stock_code"], row["report_period"]))
                    ids.append(row["event_id"])
                    raw_rows.append(raw)
                receipts.append({"page": page["page"], "row_count": len(page_rows),
                                 "version": page["version"], "row_hash": _digest(page_rows),
                                 "event_set_hash": _digest(ids)})
            del pages
            if len(raw_rows) != first["count"] or ordered != sorted(ordered):
                raise RuntimeError("DIVIDEND_NATIVE_PAGINATION_ORDER_OR_COUNT")
            proof = {"source_count": first["count"], "page_count": first["pages"],
                     "event_set_hash": _digest(ordered), "page_receipts": receipts}
            if passes and any(proof[key] != passes[0][key] for key in ("source_count", "page_count", "event_set_hash")):
                raise RuntimeError("DIVIDEND_NATIVE_COMPLETE_PASSES_DIFFER")
            passes.append(proof)
            retained = raw_rows
            del raw_rows, seen, ordered
        # A version belongs to one response page. We never invent a global
        # provider revision or claim cross-page transactional source reads.
        return retained, {"schema": "probiga.dividend-full-pagination.v1", "complete_passes": 2,
                          "source_count": len(retained), "passes": passes,
                          "snapshot_row_hash": _digest_json_array(_canonical_json(raw) for raw in retained)}


@dataclass(frozen=True)
class DividendCollection:
    requested_codes: tuple[str, ...]
    nonempty_codes: tuple[str, ...]
    empty_codes: tuple[str, ...]
    rows: tuple[dict, ...]
    pagination: dict
    observed_at: datetime
    source_rows: tuple[dict, ...] = ()


def collect_snapshot(codes, *, provider, as_of, observed_at):
    requested = tuple(sorted(_code(code) for code in codes))
    if not requested or len(requested) != len(set(requested)):
        raise RuntimeError("DIVIDEND_UNIVERSE_EMPTY_OR_DUPLICATED")
    if as_of != _collection_cutoff(observed_at):
        raise RuntimeError("DIVIDEND_COLLECTION_CUTOFF_DIFFERS")
    raw_rows, proof = provider.full_snapshot(as_of=as_of)
    requested_set = set(requested)
    source_codes = set()
    source_rows_list = []
    seen = set()
    for raw in raw_rows:
        source_codes.add(raw["SECURITY_CODE"])
        row = normalize_native_row(raw)
        if row["event_id"] in seen:
            raise RuntimeError("DIVIDEND_DUPLICATE_SOURCE_EVENT")
        seen.add(row["event_id"])
        source_rows_list.append(row)
    del raw_rows, seen
    gc.collect()
    # Reuse the freshly normalized row dicts instead of re-parsing 80k JSON payloads.
    rows = sorted(
        (row for row in source_rows_list if row["stock_code"] in requested_set and _eligible_at(row, as_of)),
        key=lambda row: row["event_id"],
    )
    return DividendCollection(requested, tuple(sorted(requested_set & source_codes)),
                              tuple(sorted(requested_set - source_codes)), tuple(rows), proof, observed_at,
                              tuple(source_rows_list))


def _collection_cutoff(observed_at):
    current = observed_at.replace(tzinfo=SHANGHAI) if observed_at.tzinfo is None else observed_at.astimezone(SHANGHAI)
    return current.date().isoformat()


def _eligible_at(row, cutoff):
    return row["report_date"] <= cutoff and row["plan_notice_date"] <= cutoff


def validate_pagination(proof, source_rows=None, *, _precanonicalized: bool = False):
    if (not isinstance(proof, dict) or proof.get("schema") != "probiga.dividend-full-pagination.v1"
        or proof.get("complete_passes") != 2 or not isinstance(proof.get("passes"), list) or len(proof["passes"]) != 2):
        raise RuntimeError("DIVIDEND_FULL_PAGINATION_PROOF_MISSING")
    count = proof.get("source_count")
    if type(count) is not int or not 1 <= count <= MAX_PAGES * PAGE_SIZE:
        raise RuntimeError("DIVIDEND_FULL_PAGINATION_COUNT_INVALID")
    page_count = (count + PAGE_SIZE - 1) // PAGE_SIZE
    previous = None
    for summary in proof["passes"]:
        if summary.get("source_count") != count or summary.get("page_count") != page_count:
            raise RuntimeError("DIVIDEND_FULL_PAGINATION_COUNT_INVALID")
        receipts = summary.get("page_receipts")
        if not isinstance(receipts, list) or len(receipts) != page_count:
            raise RuntimeError("DIVIDEND_FULL_PAGINATION_RECEIPTS_MISSING")
        for number, receipt in enumerate(receipts, 1):
            if (receipt.get("page") != number or receipt.get("row_count") != min(PAGE_SIZE, count-(number-1)*PAGE_SIZE)
                or not re.fullmatch(r"[0-9a-f]{32}", str(receipt.get("version") or ""))
                or any(not re.fullmatch(r"[0-9a-f]{64}", str(receipt.get(k) or "")) for k in ("row_hash", "event_set_hash"))):
                raise RuntimeError("DIVIDEND_FULL_PAGINATION_RECEIPT_INVALID")
        if not re.fullmatch(r"[0-9a-f]{64}", str(summary.get("event_set_hash") or "")) or previous is not None and previous != summary["event_set_hash"]:
            raise RuntimeError("DIVIDEND_NATIVE_COMPLETE_PASSES_DIFFER")
        previous = summary["event_set_hash"]
    if not re.fullmatch(r"[0-9a-f]{64}", str(proof.get("snapshot_row_hash") or "")):
        raise RuntimeError("DIVIDEND_NATIVE_SNAPSHOT_HASH_MISSING")
    if source_rows is not None:
        canonical = source_rows if _precanonicalized else canonical_dividend_rows(source_rows)
        rows = sorted(canonical, key=lambda r: (r["stock_code"], r["report_period"]))
        if (len(rows) != count
            or _digest_json_array(row["source_payload_json"] for row in rows) != proof["snapshot_row_hash"]
            or _digest([(r["stock_code"], r["report_period"]) for r in rows]) != previous):
            raise RuntimeError("DIVIDEND_NATIVE_SNAPSHOT_REPLAY_DIFFERS")
        for index, receipt in enumerate(proof["passes"][-1]["page_receipts"]):
            chunk = rows[index*PAGE_SIZE:(index+1)*PAGE_SIZE]
            if (_digest_json_array(r["source_payload_json"] for r in chunk) != receipt["row_hash"]
                or _digest([r["event_id"] for r in chunk]) != receipt["event_set_hash"]):
                raise RuntimeError("DIVIDEND_NATIVE_PAGE_REPLAY_DIFFERS")


def _quality(rows):
    missing = [{"event_id": row["event_id"], "stock_code": row["stock_code"], "report_period": row["report_period"],
                "fields": [key for key in ("dividend_plan", "assign_progress") if row[key] is None]}
               for row in rows if row["quality_status"] == "SOURCE_FIELDS_MISSING"]
    return {"status": "SOURCE_FIELDS_MISSING" if missing else "COMPLETE", "missing_event_count": len(missing),
            "missing_events": missing, "missing_event_manifest_hash": _digest(missing)}


def validate_collection(collection, *, min_nonempty_code_ratio=0.2, _precanonicalized: bool = False):
    source = (
        sorted(collection.source_rows, key=lambda r: r["event_id"])
        if _precanonicalized
        else canonical_dividend_rows(collection.source_rows)
    )
    validate_pagination(collection.pagination, source, _precanonicalized=True)
    requested, nonempty, empty = set(collection.requested_codes), set(collection.nonempty_codes), set(collection.empty_codes)
    if requested != nonempty | empty or nonempty & empty:
        raise RuntimeError("DIVIDEND_UNIVERSE_ACCOUNTING_DIFFERS")
    source_codes = {row["stock_code"] for row in source}
    if source_codes & requested != nonempty or requested - source_codes != empty:
        raise RuntimeError("DIVIDEND_NONEMPTY_EVENT_SET_DIFFERS")
    cutoff = _collection_cutoff(collection.observed_at)
    eligible, deferred = [], []
    for row in source:
        if row["stock_code"] in requested:
            (eligible if _eligible_at(row, cutoff) else deferred).append(row)
    del source
    rows = (
        sorted(collection.rows, key=lambda r: r["event_id"])
        if _precanonicalized
        else canonical_dividend_rows(collection.rows)
    )
    if rows != eligible:
        raise RuntimeError("DIVIDEND_ELIGIBLE_EVENT_SET_DIFFERS")
    del eligible
    ratio = len(nonempty) / len(requested)
    if min_nonempty_code_ratio != 0.2 or ratio < 0.2:
        raise RuntimeError("DIVIDEND_NONEMPTY_EVIDENCE_UNREASONABLE")
    row_hash = _digest_json_array(_canonical_json(row) for row in rows)
    quality = _quality(rows)
    row_count = len(rows)
    deferred_count = len(deferred)
    deferred_code_count = len({row["stock_code"] for row in deferred})
    deferred_hash = _digest([[r["event_id"], r["data_version"]] for r in deferred])
    del rows, deferred
    gc.collect()
    return {"requested_code_count": len(requested), "requested_code_set_hash": code_set_hash(requested),
            "responded_code_count": len(requested), "responded_code_set_hash": code_set_hash(requested),
            "nonempty_code_count": len(nonempty), "nonempty_code_set_hash": code_set_hash(nonempty),
            "authoritative_empty_code_count": len(empty), "authoritative_empty_code_set_hash": code_set_hash(empty),
            "failure_count": 0, "nonempty_code_ratio": ratio, "row_count": row_count, "row_hash": row_hash,
            "response_status_manifest_hash": _digest([[c, "NONEMPTY" if c in nonempty else "ABSENT_FROM_COMPLETE_SOURCE"] for c in sorted(requested)]),
            "pagination_hash": _digest(collection.pagination), "source_quality": quality,
            "cutoff_date": cutoff, "deferred_event_count": deferred_count,
            "deferred_code_count": deferred_code_count,
            "deferred_event_set_hash": deferred_hash}


def _read_scope(connection, batch_id):
    return [dict(row) for row in connection.execute(text(
        "SELECT " + ",".join(ROW_COLUMNS) + " FROM sm_dividend WHERE batch_id=:batch_id ORDER BY event_id"
    ), {"batch_id": batch_id}).mappings()]


def _insert_retained(connection, table, columns, records, key_columns):
    if not records:
        return
    # Existing source audit is never updated. Readback below detects any
    # attempted collision or externally altered historical content.
    placeholders = ",".join(":" + col for col in columns)
    sql = f"INSERT INTO {table} ({','.join(columns)}) VALUES ({placeholders})"
    if connection.dialect.name == "sqlite":
        sql += " ON CONFLICT(" + ",".join(key_columns) + ") DO NOTHING"
    else:
        sql = sql.replace("INSERT INTO", "INSERT IGNORE INTO", 1)
    connection.execute(text(sql), records)


def _query_existing_revision_pairs(connection, pairs):
    """Check (event_id, source_hash) presence via contiguous PK range scans on large MySQL batches."""
    existing = set()
    mysql = connection.dialect.name == "mysql"
    if mysql and len(pairs) >= 1000:
        ordered = sorted(pairs)
        for offset in range(0, len(ordered), 4000):
            chunk = ordered[offset:offset + 4000]
            needed = set(chunk)
            rows = connection.execute(
                text(
                    "SELECT event_id,source_hash FROM sm_dividend_source_revision "
                    "WHERE event_id>=:lo AND event_id<=:hi"
                ),
                {"lo": chunk[0][0], "hi": chunk[-1][0]},
            ).tuples().all()
            for pair in rows:
                if pair in needed:
                    existing.add(pair)
        return existing
    for offset in range(0, len(pairs), 500):
        chunk = pairs[offset:offset + 500]
        params = {}
        if mysql:
            tuples_sql = []
            for i, (event_id, source_hash) in enumerate(chunk):
                tuples_sql.append(f"(:e_{i},:h_{i})")
                params[f"e_{i}"] = event_id
                params[f"h_{i}"] = source_hash
            where = "(event_id,source_hash) IN (" + ",".join(tuples_sql) + ")"
        else:
            clauses = []
            for i, (event_id, source_hash) in enumerate(chunk):
                clauses.append(f"(event_id=:e_{i} AND source_hash=:h_{i})")
                params[f"e_{i}"] = event_id
                params[f"h_{i}"] = source_hash
            where = " OR ".join(clauses)
        rows = connection.execute(
            text("SELECT event_id,source_hash FROM sm_dividend_source_revision WHERE " + where),
            params,
        ).tuples().all()
        existing.update((event_id, source_hash) for event_id, source_hash in rows)
    return existing


def _query_revision_hashes(connection, pairs):
    """Verify retained (event_id, source_hash) payload SHA-256 via sorted PK tuple lookups."""
    observed = {}
    mysql = connection.dialect.name == "mysql"
    # Sort by PK order so MySQL visits leaf pages sequentially without scanning
    # historical revisions of the same event_id or hashing discarded LOB payloads.
    ordered = sorted(pairs)
    for offset in range(0, len(ordered), 500):
        chunk = ordered[offset:offset + 500]
        params = {}
        if mysql:
            tuples_sql = []
            for i, (event_id, source_hash) in enumerate(chunk):
                tuples_sql.append(f"(:e_{i},:h_{i})")
                params[f"e_{i}"] = event_id
                params[f"h_{i}"] = source_hash
            rows = connection.execute(
                text(
                    "SELECT event_id,source_hash,SHA2(source_payload_json, 256) AS payload_sha "
                    "FROM sm_dividend_source_revision "
                    "WHERE (event_id,source_hash) IN (" + ",".join(tuples_sql) + ")"
                ),
                params,
            ).tuples().all()
            for event_id, source_hash, payload_sha in rows:
                observed[(event_id, source_hash)] = payload_sha
        else:
            clauses = []
            for i, (event_id, source_hash) in enumerate(chunk):
                clauses.append(f"(event_id=:e_{i} AND source_hash=:h_{i})")
                params[f"e_{i}"] = event_id
                params[f"h_{i}"] = source_hash
            rows = connection.execute(
                text(
                    "SELECT event_id,source_hash,source_payload_json "
                    "FROM sm_dividend_source_revision WHERE " + " OR ".join(clauses)
                ),
                params,
            ).tuples().all()
            for event_id, source_hash, payload_json in rows:
                observed[(event_id, source_hash)] = hashlib.sha256(str(payload_json).encode("utf8")).hexdigest()
    return observed


def _query_revision_payloads(connection, pairs):
    """Fetch full payloads for extra (deferred/out-of-catalog) source revisions via PK."""
    result = []
    mysql = connection.dialect.name == "mysql"
    for offset in range(0, len(pairs), 500):
        chunk = pairs[offset:offset + 500]
        params = {}
        if mysql:
            tuples_sql = []
            for i, (event_id, source_hash) in enumerate(chunk):
                tuples_sql.append(f"(:e_{i},:h_{i})")
                params[f"e_{i}"] = event_id
                params[f"h_{i}"] = source_hash
            where = "(event_id,source_hash) IN (" + ",".join(tuples_sql) + ")"
        else:
            clauses = []
            for i, (event_id, source_hash) in enumerate(chunk):
                clauses.append(f"(event_id=:e_{i} AND source_hash=:h_{i})")
                params[f"e_{i}"] = event_id
                params[f"h_{i}"] = source_hash
            where = " OR ".join(clauses)
        result.extend(
            connection.execute(
                text("SELECT event_id,source_hash,source_payload_json FROM sm_dividend_source_revision WHERE " + where),
                params,
            ).mappings().all()
        )
    return result


def replace_snapshot(engine, *, collection, evidence):
    return _replace_snapshot_from_box(engine, [collection], evidence=evidence)


def _replace_snapshot_from_box(engine, collection_box, *, evidence, _validated_evidence: bool = False):
    collection = collection_box[0]
    if not _validated_evidence and evidence != validate_collection(collection):
        raise RuntimeError("DIVIDEND_COLLECTION_PROOF_DIFFERS")
    rows = (
        list(collection.rows)
        if _validated_evidence
        else canonical_dividend_rows(collection.rows)
    )
    manifest = {"schema": "probiga.dividend-source-snapshot.v1", "source_identity": SOURCE_IDENTITY,
                "observed_at": collection.observed_at.isoformat(), "requested_codes": list(collection.requested_codes),
                "empty_codes": list(collection.empty_codes), "pagination": collection.pagination,
                "collection": evidence, "members": [[row["event_id"], row["data_version"]] for row in rows],
                "source_members": [[row["event_id"], row["data_version"]] for row in collection.source_rows]}
    manifest_json = _canonical_json(manifest)
    if len(manifest_json.encode("utf8")) > 32 * 1024 * 1024:
        raise RuntimeError("DIVIDEND_SNAPSHOT_EXCEEDS_STORAGE")
    batch_id = _digest(manifest)
    observed_at = collection.observed_at.replace(tzinfo=None)
    result = {"batch_id": batch_id, "manifest_hash": batch_id, "row_count": len(rows),
              "row_hash": _digest_json_array(_canonical_json(row) for row in rows),
              "scope_code_count": len(collection.requested_codes), "scope_code_set_hash": code_set_hash(collection.requested_codes)}
    columns = (*ROW_COLUMNS, "batch_id", "received_at", "etl_sync_at")
    sql = f"INSERT INTO sm_dividend ({','.join(columns)}) VALUES ({','.join(':'+c for c in columns)})"
    updates = [col for col in columns if col != "event_id"]
    # Persist immutable content-addressed audit revisions in independent batches
    # before the serving snapshot commit so a mid-run restart keeps completed
    # batches and skips them via contiguous PK range scans on retry.
    with engine.connect() as connection:
        existing_current = dict(
            connection.execute(text("SELECT event_id, data_version FROM sm_dividend")).tuples().all()
        )
    new_revisions = sorted(
        (
            r for r in collection.source_rows
            if existing_current.get(r["event_id"]) != r["data_version"]
        ),
        key=lambda r: (r["event_id"], r["data_version"]),
    )
    del existing_current
    for offset in range(0, len(new_revisions), 4000):
        window = new_revisions[offset:offset + 4000]
        pairs = [(r["event_id"], r["data_version"]) for r in window]
        with engine.connect() as read_conn:
            existing_revisions = _query_existing_revision_pairs(read_conn, pairs)
        missing_rows = [
            {
                "event_id": r["event_id"], "source_hash": r["data_version"],
                "source_payload_json": r["source_payload_json"], "first_received_at": observed_at,
            }
            for r in window
            if (r["event_id"], r["data_version"]) not in existing_revisions
        ]
        for ins_offset in range(0, len(missing_rows), 500):
            with engine.begin() as chunk_conn:
                _insert_retained(
                    chunk_conn,
                    "sm_dividend_source_revision",
                    ("event_id", "source_hash", "source_payload_json", "first_received_at"),
                    missing_rows[ins_offset:ins_offset + 500],
                    ("event_id", "source_hash"),
                )
    del new_revisions
    with engine.begin() as connection:
        if connection.dialect.name == "sqlite":
            sql += " ON CONFLICT(event_id) DO UPDATE SET " + ",".join(c + "=excluded." + c for c in updates)
        else:
            sql += " ON DUPLICATE KEY UPDATE " + ",".join(c + "=VALUES(" + c + ")" for c in updates)
        # Re-read inside the serving transaction so unchanged-row metadata updates
        # and full upserts remain atomic with sm_dividend_source_snapshot.
        existing_current = dict(
            connection.execute(text("SELECT event_id, data_version FROM sm_dividend")).tuples().all()
        )
        unchanged_ids = [
            r["event_id"] for r in rows if existing_current.get(r["event_id"]) == r["data_version"]
        ]
        changed_rows = [
            r for r in rows if existing_current.get(r["event_id"]) != r["data_version"]
        ]
        del existing_current
        for offset in range(0, len(unchanged_ids), 500):
            chunk_ids = unchanged_ids[offset:offset + 500]
            placeholders = ",".join(f":id_{i}" for i in range(len(chunk_ids)))
            params = {"batch_id": batch_id, "observed_at": observed_at}
            params.update({f"id_{i}": eid for i, eid in enumerate(chunk_ids)})
            connection.execute(
                text(
                    "UPDATE sm_dividend SET batch_id=:batch_id,received_at=:observed_at,etl_sync_at=:observed_at "
                    f"WHERE event_id IN ({placeholders})"
                ),
                params,
            )
        for offset in range(0, len(changed_rows), 500):
            batch_rows = [
                {**row, "batch_id": batch_id, "received_at": observed_at, "etl_sync_at": observed_at}
                for row in changed_rows[offset:offset + 500]
            ]
            connection.execute(text(sql), batch_rows)
        _insert_retained(connection, "sm_dividend_source_snapshot", ("batch_id", "observed_at", "manifest_json", "manifest_hash"),
                         [{"batch_id": batch_id, "observed_at": observed_at, "manifest_json": manifest_json, "manifest_hash": batch_id}], ("batch_id",))
        # Release collection and all staging copies before _validate_persisted_batch
        # reads the committed scope back so peak RSS stays well below the cgroup limit.
        collection_box.clear()
        del collection, rows, unchanged_ids, changed_rows, manifest, manifest_json
        gc.collect()
        # Validate once before commit so any tampering/mismatch rolls back atomically;
        # scheduler_validation independently replays post-commit on a fresh connection.
        _validate_persisted_batch(connection, batch_id, evidence)
    return result


def _validate_persisted_batch(connection, batch_id, evidence, *, verify_rows: bool = True):
    stored = connection.execute(text("SELECT manifest_json,manifest_hash FROM sm_dividend_source_snapshot WHERE batch_id=:batch_id"), {"batch_id": batch_id}).mappings().first()
    if stored is None:
        raise RuntimeError("DIVIDEND_SNAPSHOT_AUDIT_MISSING")
    manifest_hash = stored["manifest_hash"]
    manifest = json.loads(stored["manifest_json"])
    del stored
    if _digest(manifest) != batch_id or manifest_hash != batch_id or manifest["collection"] != evidence:
        raise RuntimeError("DIVIDEND_SNAPSHOT_AUDIT_DIFFERS")
    if not verify_rows:
        row_count = int(connection.execute(
            text("SELECT COUNT(*) FROM sm_dividend WHERE batch_id=:batch_id"),
            {"batch_id": batch_id},
        ).scalar() or 0)
        if row_count != int(evidence["row_count"]):
            raise RuntimeError("DIVIDEND_PERSISTED_SCOPE_DIFFERS")
        return manifest
    rows = canonical_dividend_rows(_read_scope(connection, batch_id))
    if len(rows) != evidence["row_count"] or _digest_json_array(_canonical_json(row) for row in rows) != evidence["row_hash"]:
        raise RuntimeError("DIVIDEND_PERSISTED_SCOPE_DIFFERS")
    if [[r["event_id"], r["data_version"]] for r in rows] != manifest["members"]:
        raise RuntimeError("DIVIDEND_SNAPSHOT_MEMBERS_DIFFERS")
    expected_pairs_ordered = [(r["event_id"], r["data_version"]) for r in rows]
    expected_hashes = {
        (r["event_id"], r["data_version"]): hashlib.sha256(r["source_payload_json"].encode("utf8")).hexdigest()
        for r in rows
    }
    observed_hashes = _query_revision_hashes(connection, expected_pairs_ordered)
    if observed_hashes != expected_hashes:
        raise RuntimeError("DIVIDEND_RETAINED_SOURCE_REVISION_DIFFERS")
    del expected_pairs_ordered, expected_hashes, observed_hashes
    rows_by_pair = {(r["event_id"], r["data_version"]): r for r in rows}
    source_rows = []
    members = manifest["source_members"]
    if len(members) != manifest["pagination"]["source_count"] or len({tuple(pair) for pair in members}) != len(members):
        raise RuntimeError("DIVIDEND_SOURCE_MEMBER_SET_INVALID")
    extra_members = []
    for pair in members:
        key = (pair[0], pair[1])
        row = rows_by_pair.get(key)
        if row is None:
            extra_members.append(key)
            continue
        source_rows.append(row)
    if extra_members:
        extra_retained = _query_revision_payloads(connection, sorted(extra_members))
        if {(r["event_id"], r["source_hash"]) for r in extra_retained} != set(extra_members):
            raise RuntimeError("DIVIDEND_SOURCE_REVISION_MISSING")
        for stored_row in extra_retained:
            restored = normalize_native_row(json.loads(stored_row["source_payload_json"]))
            if (restored["event_id"], restored["data_version"]) != (stored_row["event_id"], stored_row["source_hash"]):
                raise RuntimeError("DIVIDEND_SOURCE_REVISION_HASH_DIFFERS")
            source_rows.append(restored)
    del rows_by_pair, members
    requested = tuple(manifest["requested_codes"])
    source_codes = {r["stock_code"] for r in source_rows}
    empty = tuple(sorted(set(requested) - source_codes))
    replayed = DividendCollection(requested, tuple(sorted(set(requested) & source_codes)), empty,
                                   tuple(rows), manifest["pagination"], datetime.fromisoformat(manifest["observed_at"]), tuple(source_rows))
    del rows, source_rows
    gc.collect()
    if (manifest.get("source_identity") != SOURCE_IDENTITY or list(empty) != manifest["empty_codes"]
        or validate_collection(replayed, _precanonicalized=True) != evidence):
        raise RuntimeError("DIVIDEND_SNAPSHOT_SOURCE_ACCOUNTING_DIFFERS")
    return manifest


def validate_receipt_source_proof(payload):
    """Pure machine gate; DB replay independently verifies the actual source."""
    if (payload.get("schema") != RECEIPT_SCHEMA or payload.get("status") != "PASS"
        or payload.get("provider") != PROVIDER_ID or payload.get("source_identity") != SOURCE_IDENTITY
        or payload.get("acquisition_status") != "COMPLETE"):
        raise RuntimeError("DIVIDEND_RECEIPT_SOURCE_IDENTITY_DIFFERS")
    evidence = payload["collection"]
    deferred = evidence.get("deferred_event_count")
    deferred_codes = evidence.get("deferred_code_count")
    if (evidence.get("cutoff_date") != payload.get("sync_date")
        or type(deferred) is not int or deferred < 0
        or type(deferred_codes) is not int or not 0 <= deferred_codes <= deferred
        or deferred_codes > evidence["nonempty_code_count"]
        or not re.fullmatch(r"[0-9a-f]{64}", str(evidence.get("deferred_event_set_hash") or ""))):
        raise RuntimeError("DIVIDEND_RECEIPT_CUTOFF_ACCOUNTING_DIFFERS")
    summary = payload["pagination_summary"]
    count = summary.get("source_count")
    if (summary.get("schema") != "probiga.dividend-pagination-summary.v1" or summary.get("complete_passes") != 2
        or type(count) is not int or not 1 <= count <= MAX_PAGES * PAGE_SIZE
        or summary.get("page_count") != (count+PAGE_SIZE-1)//PAGE_SIZE
        or not isinstance(summary.get("passes"), list) or len(summary["passes"]) != 2
        or not re.fullmatch(r"[0-9a-f]{64}", str(summary.get("snapshot_row_hash") or ""))):
        raise RuntimeError("DIVIDEND_RECEIPT_PAGINATION_SUMMARY_INVALID")
    for item in summary["passes"]:
        if (item.get("source_count") != count or item.get("page_count") != summary["page_count"]
            or any(not re.fullmatch(r"[0-9a-f]{64}", str(item.get(k) or "")) for k in ("event_set_hash", "page_manifest_hash"))):
            raise RuntimeError("DIVIDEND_RECEIPT_PAGINATION_SUMMARY_INVALID")
    if evidence["row_count"] + deferred > count:
        raise RuntimeError("DIVIDEND_RECEIPT_CUTOFF_ACCOUNTING_DIFFERS")
    if summary["passes"][0]["event_set_hash"] != summary["passes"][1]["event_set_hash"]:
        raise RuntimeError("DIVIDEND_NATIVE_COMPLETE_PASSES_DIFFER")
    if evidence.get("pagination_hash") != summary.get("full_proof_hash"):
        raise RuntimeError("DIVIDEND_RECEIPT_PAGINATION_HASH_DIFFERS")
    quality = payload["source_quality"]
    missing = quality.get("missing_events")
    if (quality != evidence.get("source_quality") or not isinstance(missing, list)
        or quality.get("missing_event_count") != len(missing)
        or quality.get("missing_event_manifest_hash") != _digest(missing)
        or quality.get("status") != ("SOURCE_FIELDS_MISSING" if missing else "COMPLETE")):
        raise RuntimeError("DIVIDEND_RECEIPT_SOURCE_QUALITY_DIFFERS")
    ids = []
    for item in missing:
        if (not re.fullmatch(r"[0-9a-f]{64}", str(item.get("event_id") or ""))
            or not item.get("fields") or len(set(item["fields"])) != len(item["fields"])
            or set(item["fields"]) - {"dividend_plan", "assign_progress"}):
            raise RuntimeError("DIVIDEND_RECEIPT_SOURCE_QUALITY_INVALID")
        _code(item["stock_code"])
        _day(item["report_period"])
        ids.append(item["event_id"])
    if ids != sorted(set(ids)) or len(ids) > evidence["row_count"]:
        raise RuntimeError("DIVIDEND_RECEIPT_SOURCE_QUALITY_INVALID")
    database = payload["database"]
    if (not re.fullmatch(r"[0-9a-f]{64}", str(database.get("batch_id") or ""))
        or database.get("batch_id") != database.get("manifest_hash")):
        raise RuntimeError("DIVIDEND_RECEIPT_RETAINED_SNAPSHOT_MISSING")


def pagination_summary(proof):
    validate_pagination(proof)
    return {"schema": "probiga.dividend-pagination-summary.v1", "complete_passes": 2,
            "source_count": proof["source_count"], "page_count": proof["passes"][0]["page_count"],
            "full_proof_hash": _digest(proof), "snapshot_row_hash": proof["snapshot_row_hash"],
            "passes": [{"source_count": item["source_count"], "page_count": item["page_count"],
                        "event_set_hash": item["event_set_hash"], "page_manifest_hash": _digest(item["page_receipts"])} for item in proof["passes"]]}


def run_sync(engine, *, now=None, provider=None):
    current = (now or datetime.now(SHANGHAI)).replace(microsecond=0)
    current = current.replace(tzinfo=SHANGHAI) if current.tzinfo is None else current.astimezone(SHANGHAI)
    schema = validate_runtime_schema(engine)
    universe = load_authoritative_universe(engine, as_of=current.date().isoformat(), known_at=current)
    collection = collect_snapshot(universe.codes, provider=provider or EastmoneyDividendProvider(),
                                  as_of=universe.as_of, observed_at=current)
    evidence = validate_collection(collection, _precanonicalized=True)
    pag_summary = pagination_summary(collection.pagination)
    collection_box = [collection]
    del collection
    database = _replace_snapshot_from_box(
        engine,
        collection_box,
        evidence=evidence,
        _validated_evidence=True,
    )
    return _receipt({"schema": RECEIPT_SCHEMA, "status": "PASS", "sync_date": universe.as_of,
                     "provider": PROVIDER_ID, "executor_owner": "linux_provider", "acquisition_status": "COMPLETE",
                     "source_quality": evidence["source_quality"], "collection": evidence, "database": database,
                     "source_identity": SOURCE_IDENTITY, "pagination_summary": pag_summary, "schema_hash": schema["schema_hash"],
                     "catalog": {"batch_id": universe.catalog_batch_id, "manifest_hash": universe.catalog_manifest_hash,
                                 "member_set_hash": universe.catalog_member_set_hash, "captured_at": universe.catalog_captured_at,
                                 "target_code_set_hash": universe.code_set_hash}})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    if not args.execute:
        print(_canonical_json(_receipt({"schema": RECEIPT_SCHEMA, "status": "DRY_RUN", "provider": PROVIDER_ID})))
        return 0
    try:
        load_project_env()
        engine = create_tool_engine()
        try:
            result = run_sync(engine)
        finally:
            engine.dispose()
    except Exception as exc:
        print(_canonical_json(_receipt({"schema": RECEIPT_SCHEMA, "status": "DATA_BLOCKED", "provider": PROVIDER_ID,
                                       "error_type": type(exc).__name__, "error": str(exc)[:600]})), flush=True)
        return 2
    print(_canonical_json(result), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
