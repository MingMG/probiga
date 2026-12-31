"""Current THS members with exact native totals and atomic per-index publication."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import sys
import re
import threading
import time
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

import pandas as pd
import requests
from bs4 import BeautifulSoup
from sqlalchemy import bindparam, text

from biz.stock_info.ths_catalog import (PublicReader, INDEX_PATTERN, STOCK_CONCEPT_URL, _valid_text,
                                        identity_hash, parse_stock_concept_bindings)
from server.common.mysql_lock import mysql_named_lock
from server.common.authoritative_market_clock import authoritative_closed_trade_date
from server.common.acquisition_shards import AcquisitionShards
from server.common.kline_data import get_kline_engine


def _source_inventory(records, expected: int, *, source: str):
    if type(expected) is not int or not 0 <= expected <= 6000 or len(records) > expected:
        raise RuntimeError("THS native member raw inventory count differs")
    rows, raw = {}, []
    for code, name in records:
        if not re.fullmatch(r"[0234689][0-9]{5}", code) or not _valid_text(name):
            raise RuntimeError("THS native member identity invalid")
        row = {"stock_code": code, "short_name": name}
        if code in rows and rows[code] != row:
            raise RuntimeError(f"THS native member conflicting duplicate: {code}")
        rows[code] = row
        raw.append([code, name])
    proof = {"source": source, "expected_raw_record_count": expected,
             "raw_record_count": len(raw), "unique_security_count": len(rows),
             "duplicate_record_count": len(raw) - len(rows), "raw_inventory": raw}
    return rows, {**proof, "raw_inventory_sha256": result_hash(proof)}


def parse_rank_page(content: str, index_code: str, order: str, limit: int, *, prices=None):
    callback = f"quotebridge_v2_blockrank_{index_code}_8_{order}{limit}"
    match = re.fullmatch(re.escape(callback) + r"\((\{.*\})\);?\s*", content.strip(), re.S)
    if match is None:
        raise RuntimeError(f"THS native member response identity differs: {index_code}")
    payload = json.loads(match.group(1))
    block, items = payload.get("block"), payload.get("items")
    if not isinstance(block, dict) or not isinstance(items, list):
        raise RuntimeError(f"THS native member payload missing: {index_code}")
    total = block.get("subcodeCount")
    if type(total) is not int or not 0 <= total <= 6000 or len(items) > limit:
        raise RuntimeError(f"THS native member total invalid or unsupported: {index_code}")
    records = []
    for item in items:
        if not isinstance(item, dict):
            raise RuntimeError(f"THS native member row invalid: {index_code}")
        code, name = str(item.get("5") or ""), str(item.get("55") or "").strip()
        records.append((code, name))
        if prices is not None:
            prices[code] = [item.get(key) for key in ("6", "7", "8", "9", "10")]
    rows, proof = _source_inventory(records, total, source=f"native_rank:{index_code}:8:{order}{limit}")
    return total, rows, proof


def parse_full_members(content: str, index_code: str, *, as_of: str, allow_header=False):
    """Read the native dated directory, including members without quotes."""
    soup = BeautifulSoup(content, "html.parser")
    title = soup.title.get_text() if soup.title else ""
    native_title = re.fullmatch(r"(.+)\((88\d{4})\) 最新动态_F10_同花顺金融服务网", title)
    total = re.search(r"概念股数量[：:]\s*(\d+)家", soup.get_text(" ", strip=True))
    embedded = re.findall(r'''<div\b[^>]*\bid=['"]concept_data['"][^>]*>(.*?)</div>''', content, re.S)
    if not native_title or native_title.group(2) != index_code or total is None:
        raise RuntimeError(f"THS native full member identity differs: {index_code}")
    if allow_header and "concept_data" not in content and 0 < int(total.group(1)) <= 3000:
        return int(total.group(1)), None, None
    if len(embedded) != 1:
        raise RuntimeError(f"THS native full member identity differs: {index_code}")
    result = json.loads(embedded[0]).get("result")
    if not isinstance(result, dict) or result.get("report") != as_of:
        raise RuntimeError(f"THS native full member date differs: {index_code}")
    series = result.get("listdata")
    if not isinstance(series, dict) or set(series) != {as_of} or not isinstance(series[as_of], list):
        raise RuntimeError(f"THS native full member dated list differs: {index_code}")
    records = []
    for raw in series[as_of]:
        if not isinstance(raw, list) or len(raw) != 8:
            raise RuntimeError(f"THS native full member row differs: {index_code}")
        code, name = str(raw[0]), str(raw[1]).strip()
        records.append((code, name))
    expected = int(total.group(1))
    rows, proof = _source_inventory(records, expected, source=f"dated_f10:{index_code}:{as_of}")
    return expected, rows, proof


class _StaleRanking(RuntimeError):
    pass


def _confirm_live_close(prices, as_of):
    """An undated live ranking needs the current closed session's exact price vector."""
    with get_kline_engine().connect() as conn:
        rows = conn.execute(text(
            "SELECT /*+ MAX_EXECUTION_TIME(4000) */ stock_code,pre_close,open,high,low,close "
            "FROM sm_stock_kline WHERE k_type=1 AND adjust_type=0 AND trade_date=:day "
            "AND quality_status IN ('VERIFIED','SOURCE_VERIFIED','QMT_ATTESTED') "
            "AND permission_status='SUPPORTED' AND stock_code IN :codes"
        ).bindparams(bindparam("codes", expanding=True)), {"day": as_of, "codes": sorted(prices)}).all()
    try:
        supplied = {code: tuple(Decimal(str(value)) for value in fields) for code, fields in prices.items()
                    if fields[1:] != [""] * 4}
    except InvalidOperation as exc:
        raise RuntimeError("THS incomplete quote in native live ranking") from exc
    if (not supplied or len(rows) != len(supplied)
            or supplied != {row[0]: tuple(Decimal(str(v)) for v in row[1:]) for row in rows}):
        raise _StaleRanking("THS native ranking date lacks exact official daily prices")


def _unquoted_candidates(engine, saved, day):
    """Only verified sibling partitions can identify a bounded set of unquoted candidates."""
    if not saved:
        return {}
    with engine.connect() as conn:
        codes = set(conn.execute(text(
            "SELECT /*+ MAX_EXECUTION_TIME(4000) */ DISTINCT c.stock_code FROM si_concept_constituent_ths c "
            "LEFT JOIN si_all_code a ON a.stock_code=c.stock_code WHERE c.query_type='index_code' "
            "AND c.query_key IN :keys AND c.etl_sync_at>=:day AND a.stock_code IS NULL LIMIT 9"
        ).bindparams(bindparam("keys", expanding=True)), {"keys": sorted(saved), "day":day}).scalars())
    if not codes or len(codes) > 8:
        return {}
    with get_kline_engine().connect() as conn:
        codes -= set(conn.execute(text(
            "SELECT /*+ MAX_EXECUTION_TIME(3000) */ stock_code FROM sm_stock_kline WHERE stock_code IN :codes "
            "AND trade_date=:day AND k_type=1 AND adjust_type=0"
        ).bindparams(bindparam("codes", expanding=True)), {"codes":sorted(codes), "day":day}).scalars())
    found = {}
    for idx, part in sorted(saved.items()):
        if part["source_trade_date"] != day or str(part["observed_at"])[:10] != day:
            continue
        for member in part["members"]:
            code = member["stock_code"]
            if code in codes:
                found.setdefault(code, (idx, member["short_name"], part["raw_inventory_sha256"]))
    return found


def _stock_bindings(content, code, name):
    doc = BeautifulSoup(content, "html.parser")
    if (not doc.title or not doc.title.get_text().startswith(f"{name}({code}) ")
            or not doc.select_one('#F001[value="A"]') or not doc.select_one("#stockName")
            or doc.select_one("#stockName").get("value") != name
            or not re.search(r"最新价[：:]\s*--\s*涨跌幅[：:]\s*--", doc.get_text(" ", strip=True))):
        return {}
    return parse_stock_concept_bindings(content, code)


def _linked_members(index, day, expected, full, dated, links):
    records = dated["raw_inventory"] + [[item["code"], item["name"]] for item in links]
    if len(records) != expected:
        raise RuntimeError(f"THS stock links do not complete the native total: {index}")
    members, proof = _source_inventory(records, expected, source=f"linked_f10:{index}:{day}")
    if len(members) != expected or not set(full) < set(members):
        raise RuntimeError(f"THS conflicting stock links: {index}")
    proof.pop("raw_inventory_sha256")
    proof["links"] = links
    proof["raw_inventory_sha256"] = result_hash(proof)
    return _collection(index, day, expected, members, proof, [dated, proof])


def collect_members(index_code: str, *, as_of: str, fetch=None, directory_fetch=None,
                    stock_links=None) -> dict[str, Any]:
    if not INDEX_PATTERN.fullmatch(index_code):
        raise ValueError("THS member index must be one native six-digit index")
    directory_url = f"https://basic.10jqka.com.cn/48/{index_code}/"
    directory = None
    if directory_fetch is not None:
        content = directory_fetch(directory_url)
        directory = parse_full_members(content, index_code, as_of=as_of, allow_header=True)
        total, full, proof = directory
        if proof and proof["raw_record_count"] == total and not proof["duplicate_record_count"]:
            return _collection(index_code, as_of, total, full, proof, [proof])
        if full and stock_links and not proof["duplicate_record_count"] and 0 < total-len(full) <= 8:
            links = stock_links(index_code, full)
            if links:
                return _linked_members(index_code, as_of, total, full, proof, links)
    fetch = fetch or PublicReader()
    prices = {}
    def page(order, limit, *, capture=False):
        url = f"https://d.10jqka.com.cn/v2/blockrank/{index_code}/8/{order}{limit}.js"
        if capture:
            prices.clear()
        return parse_rank_page(fetch(url), index_code, order, limit, prices=prices if capture else None)
    if directory is None:
        expected, rows, primary = page("d", 15, capture=True)
    else:
        expected = directory[0]
    if directory is not None or expected > 15:
        total, rows, primary = page("d", min(3000, ((expected + 14) // 15) * 15), capture=True)
        if total != expected:
            raise RuntimeError(f"THS native member total changed: {index_code}")
    proofs = [primary]
    if directory is not None and directory[1] is None and len(rows) != expected:
        raise RuntimeError(f"THS undated ranking incomplete: {index_code}")
    if directory is not None and len(rows) == expected:
        now = datetime.now()
        if now.date().isoformat() != as_of or now.hour < 15:
            raise RuntimeError("THS undated ranking is not historical evidence")
        full = directory[1]
        unquoted = {code for code, values in prices.items() if values[1:] == [""] * 4}
        stale = False
        if full is None:
            try:
                _confirm_live_close(prices, as_of)
            except _StaleRanking:
                stale = True
        elif (full and not directory[2]["duplicate_record_count"] and set(full) < set(rows)
              and set(rows) - set(full) <= unquoted):
            proofs.append(directory[2])
        else:
            raise RuntimeError(f"THS native member unique inventories disagree: {index_code}")
        if stale or unquoted:
            limit = min(3000, ((expected + 14) // 15) * 15)
            total, alternate, proof = page("a", limit, capture=stale)
            if total != expected or alternate != rows:
                raise RuntimeError(f"THS native unquoted member identities differ: {index_code}")
            if stale:
                # A cached ranking may still reflect intraday prices. Its ordering
                # corroborates identities only; the selected snapshot must match every close.
                if unquoted != {code for code, values in prices.items() if values[1:] == [""] * 4}:
                    raise RuntimeError(f"THS native ranking quote coverage differs: {index_code}")
                _confirm_live_close(prices, as_of)
                primary = proof
            proofs.append(proof)
        evidence = {"trade_date": as_of, "header_total": expected, "index_code": index_code,
                    "directory_sha256": hashlib.sha256(content.encode("utf8", "surrogatepass")).hexdigest(),
                    "prices": prices, "header_only": full is None, "unquoted": sorted(unquoted)}
        primary["rank_evidence"] = evidence
        primary.pop("raw_inventory_sha256")
        primary["raw_inventory_sha256"] = result_hash(primary)
        return _collection(index_code, as_of, expected, rows, primary, proofs)
    if directory is not None or primary["raw_record_count"] < expected or primary["duplicate_record_count"]:
        # The native quote ranking excludes members without quotations and
        # caps large lists. The provider's dated F10 directory covers these
        # identities. Both native totals must agree; the exact union, never a
        # row threshold or an assumed missing stock, controls publication.
        total, full, proof = directory or parse_full_members(fetch(directory_url), index_code, as_of=as_of)
        if total != expected:
            raise RuntimeError(f"THS native member totals disagree: {index_code}")
        proofs.append(proof)
        if primary["raw_record_count"] == expected:
            if set(full) != set(rows):
                raise RuntimeError(f"THS native member unique inventories disagree: {index_code}")
        elif proof["raw_record_count"] == expected:
            if not set(rows) <= set(full):
                raise RuntimeError(f"THS native member unique inventories disagree: {index_code}")
            primary = proof
        else:
            # Some native descending caches omit a duplicate source record.
            # The opposite bounded bulk ordering must independently return
            # the entire declared raw inventory and the dated F10 identities.
            rounded = min(3000, ((expected + 14) // 15) * 15)
            # Native per-size caches can disagree about the duplicate raw
            # record. These three bounded views are the same provider and
            # inventory, not fabricated missing identities or a row floor.
            views = list(dict.fromkeys([("a", rounded), ("a", 3000), ("d", 3000)]))
            for order, limit in views:
                total, alternate, alternate_proof = page(order, limit)
                if total != expected:
                    raise RuntimeError(f"THS native member total changed: {index_code}")
                if alternate_proof["raw_record_count"] == expected:
                    if set(alternate) != set(full):
                        raise RuntimeError(f"THS native member unique inventories disagree: {index_code}")
                    rows, primary = alternate, alternate_proof
                    proofs.append(alternate_proof)
                    break
            else:
                # The native counter can be stale. Accept the dated F10
                # inventory when it independently agrees with the bulk list.
                if full and set(full) == set(rows):
                    primary = proof
                else:
                    raise RuntimeError(f"THS native member unique inventories disagree: {index_code}")
        for code, row in full.items():
            # F10 retains the close's short name (including XD/XR prefixes).
            # The native stock code binds membership; use the current quote
            # name where present, and the directory name for unquoted members.
            rows.setdefault(code, row)
    return _collection(index_code, as_of, expected, rows, primary, proofs)


def _collection(index_code, as_of, expected, rows, primary, proofs):
    if (not rows and expected > 0
            or len(rows) != primary["unique_security_count"]):
        raise RuntimeError(f"THS native members incomplete: {index_code}: expected={expected}, received={len(rows)}")
    return {"index_code": index_code, "expected_count": len(rows),
            "expected_raw_record_count": expected,
            "raw_record_count": primary["raw_record_count"],
            "unique_security_count": len(rows),
            "duplicate_record_count": primary["duplicate_record_count"],
            "raw_inventory_sha256": primary["raw_inventory_sha256"],
            "source_proofs": proofs,
            "members": [rows[code] for code in sorted(rows)],
            "member_set_hash": identity_hash(rows), "source_trade_date": as_of,
            "observed_at": datetime.now().replace(microsecond=0)}


def publish_members(engine, collection: dict[str, Any], *, concept_code: str) -> int:
    validate_collection(collection)
    index = collection["index_code"]
    records = collection["members"]
    if (not INDEX_PATTERN.fullmatch(index) or not re.fullmatch(r"[0-9]{6}", concept_code)
        or len(records) != collection["expected_count"]
        or len({row["stock_code"] for row in records}) != len(records)
        or identity_hash(row["stock_code"] for row in records) != collection["member_set_hash"]):
        raise RuntimeError("THS member publication proof differs")
    with mysql_named_lock(engine, f"probiga.ths.members.{index}", timeout_seconds=30) as conn:
        if conn.in_transaction():
            conn.commit()
        with conn.begin():
            conn.execute(text("DELETE FROM si_concept_constituent_ths "
                              "WHERE (query_type='index_code' AND query_key=:index) "
                              "OR (query_type='concept_code' AND query_key=:concept)"),
                         {"index": index, "concept": concept_code})
            if records:
                frame = pd.DataFrame(records).assign(query_type="index_code", query_key=index,
                                                     etl_sync_at=collection["observed_at"])
                frame.to_sql("si_concept_constituent_ths", conn, if_exists="append", index=False,
                             chunksize=500, method="multi")
            stored = [dict(row) for row in conn.execute(text(
                "SELECT stock_code,short_name FROM si_concept_constituent_ths "
                "WHERE query_type='index_code' AND query_key=:index ORDER BY stock_code"
            ), {"index": index}).mappings()]
            if stored != records:
                raise RuntimeError(f"THS member persisted content differs: {index}")
    return len(records)


def validate_collection(collection):
    """A checkpoint must retain a complete raw source and its exact projection."""
    proofs, verified = collection.get("source_proofs"), []
    if not isinstance(proofs, list) or not proofs:
        raise RuntimeError("THS member source inventory proof missing")
    index = collection["index_code"]
    directory = f"dated_f10:{index}:{collection['source_trade_date']}"
    for proof in proofs:
        source = proof["source"]
        if (source not in (directory, f"linked_f10:{index}:{collection['source_trade_date']}")
                and not re.fullmatch(rf"native_rank:{re.escape(index)}:8:[ad]\d+", source)
                or proof["expected_raw_record_count"] != collection["expected_raw_record_count"]):
            raise RuntimeError("THS member source identity or total differs")
        records = proof.get("raw_inventory")
        if not isinstance(records, list):
            raise RuntimeError("THS raw member inventory missing")
        rows, observed = _source_inventory(records, proof["expected_raw_record_count"], source=proof["source"])
        if source.startswith("linked_f10:"):
            observed.pop("raw_inventory_sha256")
            observed["links"] = proof["links"]
            observed["raw_inventory_sha256"] = result_hash(observed)
        if "rank_evidence" in proof:
            evidence = proof["rank_evidence"]
            if (evidence["trade_date"] != collection["source_trade_date"] or evidence["index_code"] != index
                    or evidence["header_total"] != len(rows) or len(rows) != proof["expected_raw_record_count"]
                    or not source.startswith(f"native_rank:{index}:8:")
                    or not re.fullmatch(r"[a-f0-9]{64}", evidence["directory_sha256"])
                    or type(evidence["header_only"]) is not bool
                    or any(not isinstance(v,list) or len(v) != 5 for v in evidence["prices"].values())
                    or set(evidence["prices"]) != set(rows)
                    or sorted(k for k,v in evidence["prices"].items() if v[1:] == [""]*4) != evidence["unquoted"]):
                raise RuntimeError("THS member ranking evidence differs")
            observed.pop("raw_inventory_sha256")
            observed["rank_evidence"] = evidence
            observed["raw_inventory_sha256"] = result_hash(observed)
        if observed != proof:
            raise RuntimeError("THS raw member inventory proof differs")
        verified.append((proof, rows))
    primary = next(((proof, rows) for proof, rows in verified
                    if proof["raw_inventory_sha256"] == collection.get("raw_inventory_sha256")), None)
    if primary is None:
        raise RuntimeError("THS complete raw member inventory missing")
    proof, rows = primary
    if proof["source"].startswith("linked_f10:"):
        links = proof["links"]
        dated = [p for p,r in verified if p["source"] == directory and r and not p["duplicate_record_count"]]
        if (len(dated) != 1 or not 1 <= len(links) <= 8 or len(rows) != proof["expected_raw_record_count"]
                or proof["raw_inventory"] != dated[0]["raw_inventory"] + [[v["code"], v["name"]] for v in links]
                or len({v["cid"] for v in links}) != 1 or any(
                    v["index"] != index or not re.fullmatch(r"\d{6}", v["cid"])
                    or v["anchor"] == index or not INDEX_PATTERN.fullmatch(v["anchor"])
                    or not re.fullmatch(r"[0-9a-f]{64}", v["anchor_sha256"])
                    or not re.fullmatch(r"[0-9a-f]{64}", v["page_sha256"])
                    or v["received"][:10] != collection["source_trade_date"]
                    or v["received"] > datetime.fromisoformat(str(collection["observed_at"])).isoformat()
                    for v in links)):
            raise RuntimeError("THS stock profile identity or coverage differs")
    if evidence := proof.get("rank_evidence"):
        ascending = proof["source"].startswith(f"native_rank:{index}:8:a")
        opposite = "d" if ascending else "a"
        if (ascending or evidence["unquoted"]) and not any(
                p["source"].startswith(f"native_rank:{index}:8:{opposite}") and r == rows for p,r in verified):
            raise RuntimeError("THS unquoted members lack an independent native ranking")
        observed = datetime.fromisoformat(str(collection["observed_at"]))
        if observed.date().isoformat() != evidence["trade_date"] or observed.hour < 15:
            raise RuntimeError("THS native ranking observed outside its closed session")
        if not evidence["header_only"] and not any(
                p["source"] == directory and not p["duplicate_record_count"] and r and set(r) < set(rows)
                and set(rows) - set(r) <= set(evidence["unquoted"]) for p,r in verified):
            raise RuntimeError("THS unquoted members lack a dated directory")
    if proof["raw_record_count"] < proof["expected_raw_record_count"]:
        if (not rows or proof["source"] != directory
                or not any(p["source"].startswith("native_rank:") and set(r) == set(rows)
                           for p, r in verified)):
            raise RuntimeError("THS short directory lacks independent ranking confirmation")
    members = collection["members"]
    known_rows = {(code, name) for item, _ in verified for code, name in item["raw_inventory"]}
    if (collection.get("expected_raw_record_count") != proof["expected_raw_record_count"]
            or any(collection.get(key) != proof[key] for key in (
                "raw_record_count", "unique_security_count", "duplicate_record_count"))
            or len(members) != collection["expected_count"] or len(members) != len(rows)
            or {row["stock_code"] for row in members} != set(rows)
            or identity_hash(rows) != collection.get("member_set_hash")
            or any((row["stock_code"], row["short_name"]) not in known_rows for row in members)):
        raise RuntimeError("THS exact unique member projection differs from native records")


RESULT_SCHEMA = "probiga.ths-members-collection.v1"


def result_hash(payload):
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True,
                                   separators=(",", ":")).encode("utf8")).hexdigest()


def _retryable_member_source_error(error: Exception) -> bool:
    """Retry transport failures, never incomplete identities or totals."""
    cause = error
    for _ in range(8):
        if isinstance(cause, (requests.Timeout, requests.ConnectionError)):
            return True
        if isinstance(cause, requests.HTTPError):
            return getattr(cause.response, "status_code", None) in {408, 429, 500, 502, 503, 504}
        cause = cause.__cause__
        if cause is None:
            break
    return False


def _published_root(partitions):
    return result_hash([[index, result_hash(value)] for index, value in sorted(partitions.items())])


def _reuse_published_partitions(engine, records, *, as_of, now):
    """Reuse a completed publication, without claiming its raw source records."""
    expected = {str(row["index_code"]) for row in records}
    catalog_hash = result_hash([[str(row["index_code"]), str(row["concept_code"])] for row in records])
    with engine.connect() as connection:
        tasks = connection.execute(text(
            "SELECT id FROM st_scheduled_tasks WHERE script_path='tools/sync_concept_ths.py' "
            "ORDER BY id LIMIT 2"
        )).scalars().all()
        if len(tasks) != 1:
            return {}
        # Locate a bounded set of audit keys before fetching LONGTEXT output;
        # ordering history must never materialize every old receipt payload.
        identifiers = connection.execute(text(
            "SELECT id FROM st_scheduled_task_history WHERE task_id=:task_id "
            "AND task_type='sync_concept_ths' AND finished_at IS NOT NULL "
            "AND status IN ('success','failed','degraded') ORDER BY id DESC LIMIT 10"
        ), {"task_id": tasks[0]}).scalars().all()
        if not identifiers:
            return {}
        candidates = connection.execute(text(
            "SELECT run_at,finished_at,output FROM st_scheduled_task_history "
            "WHERE id IN :identifiers AND LENGTH(output)<=262144 ORDER BY id DESC"
        ).bindparams(bindparam("identifiers", expanding=True)),
            {"identifiers": identifiers}).mappings().all()
        for candidate in candidates:
            receipts = {}
            for line in str(candidate["output"] or "").splitlines():
                try:
                    value = json.loads(line)
                    if isinstance(value, dict) and value.get("schema") == RESULT_SCHEMA:
                        supplied = value.pop("result_sha256", None)
                        if supplied == result_hash(value):
                            receipts[supplied] = value
                except (ValueError, TypeError):
                    continue
            if len(receipts) != 1:
                continue
            receipt = next(iter(receipts.values()))
            try:
                started = datetime.fromisoformat(str(candidate["run_at"]))
                observed = datetime.fromisoformat(str(receipt["observed_at"]))
                complete, empty = receipt["completed_indices"], receipt["empty_indices"]
                failed = [item["index_code"] for item in receipt["failed_indices"]]
                if (receipt.get("provider") != "ths_native_members"
                    or receipt.get("publication_scope") != "exact_native_index_partition"
                    or receipt.get("status") not in {"COMPLETE", "PARTIAL"}
                    or receipt.get("source_trade_date") != as_of
                    or type(receipt.get("catalog_count")) is not int or receipt["catalog_count"] != len(records)
                    or not isinstance(complete, list) or not isinstance(empty, list)
                    or len(complete) != len(set(complete)) or len(failed) != len(set(failed))
                    or len(empty) != len(set(empty)) or not set(empty) <= set(complete)
                    or set(complete) & set(failed) or set(complete) | set(failed) != expected
                    or bool(failed) != (receipt["status"] == "PARTIAL")
                    or not complete or started.tzinfo or observed.tzinfo
                    or not started <= observed <= now
                    or observed.date().isoformat() < as_of
                    or receipt.get("catalog_sha256", catalog_hash) != catalog_hash):
                    continue
                # New receipts bind every published partition by content. The
                # earlier complete-publication receipt instead binds the exact
                # write window and total rows; it does not contain raw proofs.
                published_count = receipt.get("published_row_count", receipt.get("rows_written"))
                if type(published_count) is not int or published_count < 0:
                    continue
                if "published_row_count" not in receipt and receipt.get("reused_indices"):
                    continue
            except (KeyError, ValueError, TypeError):
                continue
            statement = text(
                "SELECT /*+ MAX_EXECUTION_TIME(20000) */ query_key,stock_code,short_name,etl_sync_at "
                "FROM si_concept_constituent_ths "
                "WHERE query_type='index_code' AND query_key IN :indices "
                "ORDER BY query_key,stock_code LIMIT :row_limit"
            ).bindparams(bindparam("indices", expanding=True))
            partitions = {index: {"members": [], "observed_at": None} for index in complete}
            deadline = time.monotonic() + 60
            valid, total = True, 0
            for offset in range(0, len(complete), 50):
                if time.monotonic() >= deadline:
                    raise TimeoutError("THS published partition readback: total deadline exceeded")
                indices = complete[offset:offset + 50]
                stored = connection.execute(statement, {
                    "indices": indices, "row_limit": 6000 * len(indices) + 1,
                }).mappings().all()
                if len(stored) > 6000 * len(indices):
                    valid = False
                    break
                for row in stored:
                    index, code, name = str(row["query_key"]), row["stock_code"], row["short_name"]
                    try:
                        stamp = datetime.fromisoformat(str(row["etl_sync_at"]))
                    except (ValueError, TypeError):
                        valid = False
                        break
                    partition = partitions[index]
                    stamp_text = stamp.isoformat()
                    if (not isinstance(code, str) or not re.fullmatch(r"[0234689][0-9]{5}", code)
                        or not isinstance(name, str) or not _valid_text(name)
                        or stamp.tzinfo or stamp > observed
                        or (stamp < started if "published_partition_root_sha256" not in receipt
                            else stamp.date().isoformat() < as_of)
                        or partition["observed_at"] not in {None, stamp_text}
                        or len(partition["members"]) >= 6000
                        or (partition["members"] and partition["members"][-1]["stock_code"] >= code)):
                        valid = False
                        break
                    partition["observed_at"] = stamp_text
                    partition["members"].append({"stock_code": code, "short_name": name})
                    total += 1
                if not valid:
                    break
            if (not valid or total != published_count
                or {index for index, value in partitions.items() if not value["members"]} != set(empty)):
                return {}
            if time.monotonic() >= deadline:
                raise TimeoutError("THS published partition readback: total deadline exceeded")
            if ("published_partition_root_sha256" in receipt
                and receipt["published_partition_root_sha256"] != _published_root(partitions)):
                return {}
            return partitions
    return {}


def sync_member_partitions(engine, catalog, *, deadline_seconds: int = 1800):
    if catalog is None or catalog.empty or not {"index_code", "concept_code"}.issubset(catalog.columns):
        raise RuntimeError("THS native catalog is empty or lacks identity columns")
    if catalog["index_code"].duplicated().any() or catalog["concept_code"].duplicated().any():
        raise RuntimeError("THS native catalog has duplicated identities")
    as_of = authoritative_closed_trade_date(engine)
    if not as_of:
        raise RuntimeError("THS completed source trade date unavailable")
    # Each THS host has its own pacing and refusal cooldown.
    directory_reader, reader = PublicReader(), PublicReader()
    complete, failed, empty, reused, reused_published = [], [], [], [], []
    written = 0
    records = sorted(catalog.to_dict("records"), key=lambda row: str(row["index_code"]))
    catalog_hash = result_hash([[str(row["index_code"]), str(row["concept_code"])] for row in records])
    shards = AcquisitionShards("ths_native_members", {
        "source_trade_date": as_of,
        "catalog_sha256": catalog_hash,
    })
    collections, partitions, saved, pending, last_progress_at = {}, {}, {}, [], None
    concepts = {str(r["index_code"]): str(r["concept_code"]) for r in records}
    profiles, profile_lock = None, threading.Lock()

    def stock_links(index, members):
        nonlocal profiles
        if datetime.now().date().isoformat() != as_of or datetime.now().hour < 15:
            return []
        with profile_lock:
            if profiles is None:
                profiles = []
                for code, (anchor, name, digest) in sorted(_unquoted_candidates(engine, saved, as_of).items()):
                    try:
                        page = directory_reader(STOCK_CONCEPT_URL.format(stock_code=code))
                    except RuntimeError as exc:
                        if getattr(getattr(exc.__cause__, "response", None), "status_code", None) == 404:
                            continue
                        raise
                    received = datetime.now().replace(microsecond=0).isoformat()
                    bindings = _stock_bindings(page, code, name)
                    if bindings:
                        profiles.append((bindings, dict(code=code, name=name, anchor=anchor, anchor_sha256=digest,
                            received=received, page_sha256=hashlib.sha256(page.encode("utf8","surrogatepass")).hexdigest())))
        return [dict(item, index=index, cid=concepts[index]) for mapping, item in profiles
                if item["code"] not in members and mapping.get(index) == concepts[index]]

    def remember(index, collection, *, published_reuse=False):
        nonlocal last_progress_at
        if not published_reuse:
            collections[index] = collection
        observed = collection["observed_at"]
        partitions[index] = {"members": collection["members"], "observed_at": (
            observed.isoformat() if isinstance(observed, datetime) else observed
        ) if collection["members"] else None}
        complete.append(index)
        if not collection["members"]:
            empty.append(index)
        progress = {"total_units": len(records), "completed_units": len(complete),
                    "current_unit": index, "last_progress_at": datetime.now().replace(microsecond=0).isoformat(),
                    "checkpoint": str(shards.root)}
        last_progress_at = progress["last_progress_at"]
        shards.save("progress", progress)

    for row in records:
        index = str(row["index_code"])
        collection = shards.load(index)
        try:
            if (not isinstance(collection, dict) or collection.get("index_code") != index
                    or collection.get("source_trade_date") != as_of):
                raise ValueError("THS source shard identity differs")
            validate_collection(collection)
            for proof in collection["source_proofs"]:
                if any(v["cid"] != concepts[index] for v in proof.get("links", ())):
                    raise ValueError("THS stock link catalog identity differs")
                for link in proof.get("links", ()):
                    anchor = shards.load(link["anchor"])
                    if (not anchor or anchor["index_code"] != link["anchor"] or anchor["source_trade_date"] != as_of
                            or anchor["raw_inventory_sha256"] != link["anchor_sha256"]
                            or {"stock_code": link["code"], "short_name": link["name"]} not in anchor["members"]):
                        raise ValueError("THS stock link reference missing")
        except (ValueError, RuntimeError, KeyError, TypeError):
            continue
        saved[index] = collection
    published = (_reuse_published_partitions(engine, records, as_of=as_of,
                 now=datetime.now().replace(microsecond=0)) if len(saved) < len(records) else {})
    for row in records:
        index = str(row["index_code"])
        collection = saved.get(index)
        if collection is None:
            if index in published:
                reused.append(index)
                reused_published.append(index)
                remember(index, published[index], published_reuse=True)
            else:
                pending.append(row)
            continue
        with engine.connect() as connection:
            stored = [dict(item) for item in connection.execute(text(
                "SELECT stock_code,short_name FROM si_concept_constituent_ths "
                "WHERE query_type='index_code' AND query_key=:index ORDER BY stock_code"
            ), {"index": index}).mappings()]
        if stored == collection["members"]:
            reused.append(index)
        else:
            written += publish_members(engine, collection, concept_code=str(row["concept_code"]))
        remember(index, collection)
    run_deadline = (time.monotonic() + float(deadline_seconds)) if deadline_seconds and deadline_seconds > 0 else None
    deadline_hit = False
    for attempt in range(3):
        if run_deadline is not None and time.monotonic() >= run_deadline:
            deadline_hit = True
            break
        if attempt:
            # A gateway may stay unavailable across the reader's immediate
            # request retries. Retry only those partitions after the first
            # collection pass; never fetch or publish a successful index twice.
            time.sleep(5 * attempt)
        retry = []
        pool = ThreadPoolExecutor(max_workers=4)
        try:
            futures = {pool.submit(collect_members, str(row["index_code"]), as_of=as_of,
                                   fetch=reader, directory_fetch=directory_reader, stock_links=stock_links): row
                       for row in pending}
            handled: set[str] = set()
            for progress, future in enumerate(as_completed(futures), start=1):
                row = futures[future]
                index = str(row["index_code"])
                handled.add(index)
                try:
                    collection = future.result()
                    # Store immutable verified source records before the write;
                    # a retry rechecks the DB and resumes only this partition.
                    shards.save(index, collection)
                    count = publish_members(engine, collection, concept_code=str(row["concept_code"]))
                    written += count
                    remember(index, collection)
                except Exception as exc:
                    if attempt < 2 and _retryable_member_source_error(exc):
                        retry.append(row)
                    else:
                        # An incomplete native list retains its prior data and
                        # timestamp. Retrying a network error never relaxes the
                        # exact member-count and identity publication checks.
                        message = str(exc) if isinstance(exc, RuntimeError) and str(exc).startswith("THS ") else type(exc).__name__
                        failed.append({"index_code": index, "error": message[:300]})
                if progress % 20 == 0 or progress == len(futures):
                    print(f"THS members: pass={attempt + 1} checked={progress}/{len(futures)} complete={len(complete)} failed={len(failed)} retry={len(retry)}", file=sys.stderr, flush=True)
                if run_deadline is not None and time.monotonic() >= run_deadline and len(handled) < len(futures):
                    deadline_hit = True
                    for pending_future in futures:
                        pending_future.cancel()
                    break
        finally:
            pool.shutdown(wait=not deadline_hit, cancel_futures=deadline_hit)
        if deadline_hit:
            break
        if not retry:
            break
        pending = retry
    if deadline_hit:
        done_or_failed = set(complete) | {item["index_code"] for item in failed}
        for row in records:
            index = str(row["index_code"])
            if index not in done_or_failed:
                failed.append({"index_code": index, "error": "THS member sync deadline exceeded"})
    source_root = [[index, result_hash({"source_trade_date": value["source_trade_date"],
        "members": value["members"], "source_proofs": value["source_proofs"]})]
        for index, value in sorted(collections.items())]
    result = {"schema": RESULT_SCHEMA, "provider": "ths_native_members",
              "status": "PARTIAL" if failed else "COMPLETE",
              "source_trade_date": as_of,
              "observed_at": datetime.now().replace(microsecond=0).isoformat(),
              "catalog_count": len(catalog), "completed_indices": sorted(complete),
              "empty_indices": sorted(empty), "failed_indices": sorted(failed, key=lambda r:r["index_code"]),
              "rows_written": written, "publication_scope": "exact_native_index_partition"}
    result.update(checkpoint=str(shards.root), total_units=len(records), completed_units=len(complete),
        current_unit=failed[0]["index_code"] if failed else None, last_progress_at=last_progress_at,
        reused_indices=sorted(reused), source_partition_root_sha256=result_hash(source_root),
        raw_record_count=sum(value["raw_record_count"] for value in collections.values()),
        unique_security_count=sum(value["unique_security_count"] for value in collections.values()),
        duplicate_record_count=sum(value["duplicate_record_count"] for value in collections.values()),
        duplicate_indices=[[index, value["raw_record_count"], value["unique_security_count"],
                            value["duplicate_record_count"], value["raw_inventory_sha256"]]
            for index, value in sorted(collections.items()) if value["duplicate_record_count"]])
    result.update(catalog_sha256=catalog_hash, published_row_count=sum(len(value["members"]) for value in partitions.values()),
        published_partition_root_sha256=_published_root(partitions), reused_published_indices=sorted(reused_published),
        source_proven_indices=sorted(collections))
    return {**result, "result_sha256": result_hash(result)}

