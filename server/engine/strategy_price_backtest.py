"""Checkpointed, causal daily-price research using existing verified market data.

Reconstructed hypotheses are retrospective experiments, not signals actually
issued in the past. Receipt time and the hypothetical decision clock stay distinct.
"""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timedelta
from decimal import Decimal
import hashlib
import json
import logging
import os
from pathlib import Path
import time

import pandas as pd
from sqlalchemy import bindparam, text
from sqlalchemy.exc import DBAPIError

from server.common.analysis_pool_receipt import canonical_sha256
from server.common.authoritative_market_clock import PRODUCTION_TIMEZONE
from server.common.batch_db import _transient_db_errno
from server.common.bounded_read import read_id_batches
from server.common.strategy_daily_input_window import daily_input_catalog_join
from server.engine.strategy_rule_backtest import _partitions, partition_key, PART_ENTITY
from server.engine.strategy_rule_language import feature_frame, select_rule_rows


PRICE_FIELDS = frozenset({"change_pct", "previous_change_pct", "pct_5", "pct_20", "dist_ma20",
    "drawdown_60", "from_low_60", "amount_ratio_5", "amount_ratio_20", "volatility_20",
    "close_location_value", "relative_change_pct", "relative_20d_pct", "market_change_pct",
    "market_breadth_pct", "market_return_20d_pct"})
BAR_COLUMNS = ("stock_code", "trade_date", "open", "high", "low", "close", "pre_close", "volume", "amount")
SIGNAL_BATCH_SIZE = 16
MAX_HISTORY_ROWS = 500000
logger = logging.getLogger(__name__)


def _read_frozen_ids(ids, fetch, *, deadline, stage):
    size = int(os.getenv("PROBIGA_NATIVE_DB_QUERY_BATCH_SIZE", "160"))
    if not 1 <= size <= 256:
        raise ValueError("PROBIGA_NATIVE_DB_QUERY_BATCH_SIZE out of range")
    return read_id_batches(ids, fetch, size=size, deadline=deadline, logger=logger, stage=stage,
        retryable=lambda exc: isinstance(exc, DBAPIError) and not exc.connection_invalidated
            and _transient_db_errno(exc) in (1969, 3024))


def _now():
    return datetime.now(PRODUCTION_TIMEZONE).replace(tzinfo=None, microsecond=0).isoformat(sep=" ")


def supports_price_rule(rule):
    fields = {c["field"] for g in ("market_all", "entry_all", "entry_any", "ranking") for c in rule[g]}
    return fields <= PRICE_FIELDS


def replay_contract():
    from server.common.formal_source_identity import frozen_source_sha256
    from server.common import research_execution_math
    from server.engine import strategy_rule_replay
    return canonical_sha256({"price_research": frozen_source_sha256(Path(__file__)),
        "execution": hashlib.sha256(Path(strategy_rule_replay.__file__).read_bytes()).hexdigest(),
        "execution_math": frozen_source_sha256(Path(research_execution_math.__file__)),
        "pandas": pd.__version__, "scope": "RETROSPECTIVE_VERIFIED_INPUTS"})


def technical_history(raw):
    """Same trailing formulas as the close producer, retaining every target date."""
    frame = pd.DataFrame(raw).copy()
    if frame.empty or frame.duplicated(["stock_code", "trade_date"]).any():
        raise ValueError("历史研究行情为空或业务键重复")
    frame["stock_code"] = frame.stock_code.astype(str).str[:6].str.zfill(6)
    frame["trade_date"] = frame.trade_date.astype(str).str[:10]
    for key in BAR_COLUMNS[2:]:
        frame[key] = pd.to_numeric(frame[key], errors="coerce")
    if frame[list(BAR_COLUMNS[2:])].isna().any().any() or (frame[["close", "pre_close"]] <= 0).any().any():
        raise ValueError("历史量价字段缺失或价格无效")
    frame = frame.sort_values(["stock_code", "trade_date"])
    frame["change_pct"] = (frame.close / frame.pre_close - 1) * 100
    grouped = frame.groupby("stock_code", group_keys=False)
    frame["previous_change_pct"] = grouped.change_pct.shift(1)
    for n in (5, 20):
        frame[f"pct_{n}"] = grouped.close.pct_change(n, fill_method=None) * 100
        amounts = grouped.amount.transform(lambda s: s.rolling(n, min_periods=3 if n == 5 else 8).mean())
        frame[f"amount_ratio_{n}"] = frame.amount / amounts.replace(0, float("nan"))
    mean20 = grouped.close.transform(lambda s: s.rolling(20, min_periods=10).mean())
    frame["dist_ma20"] = (frame.close / mean20 - 1) * 100
    frame["volatility_20"] = grouped.change_pct.transform(lambda s: s.rolling(20, min_periods=8).std())
    hi = grouped.high.transform(lambda s: s.rolling(60, min_periods=20).max())
    lo = grouped.low.transform(lambda s: s.rolling(60, min_periods=20).min())
    frame["drawdown_60"] = (frame.close / hi - 1) * 100
    frame["from_low_60"] = (frame.close / lo - 1) * 100
    frame["close_location_value"] = ((frame.close - frame.low) / (frame.high - frame.low).replace(0, float("nan"))).clip(0, 1).fillna(.5).round(6)
    return frame


def _group_inputs(connection, sessions, cutoff):
    from server.common.qmt_datadir_daily_coverage import MANIFEST_TABLE, SCHEMA, PROVIDER
    manifests = {str(r[0])[:10] for r in connection.execute(text(f"""SELECT DISTINCT trade_date
        FROM {MANIFEST_TABLE} WHERE schema_version=:schema AND dataset='stock_daily' AND provider=:provider
        AND status='EXACT' AND strategy_eligible=1 AND trade_date BETWEEN :start AND :end AND captured_at<=:cutoff"""),
        {"schema": SCHEMA, "provider": PROVIDER, "start": sessions[0], "end": sessions[-1], "cutoff": cutoff})}
    from server.common.verified_daily_market_truth import FREE_DAILY_PROVIDERS
    public = {str(r[0])[:10] for r in connection.execute(text("""SELECT DISTINCT target_date
        FROM acquisition_partition_state WHERE dataset='stock_daily' AND partition_key='__daily_partition__'
        AND status='complete' AND source IN :providers AND target_date BETWEEN :start AND :end
    """).bindparams(bindparam("providers", expanding=True)),
        {"providers": sorted(FREE_DAILY_PROVIDERS), "start": sessions[0], "end": sessions[-1]})}
    # An archive day need not have the legacy attestation table populated;
    # the existing retained reader also verifies original QMT rows directly.
    sources = {day: "QMT_MANIFEST" if day in manifests else "VERIFIED_PUBLIC" if day in public
               else "QMT_RETAINED" for day in sessions}
    # Retained archive validation accepts exact days; 16 measured calls stay
    # bounded without re-running the old whole-range finality verifier.
    return [{"sessions": sessions[i:i + 16], "sources": {d: sources[d] for d in sessions[i:i + 16]}}
            for i in range(0, len(sessions), 16)]


def _prepare_native_scopes(connection, run, cutoff):
    """Resolve the original signed universe, including its legal no-row pairs."""
    from server.common.qmt_attestation_contract import validated_universe_manifest, validated_no_row_exception_contract
    from server.common.qmt_daily_market_truth import _validate_bound_daily_entries
    from server.common.qmt_daily_no_row import project_catalog_daily_codes
    from server.common.qmt_stock_catalog import load_stock_catalog
    from server.common.qmt_trade_calendar import load_trade_calendar_receipt
    start, end = str(run["start_date"])[:10], str(run["end_date"])[:10]
    if run["status"] != "COMPLETED" or str(run["finished_at"]) > cutoff:
        raise ValueError("历史原生来源未在研究截止前完成")
    manifest = validated_universe_manifest(run["tolerance_json"], start_date=start, end_date=end)
    no_rows = validated_no_row_exception_contract(run["tolerance_json"], start_date=start, end_date=end)
    first = next(iter(manifest.values()))
    catalog = load_stock_catalog(connection, batch_id=first["catalog_batch_id"], decision_known_at=cutoff)
    calendar = load_trade_calendar_receipt(connection, batch_id=first["calendar_batch_id"],
        start_date=start, end_date=end, decision_known_at=cutoff)
    total = _validate_bound_daily_entries(manifest, catalog=catalog, calendar=calendar,
        run_start_date=start, run_end_date=end, no_row_exception_contract=no_rows)
    if total != int(run["target_rows"]) or total != int(run["matched_rows"]):
        raise ValueError("原生历史目录和已完成来源计数不一致")
    projected = project_catalog_daily_codes(catalog=catalog, calendar=calendar, start_date=start,
        end_date=end, contract=no_rows) if no_rows else {d: catalog.eligible_codes(d) for d in manifest}
    return {d: {"catalog": catalog.batch_id, "catalog_manifest_hash": catalog.manifest_hash,
        "excluded_codes": sorted(set(catalog.eligible_codes(d)) - set(projected[d])),
        "stock_set_hash": entry["stock_set_hash"], "stock_count": int(entry["stock_count"]),
        "native_receipt_id": str(run["run_id"]), "available_at": str(run["finished_at"])}
        for d, entry in manifest.items()}


def _source_scope(connection, truth, day, cutoff):
    base = {"catalog": truth["catalog_batch_id"], "excluded_codes": [],
            "stock_count": int(truth.get("attested_row_count", truth.get("row_count", 0))),
            "stock_set_hash": truth.get("code_set_hash")}
    if truth.get("provider") == "qmt_datadir" and not truth.get("calendar_batch_id"):
        from server.common.qmt_datadir_daily_coverage import load_daily_native_evidence
        evidence = load_daily_native_evidence(connection, day, decision_known_at=cutoff)
        if evidence is None:
            raise ValueError(day + " 的原生留存日线清单不存在")
        manifest, _receipt = evidence
        if (manifest.get("run_id") != truth.get("run_id")
                or manifest.get("catalog_batch_id") != truth.get("catalog_batch_id")
                or manifest.get("catalog_manifest_hash") != truth.get("catalog_manifest_hash")):
            raise ValueError(day + " 的原生留存日线证明身份不一致")
        entities = manifest.get("entities") or []
        traded = sorted(str(item["stock_code"])[:6].zfill(6) for item in entities if item.get("classification") == "TRADED")
        excluded = sorted(str(item["stock_code"])[:6].zfill(6) for item in entities if item.get("classification") != "TRADED")
        return {"catalog": truth["catalog_batch_id"], "excluded_codes": excluded,
                "stock_count": len(traded), "stock_set_hash": canonical_sha256(traded)}
    if truth.get("provider") != "qmt_retained_history":
        return base
    from server.common.formal_analysis_store import FormalAnalysisStore
    receipt = str(truth["run_id"])
    generation = canonical_sha256({"schema": "probiga.price-native-source-scope.v1", "receipt": receipt})
    store = FormalAnalysisStore(connection)
    scope = store.get(generation, "price_native_scope", day)
    if scope is None:
        run = connection.execute(text("""SELECT /*+ MAX_EXECUTION_TIME(4000) */ *
            FROM qmt_kline_attestation_run WHERE run_id=:uid AND provider='gj_big_qmt_inner'"""),
            {"uid": receipt}).mappings().one_or_none()
        if run is None:
            if not receipt.startswith("retained-row-proof-"):
                raise ValueError(day + " 的原生历史完成记录不存在")
            return base
        scopes = _prepare_native_scopes(connection, run, cutoff)
        store.put_many(generation, "price_native_scope", scopes)
        scope = scopes[day]
    if (scope["stock_count"] != base["stock_count"] or scope["stock_set_hash"] != base["stock_set_hash"]
            or scope["available_at"] > cutoff):
        raise ValueError(day + " 的原始证券集合与来源证明不一致")
    return scope


def _scope_filters(scopes, days):
    clauses, params, expanding = [], {}, []
    for i, day in enumerate(days):
        excluded = scopes[day]["excluded_codes"]
        if excluded:
            clauses.append(f"NOT (k.trade_date=:scope_day_{i} AND SUBSTR(k.stock_code,1,6) IN :scope_excluded_{i})")
            params[f"scope_day_{i}"], params[f"scope_excluded_{i}"] = day, excluded
            expanding.append(bindparam(f"scope_excluded_{i}", expanding=True))
    return (" AND " + " AND ".join(clauses) if clauses else ""), params, expanding


def _resolved_scopes(connection, inputs, days, cutoff):
    proofs = {d: proof for part in inputs.values() for d, proof in part["proofs"].items()}
    return {d: _source_scope(connection, proofs[d], d, cutoff) for d in days}


def _validate_group(connection, group, cutoff):
    days = group["sessions"]
    from server.common.qmt_daily_market_truth import load_qmt_daily_market_truth
    from server.common.verified_daily_market_truth import load_retained_qmt_daily_market_truth, load_verified_daily_market_truth
    bindings, proofs, expected, scopes = {}, {}, {}, {}
    for day in days:
        source = group["sources"][day]
        loader = {"QMT_MANIFEST": load_qmt_daily_market_truth, "QMT_RETAINED": load_retained_qmt_daily_market_truth,
                  "VERIFIED_PUBLIC": load_verified_daily_market_truth}[source]
        truth = loader(connection, start_date=day, end_date=day, decision_known_at=cutoff).as_dict()
        scopes[day] = _source_scope(connection, truth, day, cutoff)
        bindings[day] = scopes[day]["catalog"]
        expected[day] = int(truth.get("attested_row_count", truth.get("row_count", 0)))
        proofs[day] = truth
    join, params = daily_input_catalog_join({"sessions": days, "catalog_batches_by_session": bindings})
    predicate, scope_params, expanding = _scope_filters(scopes, days)
    force = " FORCE INDEX (idx_date_ktype) " if connection.dialect.name == "mysql" else " "
    counts = {str(r[0])[:10]: int(r[1]) for r in connection.execute(text("""SELECT /*+ MAX_EXECUTION_TIME(30000) */
        k.trade_date,COUNT(*) FROM sm_stock_kline k """ + force + join + """ WHERE k.k_type=1 AND k.adjust_type=0
        AND k.trade_date BETWEEN :start AND :end AND k.received_at<=:cutoff """ + predicate + " GROUP BY k.trade_date").bindparams(*expanding),
        {**params, **scope_params, "start": days[0], "end": days[-1], "cutoff": cutoff})}
    if counts != expected:
        delta = {d: {"expected": expected[d], "actual": counts.get(d, 0)} for d in days if counts.get(d, 0) != expected[d]}
        raise ValueError("已验证来源与回测实际行情覆盖不一致：" + str(delta))
    return {"sessions": days, "catalogs": bindings, "proofs": proofs, "row_counts": counts}


def _frozen_native_bars(connection, proofs, cutoff):
    from server.common.qmt_attestation_contract import canonical_digest
    from server.common.qmt_datadir_daily_coverage import MANIFEST_TABLE, PROVIDER, SCHEMA, _stamp, load_daily_native_evidence
    rows = []
    manifest_proofs = {day: proof for day, proof in proofs.items() if proof.get('calendar_batch_id') and proof.get('calendar_manifest_hash')}
    evidence_proofs = {day: proof for day, proof in proofs.items() if day not in manifest_proofs}
    hashes = {proof['truth_hash']: day for day, proof in manifest_proofs.items()}
    if len(hashes) != len(manifest_proofs):
        raise ValueError('冻结日线清单身份重复')
    identities = sorted(hashes)
    seen = set()
    for offset in range(0, len(identities), 2):
        sizes = dict(connection.execute(text(f"""SELECT /*+ MAX_EXECUTION_TIME(30000) */
            manifest_hash,LENGTH(manifest_json) FROM {MANIFEST_TABLE}
            WHERE manifest_hash IN :hashes LIMIT 3""").bindparams(bindparam('hashes', expanding=True)),
            {'hashes': identities[offset:offset + 2]}).tuples().all())
        if set(sizes) != set(identities[offset:offset + 2]) or any(size > 8 * 1024 * 1024 for size in sizes.values()):
            raise ValueError('冻结日线清单缺失或超过8MiB读取上限')
        records = connection.execute(text(f"""SELECT /*+ MAX_EXECUTION_TIME(30000) */
            manifest_hash,manifest_json,schema_version,dataset,provider,trade_date,status,
            strategy_eligible,run_id,captured_at,catalog_batch_id,catalog_manifest_hash,
            calendar_batch_id,calendar_manifest_hash FROM {MANIFEST_TABLE}
            WHERE manifest_hash IN :hashes LIMIT 3""").bindparams(bindparam('hashes', expanding=True)),
            {'hashes': identities[offset:offset + 2]}).mappings().all()
        for record in records:
            manifest = json.loads(record['manifest_json'])
            identity = manifest.pop('manifest_hash', None)
            day = hashes[record['manifest_hash']]
            proof = manifest_proofs[day]
            if (identity != record['manifest_hash'] or canonical_digest(manifest) != identity
                    or manifest.get('schema') != SCHEMA or record['schema_version'] != SCHEMA
                    or manifest.get('provider') != PROVIDER or record['provider'] != PROVIDER
                    or manifest.get('dataset') != 'stock_daily' or record['dataset'] != 'stock_daily'
                    or manifest.get('status') != 'EXACT' or record['status'] != 'EXACT'
                    or manifest.get('strategy_eligible') is not True or int(record['strategy_eligible'] or 0) != 1
                    or manifest.get('trade_date') != day or str(record['trade_date'])[:10] != day
                    or manifest.get('run_id') != proof['run_id'] or record['run_id'] != proof['run_id']
                    or _stamp(manifest['captured_at']) != _stamp(record['captured_at'])
                    or _stamp(manifest['captured_at']) > _stamp(cutoff)
                    or _stamp(proof['run_finished_at']) > _stamp(cutoff)
                    or any(manifest.get(key) != proof[key] or record[key] != proof[key] for key in (
                        'catalog_batch_id','catalog_manifest_hash','calendar_batch_id','calendar_manifest_hash'))):
                raise ValueError(day + ' 的冻结日线内容、来源或可用时间与已验证输入不一致')
            if day in seen:
                raise ValueError('冻结日线清单重复')
            seen.add(day)
            for entity in manifest['entities']:
                if entity['classification'] == 'TRADED':
                    bar = entity['evidence']
                    rows.append({'stock_code': bar['stock_code'], 'trade_date': day,
                                 **{key: float(bar[key]) for key in BAR_COLUMNS[2:]}})
    for day, proof in sorted(evidence_proofs.items()):
        evidence = load_daily_native_evidence(connection, day, decision_known_at=cutoff)
        if evidence is None:
            raise ValueError(day + ' 的原生留存日线清单不存在')
        manifest, receipt = evidence
        if (manifest.get('trade_date') != day or manifest.get('run_id') != proof['run_id']
                or manifest.get('catalog_batch_id') != proof['catalog_batch_id']
                or manifest.get('catalog_manifest_hash') != proof['catalog_manifest_hash']
                or _stamp(manifest['captured_at']) > _stamp(cutoff)
                or _stamp(receipt['finished_at']) > _stamp(cutoff)
                or _stamp(proof['run_finished_at']) > _stamp(cutoff)):
            raise ValueError(day + ' 的原生留存日线内容、来源或可用时间与已验证输入不一致')
        if day in seen:
            raise ValueError('冻结日线清单重复')
        seen.add(day)
        for entity in manifest['entities']:
            if entity['classification'] == 'TRADED':
                bar = entity['evidence']
                rows.append({'stock_code': bar['stock_code'], 'trade_date': day,
                             **{key: float(bar[key]) for key in BAR_COLUMNS[2:]}})
    if seen != set(proofs):
        raise ValueError('已验证的冻结日线清单不存在')
    return rows


def _bar_checkpoint(rows, *, decode=False):
    def cell(value):
        if decode and isinstance(value, dict):
            if set(value) == {'decimal'}:
                return Decimal(value['decimal'])
            if set(value) == {'datetime'}:
                return datetime.fromisoformat(value['datetime'])
            if set(value) == {'date'}:
                return date.fromisoformat(value['date'])
            raise ValueError('历史行情断点字段类型无效')
        if isinstance(value, Decimal):
            return {'decimal': str(value)}
        if isinstance(value, datetime):
            return {'datetime': value.isoformat()}
        if isinstance(value, date):
            return {'date': value.isoformat()}
        return value
    if any(set(row) != set(BAR_COLUMNS) for row in rows):
        raise ValueError('历史行情断点字段不完整')
    return [{key: cell(row[key]) for key in BAR_COLUMNS} for row in rows]


def _validate_bar_day(rows, day, expected, scope, allowed):
    if (len(rows) != expected or any(str(r['trade_date'])[:10] != day for r in rows)
            or any(r['stock_code'] not in allowed for r in rows)
            or len({r['stock_code'] for r in rows}) != len(rows)):
        raise ValueError(day + ' 的已冻结行情覆盖在读取时发生变化')
    from server.common.qmt_attestation_contract import expected_stock_set_contract
    codes = [r['stock_code'] for r in rows]
    actual = (expected_stock_set_contract(day, codes)['stock_set_hash']
              if scope.get('native_receipt_id') else canonical_sha256(sorted(codes)))
    if scope['stock_set_hash'] is not None and actual != scope['stock_set_hash']:
        raise ValueError(day + ' 的行情证券集合与冻结证明不一致')


def _input_counts(inputs):
    return {day: n for part in inputs.values() for day, n in part["row_counts"].items()}


def _read_bars(connection, days, inputs, cutoff):
    deadline = time.monotonic() + 600
    scopes = _resolved_scopes(connection, inputs, days, cutoff)
    bindings = {d: scopes[d]["catalog"] for d in days}
    expected = _input_counts(inputs)
    if sum(expected[d] for d in days) > MAX_HISTORY_ROWS:
        raise ValueError("单步历史行情超过500000行的内存上限")
    proofs = {day: proof for part in inputs.values() for day, proof in part.get('proofs', {}).items()}
    frozen = {day: proofs[day] for day in days if proofs.get(day, {}).get('provider') == 'qmt_datadir'}
    rows = _frozen_native_bars(connection, frozen, cutoff)
    mutable_days = [day for day in days if day not in frozen]
    # A six-day join exceeded 12s in production; two A-share days read in 2.6s.
    width = max(1, min(2, 16000 // max(expected[d] for d in days)))
    force = " FORCE INDEX (idx_date_ktype) " if connection.dialect.name == "mysql" else " "
    primary = " FORCE INDEX (PRIMARY) " if connection.dialect.name == "mysql" else " "
    catalogs = {}
    missing = sorted({bindings[day] for day in mutable_days})
    # Four cold catalog snapshots exceeded 12s; each read still covers a full stock catalog.
    for offset in range(0, len(missing)):
        batch_ids = missing[offset:offset + 1]
        members = connection.execute(text("""SELECT /*+ MAX_EXECUTION_TIME(30000) */
            batch_id,stock_code,list_date,expire_date FROM qmt_stock_catalog_member
            WHERE batch_id IN :batches AND instrument_type='STOCK' LIMIT 40001""").bindparams(bindparam('batches', expanding=True)),
            {'batches': batch_ids}).mappings().all()
        if len(members) > 40000:
            raise ValueError('历史行情证券目录批次超过40000行')
        for batch in batch_ids:
            selected = [r for r in members if r['batch_id'] == batch]
            if not selected or len(selected) != len({r['stock_code'] for r in selected}):
                raise ValueError('历史行情证券目录缺失或包含重复代码')
            catalogs[batch] = selected
    allowed = {day: {r['stock_code'] for r in catalogs[bindings[day]]
                    if r['list_date'] is not None and str(r['list_date'])[:10] <= day
                    and (r['expire_date'] is None or str(r['expire_date'])[:10] >= day)}
                    - set(scopes[day]['excluded_codes']) for day in mutable_days}
    from server.common.formal_analysis_store import FormalAnalysisStore
    # MySQL commits checkpoints independently of a later failed source read.
    # SQLite keeps the caller's transaction and savepoint ownership intact.
    store = FormalAnalysisStore(connection.engine if connection.dialect.name == 'mysql' else connection)
    generation = canonical_sha256({'schema': 'probiga.verified-daily-bars.v1',
                                   'cutoff': str(cutoff), 'columns': BAR_COLUMNS})
    keys = {day: canonical_sha256({'day': day, 'proof': proofs.get(day),
                                  'scope': scopes[day], 'expected_rows': expected[day]}) for day in mutable_days}
    members = store.list_members(generation, 'price_daily_bars') if mutable_days else {}
    retained = [day for day in mutable_days if keys[day] in members]
    for offset in range(0, len(retained), 8):
        group = retained[offset:offset + 8]
        artifacts = store.load_artifacts([members[keys[day]] for day in group])
        for day in group:
            batch = _bar_checkpoint(artifacts[members[keys[day]]]['rows'], decode=True)
            _validate_bar_day(batch, day, expected[day], scopes[day], allowed[day])
            rows.extend(batch)

    def read_chunk(chunk):
        if time.monotonic() >= deadline:
            raise TimeoutError('历史行情目录读取超过600秒总时限')
        directory = connection.execute(text("""SELECT /*+ MAX_EXECUTION_TIME(30000) */ k.id,k.trade_date
            FROM sm_stock_kline k """ + force + """ WHERE k.k_type=1 AND k.adjust_type=0
            AND k.trade_date IN :days ORDER BY k.trade_date,k.id LIMIT 60001""").bindparams(bindparam('days', expanding=True)),
            {'days': chunk}).mappings().all()
        if len(directory) > 60000 or len(directory) != len({r['id'] for r in directory}):
            raise ValueError('历史行情候选目录超过60000行或主键重复')
        for day in chunk:
            ids = [r['id'] for r in directory if str(r['trade_date'])[:10] == day]
            # Even a cold single-day secondary-index payload range exceeded 12s.
            def fetch(group):
                batch = connection.execute(text("""SELECT /*+ MAX_EXECUTION_TIME(30000) */
                    k.id,SUBSTR(k.stock_code,1,6) stock_code,k.trade_date,k.`open`,k.high,k.low,k.`close`,k.pre_close,k.volume,k.amount
                    FROM sm_stock_kline k """ + primary + """ WHERE k.id IN :ids
                    AND k.k_type=1 AND k.adjust_type=0 AND k.trade_date=:day
                    AND k.received_at<=:cutoff""").bindparams(bindparam('ids', expanding=True)),
                    {'ids': group, 'day': day, 'cutoff': cutoff}).mappings().all()
                if len(batch) != len({r['id'] for r in batch}) or not {r['id'] for r in batch} <= set(group):
                    raise ValueError(day + ' 历史行情主键正文重复或范围不一致')
                return [{key: r[key] for key in BAR_COLUMNS} for r in batch
                        if str(r['trade_date'])[:10] == day and r['stock_code'] in allowed[day]]
            selected = _read_frozen_ids(ids, fetch, deadline=deadline, stage="native-price-bodies:" + day)
            _validate_bar_day(selected, day, expected[day], scopes[day], allowed[day])
            store.put(generation, 'price_daily_bars', keys[day], {'rows': _bar_checkpoint(selected)})
            rows.extend(selected)

    missing_days = [day for day in mutable_days if day not in retained]
    for offset in range(0, len(missing_days), width):
        read_chunk(missing_days[offset:offset + width])
    rows.sort(key=lambda r: (r['stock_code'], str(r['trade_date'])[:10]))
    seen = {str(r["trade_date"])[:10] for r in rows}
    if seen != set(days):
        raise ValueError("历史行情读取缺少交易日：" + ",".join(sorted(set(days) - seen)))
    counts = Counter(str(r["trade_date"])[:10] for r in rows)
    if any(counts[day] != expected[day] for day in days):
        raise ValueError("已冻结的回测行情覆盖在读取时发生变化")
    from server.common.qmt_attestation_contract import expected_stock_set_contract
    by_day = {}
    for r in rows:
        by_day.setdefault(str(r["trade_date"])[:10], []).append(r["stock_code"])
    for day, codes in by_day.items():
        expected_hash = scopes[day]["stock_set_hash"]
        actual_hash = (expected_stock_set_contract(day, codes)["stock_set_hash"]
                       if scopes[day].get("native_receipt_id") else canonical_sha256(sorted(codes)))
        if expected_hash is not None and actual_hash != expected_hash:
            raise ValueError(day + " 的行情证券集合与冻结证明不一致")
    return rows


def _signal_history(connection, campaign, inputs, signals, days):
    """Backfill only missing observations from earlier verified partitions."""
    sessions = campaign["input_sessions"]
    cutoff = campaign["knowledge_cutoff"]
    width = campaign["warmup_count"]
    # Anchor numerical rolling windows to a fixed block even after a mid-block yield.
    first = campaign["sessions"][campaign["cursor"] // SIGNAL_BATCH_SIZE * SIGNAL_BATCH_SIZE]
    anchor = sessions.index(first)
    start = anchor - width
    if start < 0:
        raise ValueError("量价回测预热区间不完整")
    deadline = time.monotonic() + 600
    raw = _read_bars(connection, sessions[start:sessions.index(days[-1]) + 1], inputs, cutoff)
    # A 60-bar high includes today. A 20-bar percentage change needs 20 prior closes.
    prior = max(20, width - 1)
    counts = Counter(r["stock_code"] for r in raw if str(r["trade_date"])[:10] < first)
    current = Counter(r["stock_code"] for r in raw if str(r["trade_date"])[:10] >= first)
    # The last completed block bounds available history, including newly listed stocks.
    previous = signals.get(sessions[anchor - 1], {}).get("history_counts") if start else counts
    if previous is None:
        raise ValueError("量价回测缺少上一批个股有效记录数")
    missing = {code: min(prior, previous.get(code, 0)) - counts[code] for code in current
               if counts[code] < min(prior, previous.get(code, 0))}
    expected = _input_counts(inputs)
    while missing:
        if time.monotonic() >= deadline:
            raise TimeoutError("量价回测有效历史回读超过600秒总时限")
        if start == 0:
            raise ValueError("量价回测历史记录数与已完成断点不一致")
        earlier, room = start, MAX_HISTORY_ROWS - len(raw)
        while earlier > max(0, start - SIGNAL_BATCH_SIZE) and expected[sessions[earlier - 1]] <= room:
            earlier -= 1
            room -= expected[sessions[earlier]]
        if earlier == start:
            raise ValueError("单步历史行情超过500000行的内存上限")
        batch = _read_bars(connection, sessions[earlier:start], inputs, cutoff)
        for row in reversed(batch):
            code = row["stock_code"]
            if code in missing:
                raw.append(row)
                missing[code] -= 1
                if not missing[code]:
                    del missing[code]
        start = earlier
        del batch
    frame = technical_history(raw)  # Sorts by symbol and date before any rolling operation.
    frame["history_length"] = frame.groupby("stock_code").cumcount() + 1
    return frame, dict(Counter(previous) + current)


def _identity_rows(connection, day):
    """Never use today's name/ST status or industry membership for an old date."""
    from server.engine.strategy_center import _membership_snapshot_hash
    runs = connection.execute(text("""SELECT /*+ MAX_EXECUTION_TIME(4000) */ * FROM qmt_membership_snapshot_run
        WHERE snapshot_date=:day AND source='gj_big_qmt_inner'"""), {"day": day}).mappings().all()
    if not runs:
        return {}, {"status": "UNAVAILABLE", "reason": "无精确日期证券名称和行业冻结快照"}
    if len(runs) != 1:
        raise ValueError(day + " 证券身份冻结快照重复")
    run = runs[0]
    captured = datetime.fromisoformat(str(run["captured_at"]))
    if (run["quality_status"] != "QMT_VALIDATED" or run["capture_mode"] != "qmt_close_full_refresh"
            or not day + " 15:00:00" <= captured.isoformat(sep=" ") < (datetime.fromisoformat(day) + timedelta(days=1)).isoformat(sep=" ")):
        return {}, {"status": "UNAVAILABLE", "reason": "精确日期证券身份快照未通过收盘时间与质量验证"}
    from server.common.formal_analysis_store import FormalAnalysisStore
    store = FormalAnalysisStore(connection.engine if connection.dialect.name == 'mysql' else connection)
    generation = canonical_sha256({'schema': 'probiga.verified-historical-identity.v1',
        'day': day, 'source': 'gj_big_qmt_inner', 'captured_at': str(run['captured_at']),
        'hash': run['industry_hash'], 'relations': int(run['industry_relation_count']),
        'industries': int(run['industry_count'])})
    retained = store.get(generation, 'price_identity', day)
    if retained is not None:
        return retained['rows'], retained['proof']
    deadline = time.monotonic() + 120
    # Keep the date/source directory covering; cold range payload reads exceeded 4s.
    ids = list(connection.execute(text("""SELECT /*+ MAX_EXECUTION_TIME(4000) */ id
        FROM qmt_industry_member_snapshot WHERE snapshot_date=:day AND source='gj_big_qmt_inner'
        ORDER BY industry_code,stock_code LIMIT 60001"""), {'day': day}).scalars())
    if len(ids) > 60000 or len(ids) != int(run['industry_relation_count']):
        raise ValueError(day + ' 证券身份快照目录覆盖不一致或超过60000行')
    def fetch(batch):
        records = [dict(r) for r in connection.execute(text("""SELECT /*+ MAX_EXECUTION_TIME(30000) */ *
            FROM qmt_industry_member_snapshot WHERE id IN :ids""").bindparams(bindparam('ids', expanding=True)),
            {'ids': batch}).mappings()]
        if len(records) != len(batch) or {r['id'] for r in records} != set(batch):
            raise ValueError(day + ' 证券身份快照正文缺失或重复')
        return records
    raw = _read_frozen_ids(ids, fetch, deadline=deadline, stage="native-industry-bodies:" + day)
    if (len(raw) != int(run["industry_relation_count"]) or
            len({r["industry_code"] for r in raw}) != int(run["industry_count"]) or
            _membership_snapshot_hash(raw, member_type="industry") != run["industry_hash"] or
            any(r["quality_status"] != "QMT_VALIDATED" or str(r["captured_at"]) != str(run["captured_at"]) for r in raw)):
        raise ValueError(day + " 证券身份快照完整集合哈希、时间或覆盖不一致")
    result = {}
    for r in raw:
        if r["industry_type"] != "申万一级":
            continue
        code = str(r["stock_code"]).zfill(6)
        if code in result:
            raise ValueError(day + " 证券存在重复一级行业")
        result[code] = {"short_name": r["short_name"], "industry_name": r["industry_name"],
            "industry_snapshot_date": day, "industry_snapshot_source": "gj_big_qmt_inner",
            "membership_proof_sha256": run["industry_hash"]}
    proof = {"status": "VERIFIED", "captured_at": str(captured), "sha256": run["industry_hash"], "stock_count": len(result)}
    store.put(generation, 'price_identity', day, {'rows': result, 'proof': proof})
    return result, proof


def start_replay(connection, state, proposals, days):
    contract = replay_contract()
    clock = _now()
    fields = {c["field"] for p in proposals for g in ("market_all", "entry_all", "entry_any", "ranking") for c in p["rule"][g]}
    warmup_count = 60 if fields & {"drawdown_60", "from_low_60"} else 20
    warmup = sorted(str(d)[:10] for d in connection.execute(text("""SELECT DISTINCT trade_date FROM si_trade_calendar
        WHERE trade_status=1 AND trade_date<:day ORDER BY trade_date DESC LIMIT :n"""), {"day": days[0], "n": warmup_count}).scalars())
    if len(warmup) != warmup_count:
        raise ValueError("回测预热交易日不足")
    input_sessions = warmup + days
    prior = state.get("previous_price_backtest") or {}
    archives = []
    cutoff = clock
    if prior.get("input_sessions") == input_sessions:
        cutoff = prior["knowledge_cutoff"]
        archives = list(prior.get("input_archives") or []) + [{"run_id": prior["run_id"], "rule_hash": prior["rule_hash"]}]
    identity = {"contract": contract, "sessions": days, "requested_at": clock,
        "versions": [(p["strategy_key"], p["version"], p["rule_hash"]) for p in proposals]}
    campaign = {"run_id": canonical_sha256(identity), "rule_hash": canonical_sha256(identity["versions"]),
        "contract": contract, "phase": "INPUTS", "status": "RUNNING", "cursor": 0,
        "sessions": days, "input_sessions": input_sessions, "warmup_count": warmup_count,
        "knowledge_cutoff": cutoff, "requested_at": clock, "input_archives": archives,
        "groups": _group_inputs(connection, input_sessions, cutoff), "completed_units": 0,
        "total_units": len(input_sessions) * 2 + len(days)}
    inputs = _input_parts(connection, campaign)
    for group in campaign["groups"]:
        existing = inputs.get(group["sessions"][0])
        if existing is None:
            break
        if existing["sessions"] != group["sessions"]:
            raise ValueError("恢复的历史输入分区范围不一致")
        campaign["cursor"] += 1
        campaign["completed_units"] += len(group["sessions"])
    if campaign["cursor"] == len(campaign["groups"]):
        campaign.update(phase="SIGNALS", cursor=0)
    campaign["reused_input_sessions"] = campaign["completed_units"]
    return campaign


def _input_parts(connection, campaign):
    inputs = {}
    for archive in [*(campaign.get("input_archives") or []), campaign]:
        for day, part in _partitions(connection, archive, {"rule_hash": archive["rule_hash"]}, "D").items():
            if day in inputs and inputs[day] != part:
                raise ValueError("已验证历史输入的恢复引用发生冲突")
            inputs[day] = part
    return inputs


def advance_replay(connection, state, proposals, campaign, *, checkpoint=None):
    """One scheduler-owned bounded step; caller atomically persists all events."""
    campaign = dict(campaign)
    campaign["status"] = "RUNNING"
    key = {"rule_hash": campaign["rule_hash"]}
    inputs = _input_parts(connection, campaign)
    signals = _partitions(connection, campaign, key, "S")
    prices = _partitions(connection, campaign, key, "P")
    events, deadline = [], time.monotonic() + 100
    def emit(kind, day, value):
        value = {"day": day, **value}
        events.append({"entity_type": PART_ENTITY, "entity_key": partition_key(campaign, key, kind, day),
                       "action": "PARTITION_COMPLETE", "after": value})
        return value
    phase = campaign["phase"]
    campaign["current_unit"] = phase
    def progress():
        for p in proposals:
            p["validation"] = {"status": "RUNNING", "phase": campaign["phase"], "replay_run_id": campaign["run_id"],
                "backtest_contract": campaign["contract"], "completed_units": campaign["completed_units"],
                "total_units": campaign["total_units"], "current_unit": campaign["current_unit"],
                "reused_input_sessions": campaign.get("reused_input_sessions", 0),
                "sessions": campaign["sessions"], "source_kind": "RECONSTRUCTED_TRAILING_PRICE_FEATURES",
                "reason": "按各历史交易日重算量价特征，复用同批输入并实际回放", "net_return_pct": None}
    if phase == "INPUTS":
        for _ in range(8):
            if campaign["cursor"] >= len(campaign["groups"]) or time.monotonic() >= deadline:
                break
            group = campaign["groups"][campaign["cursor"]]
            day = group["sessions"][0]
            campaign["current_unit"] = "核验行情 " + day + " 至 " + group["sessions"][-1]
            if checkpoint:
                progress()
                checkpoint(campaign, [], completed=False)
            part = _validate_group(connection, group, campaign["knowledge_cutoff"])
            inputs[day] = emit("D", day, part)
            campaign["completed_units"] += len(group["sessions"])
            campaign["cursor"] += 1
            if checkpoint:
                progress()
                checkpoint(campaign, events)
                events = []
        if campaign["cursor"] >= len(campaign["groups"]):
            campaign.update(phase="SIGNALS", cursor=0)
    elif phase == "SIGNALS":
        cursor = campaign["cursor"]
        days = campaign["sessions"][cursor:(cursor // SIGNAL_BATCH_SIZE + 1) * SIGNAL_BATCH_SIZE]
        campaign["current_unit"] = "历史量价与选股 " + days[0] + " 至 " + days[-1]
        if checkpoint:
            progress()
            checkpoint(campaign, [], completed=False)
        frame, history_counts = _signal_history(connection, campaign, inputs, signals, days)
        processed = 0
        for day in days:
            if processed and time.monotonic() >= deadline:
                break
            identities, proof = _identity_rows(connection, day)
            data = frame.loc[frame.trade_date == day].to_dict("records")
            rows, market = feature_frame([{**r, **identities.get(r["stock_code"], {})} for r in data], day)
            selected = {}
            for p in proposals:
                picked = select_rule_rows(p["rule"], rows, market)
                selected[p["rule_hash"]] = [{"stock_code": r["stock_code"], "stock_name": r["stock_name"],
                    "industry": r["industry"], "signal_date": day, "signal_known_at": max(day + " 15:35:00", proof.get("captured_at", "")),
                    "clock_basis": "HYPOTHETICAL_DAILY_CLOSE", "rule_proposed_at": state["proposal_generated_at"],
                    "identity_proof": proof, "rank": i + 1, "score": r["research_rule_score"]} for i, r in enumerate(picked)]
            short = {r["stock_code"]: r["history_length"] for r in data
                     if r["history_length"] < max(21, campaign["warmup_count"])}
            part = {"signals_by_rule": selected, "market": market, "incomplete_history": short,
                    "identity_proof": proof, "source_rows": len(rows), "technical_formula": campaign["contract"]}
            if day == days[-1]:
                part["history_counts"] = history_counts
            signals[day] = emit("S", day, part)
            campaign["completed_units"] += 1
            processed += 1
        campaign["cursor"] += processed
        campaign["current_unit"] = "历史选股 " + days[processed - 1]
        if campaign["cursor"] >= len(campaign["sessions"]):
            campaign.update(phase="PRICES", cursor=0)
    elif phase == "PRICES":
        days = campaign["input_sessions"][campaign["cursor"]:campaign["cursor"] + 24]
        campaign["current_unit"] = "成交行情 " + days[0] + " 至 " + days[-1]
        if checkpoint:
            progress()
            checkpoint(campaign, [], completed=False)
        codes = {s["stock_code"] for part in signals.values() for picks in part["signals_by_rule"].values() for s in picks}
        raw = _read_bars(connection, days, inputs, campaign["knowledge_cutoff"]) if codes else []
        for day in days:
            prices[day] = emit("P", day, {"bars": [r for r in raw if str(r["trade_date"])[:10] == day and r["stock_code"] in codes]})
            campaign["completed_units"] += 1
        campaign["cursor"] += len(days)
        campaign["current_unit"] = "成交行情 " + days[-1]
        if campaign["cursor"] >= len(campaign["input_sessions"]):
            campaign.update(phase="REPLAY", cursor=0)
    elif phase == "REPLAY":
        from server.engine.strategy_rule_replay import replay_rule
        bars = [bar for part in prices.values() for bar in part["bars"]]
        common_hash = canonical_sha256({"inputs": inputs, "contract": campaign["contract"], "sessions": campaign["sessions"],
            "read_scopes": _resolved_scopes(connection, inputs, campaign["input_sessions"], campaign["knowledge_cutoff"]),
            "identity_proofs": {day: part["identity_proof"] for day, part in signals.items()}})
        identity_sessions = sum(part["identity_proof"]["status"] == "VERIFIED" for part in signals.values())
        for p in proposals:
            selected = [s for part in signals.values() for s in part["signals_by_rule"][p["rule_hash"]]]
            report = replay_rule(p["rule"], selected, bars, campaign["input_sessions"], evaluation_start=campaign["sessions"][0])
            if identity_sessions < len(campaign["sessions"]) and report["status"] != "BLOCKED":
                report.update(status="PARTIAL", net_return_pct=None, return_scope="VERIFIED_INPUT_SUBSET")
            report["identity_covered_sessions"] = identity_sessions
            report["requested_sessions"] = len(campaign["sessions"])
            p["validation"] = {"status": report["status"], "report": report,
                "reason": "历史量价研究已实际回放；不是事前预测，样本外与前向盈利资格另行验证" if report["status"] == "COMPLETE" else "历史回放已计算；部分拟入场缺少当日身份或成交证据，详见排除明细",
                "sessions": campaign["sessions"], "replay_run_id": campaign["run_id"],
                "requested_at": campaign["requested_at"], "computed_at": _now(),
                "reused_input_sessions": campaign.get("reused_input_sessions", 0),
                "knowledge_cutoff": campaign["knowledge_cutoff"], "backtest_contract": campaign["contract"],
                "source_kind": "RECONSTRUCTED_TRAILING_PRICE_FEATURES", "source_input_sha256": common_hash,
                "dataset_sha256": canonical_sha256({"source": common_hash, "signals": selected, "prices": prices}),
                "completed_units": campaign["total_units"], "total_units": campaign["total_units"],
                "identity_covered_sessions": identity_sessions,
                "out_of_sample_status": "RETROSPECTIVE_NOT_PRISTINE", "funding_eligible": False}
        statuses = {p["validation"]["status"] for p in proposals}
        campaign.update(phase="FINISHED", status="BLOCKED" if "BLOCKED" in statuses else "PARTIAL" if "PARTIAL" in statuses else "COMPLETE")
    if campaign["phase"] != "FINISHED":
        progress()
    return campaign, events
