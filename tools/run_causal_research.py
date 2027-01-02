"""Schedule a fixed research protocol on the primary scheduler. No orders or model promotion."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, timedelta
import hashlib
import io
import json
import os
import re
from pathlib import Path
import sys
import time

import numpy as np
import pandas as pd
from sqlalchemy import bindparam, text

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from server.common.batch_db import create_batch_engine
from server.common.scheduler_tasks import upsert_scheduler_task
from server.engine.causal_replay import replay_costs, audit_book
from server.engine.causal_research import build_signals
from server.engine.replay_archive import archive_daily, archive_minutes
from server.common.qmt_history_coverage import minute_time_grid
from tools.env_config import load_project_env

TASK = "causal_replay_research"
JOB = "CAUSAL_REPLAY"
UNIVERSE = "UNIVERSE_REPLAY"
PLANB = "PLANB_ABLATION"
DIP_HISTORY = "PLANB_DIP_HISTORY"
SCRIPT = "tools/run_causal_research.py"
COSTS = (.0025, .005, .01)


def _hash(blob):
    return hashlib.sha256(blob).hexdigest()


def _receipt_io(operation, *args, **kwargs):
    # Windows can deny either side of an atomic replacement. In particular,
    # opening a file via the CRT may report EACCES without a winerror.
    deadline = time.monotonic() + 2
    while True:
        try:
            return operation(*args, **kwargs)
        except OSError as exc:
            locked = os.name == "nt" and (isinstance(exc, PermissionError)
                                           or getattr(exc, "winerror", None) in (5, 32, 33))
            if not locked or time.monotonic() >= deadline:
                raise
            time.sleep(.02)


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, allow_nan=False, default=str), encoding="utf8")
    _receipt_io(tmp.replace, path)


def _progress_text(folder):
    path = folder / "progress.json"
    try:
        return " " + _receipt_io(path.read_text, encoding="utf8")
    except FileNotFoundError:
        return ""  # A newly registered job has no checkpoint yet.


def root():
    return Path(os.environ["PROBIGA_JOB_LOG_ROOT"]) / "causal-research"


def request_for(start, end, last_signal, history_from=None, archive_digest=None, flow_digest=None,
                reference_digest=None, auction_digest=None, industry_digest=None):
    if not (date.fromisoformat(start) < date.fromisoformat(last_signal) < date.fromisoformat(end)
            < date.today() and (date.fromisoformat(end) - date.fromisoformat(start)).days <= 366):
        raise ValueError("expected closed historical range of at most one year")
    files = [SCRIPT, "server/engine/causal_replay.py", "server/engine/causal_research.py",
             "server/common/research_execution_math.py", "server/engine/strategy_rule_replay.py",
             "server/engine/strategy_four_lanes.py", "server/engine/replay_archive.py",
             "integrations/qmt/datadir.py", "server/common/qmt_history_coverage.py",
             "server/engine/replay_actions.py"]
    opts = {}
    if history_from is not None:
        year = date.fromisoformat(start).year
        if not year-4 <= history_from <= year:
            raise ValueError("daily diagnostics cover at most four prior years")
        opts.update(history_from=history_from)
        files.extend(["server/engine/" + module + ".py" for module in (
            "selection_study","close_study","registry_research","paper_research","verified_strategy",
            "strategy_rule_language","strategy_price_backtest","etf_research")])
        files.extend(["tools/backtest_etf_robust.py", "tools/backtest_etf_ensemble.py",
                      "server/trading_v2/job_worker.py", "server/engine/native_signal_math.py",
                      "server/trading_v3/engine.py", "server/trading_v3/sleeves.py",
                      "server/trading_v3/theme_features.py", "strategies/trading_v3.json"])
    if archive_digest:
        if len(archive_digest) != 64 or len(bytes.fromhex(archive_digest)) != 32:
            raise ValueError("expected SHA256 archive evidence")
        opts["archive_digest"] = archive_digest
    if flow_digest:
        if len(flow_digest) != 64 or len(bytes.fromhex(flow_digest)) != 32:
            raise ValueError("expected SHA256 flow receipt")
        opts["flow_digest"] = flow_digest
    if reference_digest:
        files.append("server/engine/replay_names.py")
        if len(reference_digest) != 64 or len(bytes.fromhex(reference_digest)) != 32:
            raise ValueError("expected SHA256 share evidence")
        opts["reference_digest"] = reference_digest
    if auction_digest is not None:
        if len(auction_digest) != 64 or len(bytes.fromhex(auction_digest)) != 32:
            raise ValueError("expected SHA256 auction receipt")
        opts["auction_digest"] = auction_digest
    if industry_digest is not None:
        if history_from is None or not re.fullmatch("[0-9a-f]{64}", industry_digest):
            raise ValueError("expected expanded study and SHA256 industry evidence")
        opts["industry_digest"] = industry_digest
    return dict(start=start, end=end, last_signal=last_signal, capital=50000, costs=list(COSTS), **opts,
                protocol=_hash(b"".join((ROOT / path).read_bytes().replace(b"\r\n", b"\n") for path in files)))


def _replay_owner_finished(conn, slot, job):
    """Only the scheduler can settle its own lease and prove a terminated child."""
    from server.common.scheduler_task_lease import read

    row = conn.execute(text("""
        SELECT run_uid, task_id, task_name, task_type, run_at, host_name, scheduler_instance_id,
               build_sha, trigger_source, status, finished_at, exit_code, output FROM st_scheduled_task_history
        WHERE run_uid=:uid AND task_id=:task AND task_type=:kind AND trigger_source='scheduled'
          AND run_at<=:started AND (finished_at IS NULL OR finished_at>=:started) FOR UPDATE
    """), dict(uid=job.scheduler_run_uid, task=slot.id, kind=TASK, started=job.started_at)).mappings().one_or_none()
    if row and row["status"] == "running" and slot.last_run_status == "running" and not row["finished_at"]:
        return False
    # On a host restart the scheduler records exact owner absence instead of an exit code.
    if (not row or row["status"] not in {"failed", "timeout", "stopped"} or not row["finished_at"]
            or read(dict(row)) is not None
            or (row["exit_code"] is None and not (
                row["status"] == "failed" and str(row["output"]).startswith("INTERRUPTED_OWNER_GONE:")))):
        raise RuntimeError("prior research owner termination not confirmed")
    return True


def _job_type(request):
    if "study" not in request:
        return JOB
    if request["study"] == DIP_HISTORY:
        from server.engine.planb_dip_history import request_for as dip_request
        if request != dip_request(request.get("source", "")):
            raise ValueError("invalid historical dip study")
        return JOB
    if request["study"] == PLANB:
        from server.engine.planb_inputs import validate_request
        validate_request(request)
        return JOB
    if request["study"] != UNIVERSE:
        raise ValueError("unknown research study")
    from server.engine.universe_replay import validate_request
    validate_request(request)
    return UNIVERSE


def enqueue(engine, request):
    """Register the business queue consumer once. Never enable the disabled native worker."""
    kind = _job_type(request)
    encoded = json.dumps(request, sort_keys=True)
    identity = _hash(encoded.encode())
    payload = dict(task_name="五万元因果回放", group_name="strategy_v2", task_type=TASK,
                   script_path=SCRIPT, script_args="", interval_minutes=0, cron_time="",
                   enabled=1, description="仅处理已登记的因果回放和全市场研究，无真实委托")
    upsert_scheduler_task(engine, payload, lookup_where="task_type=:t", lookup_params={"t": TASK},
                          update_exclude=set(payload))
    with engine.begin() as conn:
        slot = conn.execute(text("SELECT id,enabled,script_path,script_args,date_param,last_run_status "
                                 "FROM st_scheduled_tasks WHERE task_type=:t FOR UPDATE"), {"t": TASK}).one()
        job = conn.execute(text("SELECT job_id,job_type,status,scheduler_run_uid,started_at,idempotency_key,request_json "
                                "FROM st_job_v2 WHERE job_type IN (:t,:u) AND "
                                "(status IN ('PENDING','RUNNING') OR idempotency_key=:k) FOR UPDATE"),
                           {"t": JOB, "u": UNIVERSE, "k": identity}).all()
        job_id = identity[:32]
        if any(j.job_id != job_id for j in job):
            raise RuntimeError("another research scope is active")
        prior = job[0] if job else None
        if prior and (prior.job_type != kind or prior.idempotency_key != identity
                      or json.loads(prior.request_json) != request):
            raise RuntimeError("research request identity mismatch")
        if prior and prior.status == "COMPLETED":
            return job_id
        if not slot.enabled or slot.script_path != SCRIPT or slot.script_args or slot.date_param:
            raise RuntimeError("research scheduler binding unavailable or busy")
        if prior and prior.status in ("RUNNING", "FAILED"):
            if not _replay_owner_finished(conn, slot, prior):
                return job_id
        elif prior and prior.status == "PENDING":
            if slot.last_run_status in ("queued", "running"):
                return job_id
        elif prior:
            raise RuntimeError("research job state is not resumable")
        if slot.last_run_status == "running":
            raise RuntimeError("research scheduler binding unavailable or busy")
        if not job:
            conn.execute(text("INSERT INTO st_job_v2 (job_id,job_type,idempotency_key,request_json,status,"
                              "requested_by,requested_at) VALUES (:id,:t,:k,:r,'PENDING','research',NOW())"),
                         dict(id=job_id, t=kind, k=identity, r=encoded))
        elif prior.status in ("RUNNING", "FAILED"):
            resumed = conn.execute(text("""
                UPDATE st_job_v2 SET status='PENDING',started_at=NULL,finished_at=NULL,
                    scheduler_run_uid=NULL,error_code=NULL,error_message=NULL
                WHERE job_id=:id AND job_type=:task AND status=:prior AND scheduler_run_uid=:uid
            """), dict(id=job_id, task=kind, prior=prior.status, uid=prior.scheduler_run_uid))
            if resumed.rowcount != 1:
                raise RuntimeError("research job ownership changed")
        conn.execute(text("UPDATE st_scheduled_tasks SET last_run_status='queued',updated_at=NOW() "
                          "WHERE id=:id"), {"id": slot.id})
    return job_id


DAILY_SQL = """
SELECT /*+ MAX_EXECUTION_TIME(16000) */ k.stock_code, k.trade_date, k.open, k.close, k.high, k.low,
 k.pre_close, k.amount, k.short_name IS NULL OR k.short_name='' OR UPPER(k.short_name) LIKE '%ST%'
 OR k.short_name LIKE '%退%' AS excluded, COALESCE(k.quality_status='SUSPENDED',0) AS suspended,
 f.main_net_inflow AS flow, CAST(DATE_FORMAT(COALESCE(f.received_at,f.etl_sync_at),'%Y%m%d%H%i%s') AS UNSIGNED) AS available,
 k.data_source, k.source_time, k.received_at,k.quality_status,k.permission_status, k.volume,
 k.short_name IS NULL OR k.short_name='' AS unknown_name,
 f.data_source AS flow_source, f.quality_status AS flow_quality, f.permission_status AS flow_permission
FROM sm_stock_kline k LEFT JOIN sm_stock_capital_flow_daily f
 ON f.stock_code=k.stock_code AND f.trade_date=k.trade_date
WHERE k.trade_date BETWEEN :a AND :b AND k.k_type=1 AND k.adjust_type=0
 AND LEFT(k.stock_code,2) IN ('00','30','60','68')
"""
SECTOR_SQL = """
SELECT /*+ MAX_EXECUTION_TIME(16000) */ stock_code, snapshot_date AS effective, captured_at AS available,
 industry_name AS value FROM qmt_industry_member_snapshot
WHERE snapshot_date BETWEEN :a AND :b AND industry_type='申万一级'
AND quality_status='QMT_VALIDATED' AND captured_at >= snapshot_date
"""
SHARES_SQL = """
SELECT /*+ MAX_EXECUTION_TIME(16000) */ stock_code, change_date AS effective,
 GREATEST(change_date,etl_sync_at) AS available, total_shares AS value FROM si_stock_shares
WHERE change_date <= :b AND total_shares > 0 AND etl_sync_at IS NOT NULL
"""
MINUTE_SQL = text("""
SELECT /*+ MAX_EXECUTION_TIME(12000) */ stock_code,trade_time,price,volume,amount,data_source
FROM sm_stock_minute WHERE stock_code IN :codes AND trade_time BETWEEN :a AND :b
 AND trade_time=source_time AND SECOND(trade_time)=0 AND permission_status='SUPPORTED'
 AND quality_status IN ('VERIFIED','QMT_ATTESTED')
 AND data_source IN ('qmt_datadir','gj_big_qmt_inner','gj_qmt','sina_public_1m')
 ORDER BY stock_code, trade_time
""").bindparams(bindparam("codes", expanding=True))


def normalized_minutes(rows):
    out, totals, seen = {}, {}, set()
    for code, stamp, price, volume, amount, source in rows:
        hhmm = str(stamp)[11:16]
        if (code, hhmm) in seen:
            raise ValueError(f"duplicate minute {code} {stamp}")
        seen.add((code, hhmm))
        if None in (price, volume, amount) or price <= 0 or volume < 0 or amount < 0:
            continue
        # Validate volume units against the same minute's traded amount. Some archives use lots.
        price, volume, amount = map(float, (price, volume, amount))
        if volume > 0:
            ratio = amount / volume / price
            if 65 < ratio < 155:
                volume *= 100
            elif not .65 < ratio < 1.55:
                continue
        elif amount > 0:
            continue
        v, a = totals.get(code, (0, 0))
        v, a = v + volume, a + amount
        totals[code] = v, a
        out.setdefault(code, []).append((hhmm, price, a/v if v else None, volume))
    return out


def archive_matches(row):
    """Read raw exchange history only when unclassified legacy QMT data agrees."""
    record = archive_daily(row.stock_code, row.trade_date)
    return bool(record and all(abs(float(record[k]) - float(getattr(row, k))) < .0001
                               for k in ("open","high","low","close","pre_close","volume","amount")))


def restore_ex_reference(part):
    # Legacy QMT stored yesterday's actual close on this ex-date. Both native
    # day bars publish 28.47. Do not infer an opening reference from a payment.
    day, code = "2025-12-17", "600887"
    if day not in part.trade_date.values:
        return
    hit = (part.trade_date.eq(day) & part.stock_code.eq(code)
           & part.data_source.eq("gj_big_qmt_inner") & part.pre_close.eq(28.95))
    if hit.any():
        record = archive_daily(code, day)
        if not record or record["pre_close"] != 28.47:
            raise ValueError("unverified QMT reference for 600887 on 2025-12-17")
        part.loc[hit, "pre_close"] = record["pre_close"]


_GRID = frozenset(t[:5] for t in minute_time_grid() if t > "09:30:00")


def minute_snapshot(rows, codes, day, daily):
    bars = normalized_minutes(rows)
    by_code = {}
    for row in rows:
        by_code.setdefault(row[0], Counter())[row[-1]] += 1
    recovery, conflicts = {}, {}
    for code in codes:
        if _GRID.issubset(t for t, *_ in bars.get(code, [])):
            continue
        evidence = daily.get((code, day))
        if not evidence or evidence.get("suspended"):
            continue
        raw, error = archive_minutes(code, day, evidence["close"])
        if error:
            recovery[code] = error
            continue
        block = normalized_minutes(raw).get(code, [])
        if not _GRID.issubset(t for t, *_ in block):
            recovery[code] = "INCOMPLETE_ARCHIVE"
            continue
        prices = {t: px for t, px, *_ in block}
        differences = [(t, px, prices[t]) for t, px, *_ in bars.get(code, [])
                       if t in prices and abs(prices[t] - px) > .005]
        if differences:
            conflicts[code] = {"discarded_source_counts": by_code.get(code), "prices": differences}
            # A partial feed (including live snapshots taken before minute end)
            # cannot displace a complete native grid reconciled to BOTH daily
            # records. Use the entire native session, never mix the two tapes.
            native = archive_daily(code, day)
            if not (native and all(k in evidence and abs(native[k] - evidence[k]) < .0001
                                   for k in ("open", "close", "high", "low", "volume", "pre_close"))
                    and "amount" in evidence and abs(native["amount"] - evidence["amount"]) <= 1):
                recovery[code] = "PRICE_CONFLICT"
                continue
        bars[code] = block
        by_code[code] = Counter(r[-1] for r in raw)
        recovery[code] = "RECONCILED_NATIVE_GRID" if differences else "VERIFIED_ARCHIVE"
    return dict(bars=bars, sources=sum(by_code.values(), Counter()), recovery=recovery, conflicts=conflicts)


def flow_receipts(folder, digest, dates, hashes):
    from server.common.capital_flow_source_contract import EASTMONEY_DAILY_FLOW_SOURCES
    header = (folder / "flow_evidence.json").read_bytes()
    if _hash(header) != digest:
        raise ValueError("flow receipt digest mismatch")
    doc = json.loads(header)
    path = folder / "flow_receipts.csv.gz"
    if (doc["schema"] != "probiga.flow-receipts.v1" or doc["file"] != path.name
            or doc["unit"] != "CNY" or doc["timezone"] != "Asia/Shanghai"
            or doc["sha256"] != _hash(path.read_bytes())):
        raise ValueError("invalid flow evidence")
    data = pd.read_csv(path, dtype={"stock_code":str,"run_id":str})
    if (len(data) != doc["rows"] or data.duplicated(["trade_date","stock_code"]).any()
            or not data.source.eq("eastmoney_live").all()
            or not data.source_api.eq("probiga:push2delay_clist_get").all()
            or not data.flow_source.isin(EASTMONEY_DAILY_FLOW_SOURCES).all()):
        raise ValueError("invalid closing flow sample")
    hashes["flow_evidence.json"], hashes[path.name] = digest, doc["sha256"]
    batches = {}
    next_session = dict(zip(dates, dates[1:]))
    for day, group in data.groupby("trade_date"):
        info = doc["days"][day]
        if day not in next_session:
            continue
        cutoff = int(next_session[day].replace("-","")+"092600")
        known = pd.to_datetime(group.available.astype(str), format="%Y%m%d%H%M%S")
        checked = pd.to_datetime(group.checked_at)
        snap = pd.to_datetime(group.snapshot_at)
        if (len(group) != info["accepted"] or not group.run_id.eq(str(info["run_id"])).all()
                or not ((snap >= pd.Timestamp(day+" 15:00:00")) & (snap <= checked) & (checked <= known)
                        & (group.available < cutoff) & (group.original_available >= cutoff)).all()):
            raise ValueError(f"unverified flow time {day}")
        batches[day] = group
    return batches


def opening_prints(folder, digest, frame, sessions, hashes):
    """Match separate pre-continuous prints to the daily opening field, never a 09:31 bar."""
    path = folder / "auction_0930.npz"
    raw = path.read_bytes()
    if _hash(raw) != digest:
        raise ValueError("auction digest mismatch")
    with np.load(io.BytesIO(raw), allow_pickle=False) as data:
        days, codes = pd.Index(data["days"]), pd.Index(data["codes"])
        price, volume, amount = (data[k] for k in ("open", "volume", "amount"))
    if (not days.is_unique or not codes.is_unique or not set(sessions).issubset(days)
            or not codes.str.fullmatch(r"[0-9]{6}").all()
            or any(a.shape != (len(days),len(codes)) for a in (price,volume,amount))):
        raise ValueError("invalid auction axes")
    absent = np.isnan(price) & np.isnan(volume) & np.isnan(amount)
    valid = (np.isfinite(price) & np.isfinite(volume) & np.isfinite(amount)
             & (price > 0) & (volume > 0) & (amount > 0)
             & (np.abs(price*volume-amount) <= price*100+1))
    if not (absent | valid).all():
        raise ValueError("invalid auction print or turnover")
    i, j = days.get_indexer(frame.trade_date), codes.get_indexer(frame.stock_code)
    observed = price[i,j]
    match = (i >= 0) & (j >= 0) & (np.abs(frame.open.to_numpy()-observed) < .005)
    frame["auction_open"] = np.where(match, observed, np.nan)
    hashes[path.name] = digest


def industry_publications(folder, digest, hashes):
    """Replay public classification vintages. Local receipt is not the original publication."""
    path = folder / "industry_evidence.json"
    raw = path.read_bytes()
    if _hash(raw) != digest:
        raise ValueError("industry evidence digest mismatch")
    doc = json.loads(raw)
    if doc["schema"] != "probiga.capco-industry.v1" or not doc["snapshots"]:
        raise ValueError("invalid industry archive")
    result = []
    previous = ""
    for snapshot in doc["snapshots"]:
        stamp = snapshot["published"]
        period = snapshot["period_end"]
        received = datetime.fromisoformat(snapshot["received_at"])
        if (not previous < period or date.fromisoformat(period) >= date.fromisoformat(stamp)
                or received.tzinfo is None or received.date() < date.fromisoformat(stamp)
                or (result and stamp <= result[-1][0])
                or not re.fullmatch("[0-9a-f]{64}", snapshot["sha256"])):
            raise ValueError("invalid industry publication chronology")
        members = snapshot["members"]
        if not members or any(not re.fullmatch("[0-9]{6}", code)
                              or not re.fullmatch("[A-Z][0-9]{2}", sector)
                              for code, sector in members.items()):
            raise ValueError("invalid industry membership")
        result.append((stamp, {code: "CAPCO:" + sector for code, sector in members.items()}))
        previous = period
    hashes[path.name] = digest
    return tuple(result)


def reference_header(folder, digest):
    header = folder / "reference_evidence.json"
    raw = header.read_bytes()
    if _hash(raw) != digest:
        raise ValueError("share receipt digest mismatch")
    doc = json.loads(raw)
    if doc["schema"] != "probiga.reference-receipts.v1" or doc["timezone"] != "Asia/Shanghai":
        raise ValueError("invalid share evidence")
    return doc


def verified_shares(folder, digest, shares, hashes):
    header, path = folder / "reference_evidence.json", folder / "shares_receipts.csv.gz"
    doc = reference_header(folder, digest)
    meta = doc["shares"]
    if (meta["file"] != path.name or meta["field"] != "total_shares"
            or meta["sha256"] != _hash(path.read_bytes())):
        raise ValueError("invalid share evidence")
    rows = pd.read_csv(path, dtype={"stock_code":str})
    if (len(rows) != meta["rows"] or rows.stock_code.duplicated().any()
            or not (rows.source.eq("si_stock_shares") & rows.unit.eq("股") & rows.value.gt(0)
                    & rows.available.eq(doc["available"]) & rows.etl_sync_at.eq(doc["etl_sync_at"])
                    & (pd.to_datetime(rows.effective) <= pd.to_datetime(rows.etl_sync_at))
                    & (pd.to_datetime(rows.etl_sync_at) <= pd.to_datetime(rows.available))).all()):
        raise ValueError("invalid share publication time or size")
    keys = ["stock_code","effective","value"]
    matched = shares.reset_index().merge(rows[keys+["available"]], on=keys,
                                        suffixes=("_stored","_receipt"), validate="one_to_one")
    if len(matched) != len(rows):
        raise ValueError("share value or effective date mismatch")
    earlier = matched[matched.available_stored > matched.available_receipt]
    result = shares.copy()
    result.loc[earlier["index"],"available"] = earlier.available_receipt.to_numpy()
    hashes[header.name], hashes[path.name] = digest, meta["sha256"]
    return result


def apply_receipts(part, batches):
    for day in set(part.trade_date) & batches.keys():
        rows = batches[day]
        matched = part[part.trade_date.eq(day)].reset_index().merge(
            rows,on=["stock_code","trade_date","flow_source","flow"], validate="one_to_one",
            suffixes=("_stored","_receipt"))
        if len(matched)!=len(rows) or not matched.available_stored.eq(matched.original_available).all():
            raise ValueError(f"flow value or source mismatch {day}")
        part.loc[matched["index"],"available"] = matched.available_receipt.to_numpy()


class Market:
    def __init__(self, engine, folder, deadline):
        self.engine, self.folder, self.deadline = engine, folder, deadline
        self.sources, self.hashes, self.daily_counts = Counter(), {}, {}
        self.inventory = []
        self.minute_files = {}
        for p in sorted(folder.glob("????-??-??-*.json")):
            self._read_minutes(p)

    def _read_minutes(self, path):
        raw = path.read_bytes()
        key, digest = path.stem, _hash(raw)
        if key in self.hashes and self.hashes[key] != digest:
            raise ValueError(f"minute input changed {key[:10]}")
        doc = json.loads(raw)
        if key not in self.hashes:
            self.sources.update(doc["sources"])
            self.hashes[key] = digest
            prior = {}
            for code, bars in doc["bars"].items():
                original = self.minute_files.setdefault((key[:10], code), path)
                if original != path:
                    if original not in prior:
                        prior[original] = self._read_minutes(original)
                    if prior[original][code] != bars:
                        raise ValueError(f"conflicting minute input {key[:10]} {code}")
        return doc["bars"]

    def progress(self, unit, count, total):
        if time.monotonic() >= self.deadline:
            raise TimeoutError(f"research deadline at {unit}")
        save(self.folder / "progress.json", dict(current=unit, completed=count, total=total,
             last_progress_at=datetime.now().isoformat(), pid=os.getpid(),
             run_uid=os.environ.get("PROBIGA_SCHEDULER_HISTORY_RUN_UID")))

    def cached(self, name, sql, params):
        path = self.folder / (name + ".csv.gz")
        if not path.exists():
            with self.engine.connect() as conn:
                frame = pd.read_sql(text(sql), conn, params=params)
            tmp = path.with_suffix(".tmp")
            frame.to_csv(tmp, index=False, compression="gzip", encoding="utf8")
            tmp.replace(path)
        self.hashes[name] = _hash(path.read_bytes())
        return pd.read_csv(path, dtype={"stock_code":str}, low_memory=False)

    def inputs(self, request, *, historical_year=None):
        start = request["start"]
        if request.get("archive_digest"):
            proof = self.folder / "qmt_verified_replay_days.jsonl"
            digest = _hash(proof.read_bytes())
            if digest != request["archive_digest"]:
                raise ValueError("QMT archive evidence mismatch")
            self.hashes[proof.name] = digest
        warm = (date.fromisoformat(start) - timedelta(days=120)).isoformat()
        dates = self.cached("calendar", "SELECT trade_date FROM si_trade_calendar WHERE trade_status=1 "
                            "AND trade_date BETWEEN :a AND :b ORDER BY trade_date",
                            dict(a=warm, b=request["end"])).trade_date.tolist()
        if (len([d for d in dates if d < start]) < 65 or not dates
                or (historical_year is None and dates[-1] != request["end"])
                or (historical_year and (not dates[-1].startswith(f"{historical_year}-12-")
                                      or sum(d >= start for d in dates) < 200))):
            raise ValueError("insufficient calendar warmup or end is not a session")
        receipts = (flow_receipts(self.folder, request["flow_digest"], dates, self.hashes)
                    if request.get("flow_digest") else {})
        names = (reference_header(self.folder, request["reference_digest"]).get("name_evidence")
                 if request.get("reference_digest") else None)
        parts, batch = [], 10
        for i in range(0, len(dates), batch):
            days = dates[i:i+batch]
            self.progress("daily " + days[0], i, len(dates))
            part = self.cached("daily-" + days[0], DAILY_SQL, dict(a=days[0], b=days[-1]))
            apply_receipts(part, receipts)
            if names:
                from server.engine.replay_names import apply_names
                apply_names(part, self.folder, names, self.hashes)
            if set(part.trade_date) != set(days):
                raise ValueError(f"daily coverage differs from calendar {days[0]}")
            supported = part.permission_status.eq("SUPPORTED") & part.quality_status.isin(
                ["QMT_ATTESTED", "VERIFIED", "SOURCE_VERIFIED"])
            source_day = part.source_time.astype(str).str[:10]
            verified = supported & (source_day.eq(part.trade_date) | (
                part.source_time.isna() & part.quality_status.eq("SOURCE_VERIFIED")))
            legacy = (part.data_source.eq("gj_big_qmt_inner") & part.permission_status.isna()
                      & part.quality_status.isna() & source_day.eq(part.trade_date))
            verified_local = pd.Series(False, index=part.index)
            for row in part[legacy].itertuples():
                verified_local.at[row.Index] = archive_matches(row)
            verified |= verified_local
            restore_ex_reference(part)
            invalid_flow = ((part.flow_permission.notna() & part.flow_permission.ne("SUPPORTED"))
                            | (part.flow_quality.notna() & ~part.flow_quality.isin(
                                ["QMT_ATTESTED", "VERIFIED", "SOURCE_VERIFIED"]))
                            | part.flow_source.isna())
            part.loc[invalid_flow, "flow"] = float("nan")
            for d, group in part.groupby("trade_date"):
                self.daily_counts[d] = dict(rows=len(group), verified=int(verified.loc[group.index].sum()),
                    archive_matches=int(verified_local.loc[group.index].sum()),
                    reconciled_flows=len(receipts.get(d, ())),
                    unknown_name=int(group.unknown_name.sum()), flow_rows=int(group.flow.count()),
                    late_archive=int((group.received_at.fillna("unknown").astype(str).str[:10] > d).sum()))
            parts.append(part[verified | part.suspended.eq(1)].drop(
                columns=["data_source", "source_time", "received_at","quality_status","permission_status",
                         "flow_source","flow_quality","flow_permission"]))
        self.progress("reference", len(dates), len(dates))
        refs = dict(a=warm, b=request["end"])
        sectors = self.cached("sectors", SECTOR_SQL, refs)
        shares = self.cached("shares", SHARES_SQL, refs)
        if request.get("reference_digest"):
            shares = verified_shares(self.folder, request["reference_digest"], shares, self.hashes)
        frame = pd.concat(parts, ignore_index=True)
        parts.clear()
        if request.get("auction_digest"):
            opening_prints(self.folder, request["auction_digest"], frame,
                           [d for d in dates if d >= start], self.hashes)
        signals, daily, coverage = build_signals(frame, dates, sectors, shares, start, request["last_signal"])
        self.daily = daily
        if request.get("industry_digest"):
            daily.industry_publications = industry_publications(self.folder, request["industry_digest"], self.hashes)
        self.calendar = dates
        if dates:
            from server.engine.replay_actions import load_actions
            path = self.folder / "dividends.json"
            if not path.exists():
                save(path, load_actions(self.engine, start, request["end"]))
            raw = path.read_bytes()
            self.hashes[path.name] = _hash(raw)
            actions = json.loads(raw)
            daily.actions = {(row["code"], row["ex_date"]):row for row in actions}
            if len(daily.actions) != len(actions):
                raise ValueError("ambiguous distribution")
        if request.get("history_from") is not None:
            from server.engine.selection_study import minute_selections
            from server.engine.registry_research import registry_signals
            from server.engine.paper_research import paper_signals
            index = {row["date"]:row for row in coverage}
            def attach(picks, counts):
                for c in counts:
                    if c["date"] not in index:
                        raise ValueError("unexpected research date")
                    index[c["date"]].update({k:v for k,v in c.items() if k not in ("signal_date","date")})
                signals.extend(picks)
            attach(*minute_selections(daily, dates, start, request["last_signal"], index))
            for fn in (registry_signals, paper_signals):
                name = fn.__name__
                self.progress(name, 0, len(index))
                path = self.folder / (name + ".json")
                if not path.exists():
                    kwargs = dict(progress=self.progress) if fn is registry_signals else {}
                    features = frame if fn is registry_signals else daily
                    generated = fn(self.engine, features, dates, sectors, shares, start, request["last_signal"], **kwargs)
                    save(path, generated)
                raw = path.read_bytes()
                self.hashes[path.name] = _hash(raw)
                observed = json.loads(raw)
                attach(observed["signals"], observed["coverage"])
                self.inventory.extend(observed["inventory"])
                self.progress(name, len(index), len(index))
        return [d for d in dates if d >= start], signals, daily, coverage

    def prepare(self, day, codes):
        self.day, self.data = day, {}
        # A changed holding path can request a subset or add positions. Use the
        # same captured tape per stock/session and fetch only the new securities.
        paths = {self.minute_files[day, code] for code in codes if (day, code) in self.minute_files}
        for path in sorted(paths):
            for code, bars in self._read_minutes(path).items():
                if self.minute_files[day, code] == path:
                    self.data[code] = bars
        codes = sorted(set(codes) - self.data.keys())
        if not codes:
            return
        key = day + "-" + _hash(",".join(codes).encode())[:16]
        path = self.folder / (key + ".json")
        if not path.exists():
            with self.engine.connect() as conn:
                rows = conn.execute(MINUTE_SQL, dict(codes=codes, a=day+" 09:30:00", b=day+" 15:00:00")).all()
            save(path, minute_snapshot(rows, codes, day, self.daily))
        self.data.update(self._read_minutes(path))

    def get(self, key):
        code, day = key
        if day != self.day:
            raise ValueError("minute date mismatch")
        return self.data.get(code)


def contribution(book):
    """Remove one positive net P&L, without changing subsequent executions or sizes."""
    if (not book["trades"] or book["return_pct"] is None or book["missing"]
            or book.get("open_positions") or book.get("holding")
            or not all(book.get("checks", {}).values())):
        return dict(best_pnl_cny=None, ex_best_pct=None)
    best = max(0., max(t["pnl"] for t in book["trades"]))
    return dict(best_pnl_cny=best, ex_best_pct=round(book["return_pct"] - best/500, 6))


def _half(stamp):
    return "h1" if stamp[5:7] <= "06" else "h2"


def _top3(book, half=None):
    # Stable sort resolves equal profits in the original ledger's exit order.
    return sorted((t for t in book["trades"] if t["pnl"] > 0
                   and (half is None or _half(t["exit_at"]) == half)), key=lambda t: -t["pnl"])[:3]


def _diagnostics(book):
    values = contribution(book)
    winners = _top3(book) if values["best_pnl_cny"] is not None else None
    count = len(winners) if winners is not None else None
    amount = round(sum(t["pnl"] for t in winners), 2) if count == 3 else None
    values.update(top3_count=count, top3_pnl_cny=amount,
                  ex_top3_pct=round(book["return_pct"] - amount/500, 6) if count == 3 else None)
    periods = book["periods"]
    years = {key[:4] for key in periods}
    # An exit across the boundary mixes the prior period's unrealized gain into this period.
    cross = len(years) == 1 and len(periods) > 1 and (
        any(_half(t["entry_at"]) != _half(t["exit_at"]) for t in book["trades"])
        or any(_half(p["entry_at"]) == "h1" for p in book.get("open_positions", ())))
    values["cross_half_position"] = cross
    for half in ("h1", "h2"):
        period = periods.get(next(iter(years)) + "-" + half.upper()) if len(years) == 1 else None
        values[half + "_trades"] = period["trades"] if period else None
        values[half + "_return_pct"] = (period["return_pct"] if period and period["trades"]
                                        and all(book["checks"].values()) and not book["missing"] else None)
        start = period["start_equity"] if period else None
        best = _top3(book, half) if period and winners is not None and not cross else None
        amount = round(sum(t["pnl"] for t in best), 2) if best and len(best) == 3 else None
        values[half + "_start_equity"] = start
        values[half + "_top3_count"] = len(best) if best is not None else None
        values[half + "_top3_pnl_cny"] = amount
        values[half + "_ex_top3_pct"] = (round(round(period["end_equity"] - start - amount, 2) * 100 / start, 6)
                                         if amount is not None and start > 0 else None)
    return values


def _summary(grouped, coverage):
    from server.engine.causal_replay import _STRATEGIES
    rows = []
    for cost, group in grouped.items():
        for name, book in group.items():
            book["checks"] = audit_book(book)
            # Only W4_LOCK shares its underlying W4 eligibility count.
            lanes = tuple("W4" if w == "W4_LOCK" else w for w in _STRATEGIES.get(name, (name,)))
            applicable = [item for item in coverage if all(w in item for w in lanes)]
            dates = sum(all(item[w] > 0 for w in lanes) for item in applicable)
            metrics = bool(book["trades"]) and all(book["checks"].values())
            rows.append(dict(strategy=name, cost_bps=round(cost*10000), trades=len(book["trades"]),
                             return_pct=book["return_pct"] if metrics else None,
                             max_drawdown_pct=book["max_drawdown_pct"] if metrics else None,
                             open_positions=len(book["open_positions"]), missing=len(book["missing"]),
                             eligible_days=dates, decision_days=len(applicable), **_diagnostics(book)))
    return rows


def _history(market, request):
    """Prior-calendar-year cash accounts, strictly separate from minute evidence."""
    from server.engine.close_study import daily_study
    current = int(request["start"][:4])
    historical = {}
    for year in range(request["history_from"], current+1):
        path = market.folder / f"close-{year}.json"
        if not path.exists():
            if year == current:
                source, first = market, request["start"]
            else:
                first = f"{year}-01-01"
                archive = market.folder / str(year)
                archive.mkdir(exist_ok=True)
                source = Market(market.engine, archive, market.deadline)
                source.progress = market.progress
                source.inputs(dict(start=first, end=f"{year}-12-31", last_signal=f"{year}-12-01"),
                              historical_year=year)
                source.daily.industry_publications = market.daily.industry_publications
            market.progress(f"close study {year}",year-request["history_from"],current-request["history_from"]+1)
            doc = daily_study(source.daily, source.calendar, first, source.calendar[-1], COSTS)
            doc["inputs"] = {k:v for k,v in source.hashes.items() if k.startswith("daily-") or k=="calendar"}
            if request.get("industry_digest"):
                doc["inputs"]["industry_evidence.json"] = request["industry_digest"]
            doc["quality"] = source.daily_counts
            save(path, doc)
            del source
        raw = path.read_bytes()
        market.hashes[path.name] = _hash(raw)
        historical[str(year)] = [
            dict(strategy=name,cost_bps=round(float(rate)*10000),trades=len(book["trades"]),
                 return_pct=book["return_pct"],max_close_drawdown_pct=book["max_close_drawdown_pct"],
                 missing=len(book["missing"]), open_positions=int(bool(book["holding"])), **contribution(book))
            for rate,group in json.loads(raw)["accounts"].items() for name,book in group.items()]
    return historical


def _without_winner(result, summary, market, dates, signals, rules, coverage):
    """Post-hoc stress only. Replay the changed cash, occupancy and drawdown path."""
    costs = (.005, .01)
    names = sorted({r["strategy"] for r in summary if r["cost_bps"] in (50,100)
                    and (r["ex_best_pct"] or 0) > 0})
    if not names:
        return []
    omit = {}
    for cost in costs:
        for name in names:
            trades = result[cost][name]["trades"]
            top = max(trades, key=lambda t: t["pnl"], default=None)
            if top and top["pnl"] > 0:
                omit[cost,name] = (top["entry_at"][:10], top["code"], top["weapon"])
    stress = replay_costs(dates, signals, market.daily, market, strategies=names, policies=rules,
                          slippages=costs, omit_entries=omit,
                          progress=lambda n,t,d: market.progress("without winner "+d,n,t),
                          checkpoint=market.folder / "without-winner-progress.json")
    rows = _summary(stress, coverage)
    for row in rows:
        key = row["cost_bps"]/10000, row["strategy"]
        row["omitted_entry"] = omit.get(key)
        book = stress[key[0]][key[1]]
        if sum(o.get("reason") == "OMITTED_WINNER_STRESS" for o in book["orders"]) != int(key in omit):
            raise ValueError("winner omission mismatch")
    path = market.folder / "without-winner.json"
    save(path, stress)
    market.hashes[path.name] = _hash(path.read_bytes())
    return rows


def _without_top3(result, summary, market, dates, signals, rules, coverage, *, by_half=False):
    """Counterfactual full-window replay. Target the original fills, never the rerun winners."""
    cost = .01
    if by_half:
        names = sorted(r["strategy"] for r in summary if r["cost_bps"] == 100
                       and r["h1_ex_top3_pct"] is not None and r["h2_ex_top3_pct"] is not None)
        halves, tag = ("h1", "h2"), "half-top3"
    else:
        names = sorted(r["strategy"] for r in summary if r["cost_bps"] == 100 and r["top3_count"] == 3
                       and (r["ex_top3_pct"] > 0 or r["strategy"] == "C_TIME"))
        halves, tag = (None,), "top3"
    omit = {(cost, name): [(t["entry_at"][:10], t["code"], t["weapon"])
                            for half in halves for t in _top3(result[cost][name], half)] for name in names}
    stress = {}
    if names:
        stress = replay_costs(dates, signals, market.daily, market, strategies=names, policies=rules,
                              slippages=(cost,), omit_entries=omit,
                              progress=lambda n,t,d: market.progress(f"without {tag} {d}",n,t),
                              checkpoint=market.folder / f"without-{tag}-progress.json")
    rows = _summary(stress, coverage)
    for row in rows:
        name = row["strategy"]
        targets = omit[cost, name]
        book = stress[cost][name]
        orders = book["orders"]
        reasons = []
        for day, code, weapon in targets:
            matches = [o for o in orders if o["side"] == "BUY"
                       and o.get("reserved_at", o["decision_at"]) == day + " " + getattr(market.daily, "open_time", "09:26")
                       and o["code"] == code and o["weapon"] == weapon]
            if (not matches and book["equity"] is None
                    and any(g["date"] <= day for g in book["missing"])):
                reasons.append("UNREACHED_AFTER_GAP")
                continue
            if (len(matches) != 1 or matches[0]["status"] != "UNFILLED"
                    or not matches[0].get("top3_target") or matches[0].get("reason") not in {
                        "OMITTED_WINNER_STRESS", "SLOTS_FULL", "INDUSTRY_OCCUPIED", "DUPLICATE_POSITION",
                        "UNKNOWN_INDUSTRY_SINGLE_POSITION", "DRAWDOWN_PAUSE", "LOT_OR_CASH"}):
                raise ValueError("top3 omission mismatch")
            reasons.append(matches[0]["reason"])
        count = reasons.count("OMITTED_WINNER_STRESS")
        if (len(targets) != 3 * len(halves) or count == 0
                or count != sum(o.get("reason") == "OMITTED_WINNER_STRESS" for o in orders)):
            raise ValueError("top3 omission count mismatch")
        unreached = reasons.count("UNREACHED_AFTER_GAP")
        row.update(omitted_entries=targets, omission_reasons=reasons, omitted_count=count,
                   blocked_count=len(targets)-count-unreached, unreached_count=unreached)
    path = market.folder / f"without-{tag}.json"
    save(path, stress)
    market.hashes[path.name] = _hash(path.read_bytes())
    return rows


def run(engine, folder, request):
    market = Market(engine, folder, time.monotonic() + 1200)
    dates, signals, daily, coverage = market.inputs(request)
    expanded = "history_from" in request
    rules = {}
    if expanded:
        from server.engine.selection_study import policies
        rules = policies()
    save(folder / "selection.json", dict(signals=signals, coverage=coverage))
    def progress(n, total, day):
        market.progress("replay " + day, n, total)
    result = replay_costs(dates, signals, daily, market, slippages=COSTS, progress=progress,
                          checkpoint=folder / "ledger-progress.json", policies=rules)
    summary = _summary(result, coverage)
    audits = [b["checks"] for group in result.values() for b in group.values()]
    checks = {k: all(r[k] for r in audits) for k in ("cash", "positions", "causality")}
    checks["coverage"] = bool(coverage) and not any(r["missing"] for r in summary) and all(
        d["universe"] == d["W1"] == d["W2"] == d["W3"] == d["W4"] for d in coverage)
    checks["out_of_sample"] = False  # these strategy designs have been selected using this history
    save(folder / "books.json", result)
    # Independent 40-session diagnostics. Never splice their accounts into
    # a full-history account, or count overlapping history as out-of-sample.
    windows = {}
    for offset, key in ((120, "first40"), (80, "middle40"), (40, "recent")):
        if len(dates) < offset or len(dates) <= 40:
            continue
        window = dates[-offset:][:40]
        selected = [s for s in signals if window[0] <= s["date"] <= window[-1]]
        evidence = [c for c in coverage if window[0] <= c["date"] <= window[-1]]
        snapshot = replay_costs(window, selected, daily, market, slippages=COSTS,
                                progress=lambda n,t,d: market.progress(key + " " + d, n, t),
                                checkpoint=folder / (key + "-progress.json"), policies=rules)
        rows = _summary(snapshot, evidence)
        path = folder / (key + ".json")
        save(path, snapshot)
        windows[key + "_hash"] = _hash(path.read_bytes())
        windows[key + "_summary"] = rows
    if expanded:
        windows["without_winner_summary"] = _without_winner(result, summary, market, dates, signals, rules, coverage)
        windows["without_top3_summary"] = _without_top3(result, summary, market, dates, signals, rules, coverage)
        windows["half_top3_scope"] = "ALL_ELIGIBLE"
        windows["without_half_top3_summary"] = _without_top3(
            result, summary, market, dates, signals, rules, coverage, by_half=True)
        windows.update(close_summary=_history(market, request), inventory=market.inventory, policies=rules)
        if request["end"] >= "2026-07-27":
            from server.engine.etf_research import etf_study
            from sqlalchemy.exc import SQLAlchemyError
            market.progress("ETF", 0, 1)
            path = folder / "etf.json"
            try:
                etf = etf_study(engine, max("2026-07-27", request["start"]), request["end"])
            except (ValueError, RuntimeError, SQLAlchemyError) as exc:
                etf = dict(status="BLOCKED", reason=type(exc).__name__,
                           gaps=[str(exc)[:180]] if isinstance(exc, ValueError) else [])
            save(path, etf)
            market.hashes[path.name] = _hash(path.read_bytes())
            windows["etf_summary"] = dict(start=max("2026-07-27",request["start"]),
                end=request["end"],complete=etf["status"]=="COMPLETE",
                return_pct=etf.get("return_pct"),max_close_drawdown_pct=etf.get("max_close_drawdown_pct"),
                unfilled=etf.get("unfilled"),order_count=len(etf.get("orders",[])),
                open_positions=len(etf.get("open_positions",{})),missing=len(etf["gaps"]))
            for item in market.inventory:
                if item["key"] == "etf_trend_risk":
                    item.update(variant="ETF_MONTHLY", variant_status=etf["status"],
                                reason="月度目标独立账户，前收冻量，卖款次日可用。详见 etf.json")
    save(folder / "sources.json", dict(hashes=dict(sorted(market.hashes.items())),
                                       minutes=dict(sorted(market.sources.items())), daily=market.daily_counts))
    report = dict(mode="HISTORICAL_REPLAY", request=request, dates=dates, checks=checks, summary=summary,
                  excluded_buy_prefixes=["688"],
                  source_hash=_hash((folder / "sources.json").read_bytes()),
                  books_hash=_hash((folder / "books.json").read_bytes()),
                  selection_hash=_hash((folder / "selection.json").read_bytes()),
                  funding_eligible=False, real_order_authority=False)
    report.update(windows)
    save(folder / "replay.json", report)
    return _hash((folder / "replay.json").read_bytes())


def worker(engine):
    uid = os.environ.get("PROBIGA_SCHEDULER_HISTORY_RUN_UID")
    if not uid or os.environ.get("PROBIGA_SCHEDULER_TASK_TYPE") != TASK:
        raise RuntimeError("independent scheduler execution required")
    with engine.begin() as conn:
        identity = conn.execute(text("""
            SELECT h.scheduler_instance_id,h.build_sha FROM st_scheduled_task_history h
            JOIN st_scheduler_runtime s ON s.instance_id=h.scheduler_instance_id AND s.build_sha=h.build_sha
            WHERE h.run_uid=:uid AND h.status='running' AND h.trigger_source='scheduled'
            AND h.task_type=:task AND s.executor_role='linux_standalone' AND s.mode='standalone'
            AND s.heartbeat_at >= NOW() - INTERVAL 5 MINUTE
            """), dict(uid=uid, task=TASK)).one()
        job = conn.execute(text("SELECT job_id,job_type,idempotency_key,request_json FROM st_job_v2 "
                                "WHERE job_type IN (:t,:u) AND status='PENDING' FOR UPDATE"),
                           {"t": JOB, "u": UNIVERSE}).one_or_none()
        if not job:
            return {"status":"idle"}
        conn.execute(text("UPDATE st_job_v2 SET status='RUNNING',started_at=NOW(),scheduler_run_uid=:uid "
                          "WHERE job_id=:id"), dict(uid=uid,id=job.job_id))
    try:
        request = json.loads(job.request_json)
        key = _hash(json.dumps(request, sort_keys=True).encode())
        if job.job_type != _job_type(request) or job.idempotency_key != key or job.job_id != key[:32]:
            raise ValueError("research request identity mismatch")
        if job.job_type == UNIVERSE:
            from server.engine.universe_replay import run as execute
        elif request.get("study") == DIP_HISTORY:
            from server.engine.planb_dip_history import run as execute
        elif request.get("study") == PLANB:
            from server.engine.planb_inputs import run as execute
        elif request != request_for(request["start"], request["end"], request["last_signal"],
                                  request.get("history_from"),request.get("archive_digest"),request.get("flow_digest"),
                                  request.get("reference_digest"), request.get("auction_digest"),
                                  request.get("industry_digest")):
            raise ValueError("research protocol changed after registration")
        else:
            execute = run
        folder = root() / job.job_id
        folder.mkdir(parents=True, exist_ok=True)
        save(folder / "run.json", dict(request=request, scheduler=identity.scheduler_instance_id,
             build=identity.build_sha, run_uid=uid, job_id=job.job_id, pid=os.getpid()))
        receipt = execute(engine, folder, request)
        if not re.fullmatch("[0-9a-f]{64}", receipt):
            raise ValueError("invalid research receipt")
    except Exception as exc:
        with engine.begin() as conn:
            conn.execute(text("UPDATE st_job_v2 SET status='FAILED',finished_at=NOW(),error_code=:code,"
                              "error_message=:message WHERE job_id=:id AND scheduler_run_uid=:uid"),
                         dict(id=job.job_id, uid=uid, code=type(exc).__name__, message=str(exc)[:480]))
        raise
    with engine.begin() as conn:
        if conn.execute(text("UPDATE st_job_v2 SET status='COMPLETED',finished_at=NOW(),result_ref=:receipt "
                             "WHERE job_id=:id AND scheduler_run_uid=:uid AND status='RUNNING'"),
                        dict(receipt=receipt, id=job.job_id, uid=uid)).rowcount != 1:
            raise RuntimeError("lost research job ownership")
    return dict(status="COMPLETED", job_id=job.job_id, result_ref=receipt, funding_eligible=False)


def submit_and_review(engine, request):
    from tools.cross_review_replay import review
    job_id = enqueue(engine, request)
    print(json.dumps(dict(registered=job_id)), flush=True)
    folder = root() / job_id
    deadline = time.monotonic() + 1500
    last, changed = "", time.monotonic()
    while time.monotonic() < deadline:
        with engine.connect() as conn:
            state = conn.execute(text("SELECT status,error_message,result_ref FROM st_job_v2 WHERE job_id=:id"),
                                 {"id":job_id}).one()
        if state.status == "FAILED":
            raise RuntimeError(f"replay {job_id}: {state.error_message}")
        if state.status == "COMPLETED":
            path = folder / "replay.json"
            if _hash(path.read_bytes()) != state.result_ref:
                raise RuntimeError("replay receipt mismatch")
            report = json.loads(path.read_bytes())
            for key in ("first40", "middle40", "recent"):
                if key + "_hash" in report and _hash((folder / (key + ".json")).read_bytes()) != report[key + "_hash"]:
                    raise RuntimeError(f"{key} evidence mismatch")
            for key, field in (("books", "books_hash"), ("sources","source_hash"), ("selection","selection_hash")):
                if _hash((folder / (key + ".json")).read_bytes()) != report[field]:
                    raise RuntimeError(f"evidence mismatch: {key}")
            print("Replay recorded", path, flush=True)
            if "close_summary" in report:
                hashes = json.loads((folder / "sources.json").read_bytes())["hashes"]
                if report.get("without_winner_summary") and _hash((folder / "without-winner.json").read_bytes()) != hashes["without-winner.json"]:
                    raise RuntimeError("winner stress digest mismatch")
                for field, file in (("without_top3_summary", "without-top3.json"),
                                    ("without_half_top3_summary", "without-half-top3.json")):
                    if field not in report or _hash((folder / file).read_bytes()) != hashes[file]:
                        raise RuntimeError(f"{file} stress digest mismatch")
                if "etf_summary" in report and _hash((folder / "etf.json").read_bytes()) != hashes["etf.json"]:
                    raise RuntimeError("ETF study digest mismatch")
                for year in report["close_summary"]:
                    file = f"close-{int(year)}.json"
                    if _hash((folder / file).read_bytes()) != hashes[file]:
                        raise RuntimeError("close study digest mismatch")
            verdict = review(path, folder / "review", 150)
            if verdict["status"] != "COMPLETE":
                raise RuntimeError("cross review incomplete, see review/receipt.json")
            return
        mark = state.status + _progress_text(folder)
        if mark != last:
            last, changed = mark, time.monotonic()
            print(mark, flush=True)
        if time.monotonic() - changed > 300:
            raise TimeoutError(f"no checkpoint progress {job_id}: {mark}")
        time.sleep(4)
    raise TimeoutError("scheduler replay observation deadline exceeded")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    submit = parser.add_mutually_exclusive_group()
    submit.add_argument("--submit", nargs=3, metavar=("FIRST_SESSION", "LAST_SESSION", "LAST_SIGNAL"))
    submit.add_argument("--planb-study", metavar="SOURCE_JOB", help="Register Plan B research only; the standalone scheduler executes it")
    submit.add_argument("--dip-history", metavar="SHA256", help="Register a paired first-dip study on a sealed daily and minute panel")
    parser.add_argument("--history-from",type=int,help="Expand selection studies and test independent close rules from this year")
    parser.add_argument("--archive-digest",help="SHA-256 of newly reconciled market evidence")
    parser.add_argument("--flow-digest",help="SHA-256 of staged verified close-flow receipts")
    parser.add_argument("--reference-digest",help="SHA-256 of verified share and pre-open name evidence")
    parser.add_argument("--auction-digest",help="SHA-256 of the independent 09:30 opening print archive")
    parser.add_argument("--industry-digest", help="SHA-256 of staged historical CAPCO publications")
    args = parser.parse_args()
    if (args.planb_study or args.dip_history) and sum(v is not None for v in vars(args).values()) != 1:
        parser.error("Plan B studies use only their own archived evidence")
    load_project_env()
    engine = create_batch_engine(pool_timeout=5, connect_args=dict(connect_timeout=5,read_timeout=24,write_timeout=15))
    try:
        if args.dip_history is not None:
            from server.engine.planb_dip_history import request_for as dip_request
            print(json.dumps(dict(registered=enqueue(engine, dip_request(args.dip_history)))))
        elif args.planb_study is not None:
            from server.engine.planb_inputs import request_for as planb_request
            print(json.dumps(dict(registered=enqueue(engine, planb_request(engine, args.planb_study)))))
        elif args.submit:
            submit_and_review(engine, request_for(*args.submit, args.history_from, args.archive_digest,
                                                   args.flow_digest, args.reference_digest, args.auction_digest,
                                                   args.industry_digest))
        else:
            print(json.dumps(worker(engine)))
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
