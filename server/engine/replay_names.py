"""Pre-open eligibility evidence from two archived QMT captures, never the live catalog."""
from datetime import datetime
import gzip
from hashlib import sha256
import json
from pathlib import Path


# Trading day -> observation date, original scope and digest of the instrument partitions.
_BATCHES = {
    "2026-10-22": ("2026-10-22", "dd32c876f9842a66d225a114d6d119f594fd90f0f5dff16fb6a9ead36474740b",
                   "17a45360cf4ee9cb638c3853e6e67991d936ce98e902d828273461c0afdaa93f"),
    "2026-11-23": ("2026-11-22", "4e05cf33d25023c3ce4d37f98433f900d7902de5119ba8782863efe3fed8152e",
                   "631447fc864c08068d21fb8fdd4bfcfa741ad9ebba4516e0e9fe802d6acb83b8"),
}

# Bind the portable files (including the per-code observations and notices)
# independently of the replay request so a re-signed substitute cannot qualify.
_FILES = {
    "2026-10-22": "1470d76af546c16e72af95b3e530128ae58672156b04afce2a1d5351959f259e",
    "2026-11-23": "d3c5d0254a657a22be51718ef3e94e12e627dd62fe9375761c121dc02d6ae744",
}

# Effective on this session, published before it. Retain the observed name separately.
_NOTICES = {
    "2026-10-22": {"301718": ("通则康威", "通则康威", "2026-10-21/1225613171", "IPO")},
    "2026-11-23": {
        "002122": ("ST汇洲", "汇洲智能", "2026-11-20/1225679977", "ST_REMOVED"),
        "300351": ("永贵电器", "永贵智能", "2026-11-21/1225682712", "RENAME"),
        "603955": ("大千生态", "灵动股份", "2026-11-18/1225676227", "RENAME"),
    },
}


def _extract(root, day):
    from integrations.bigqmt.reference_capture import SCHEMA, _digest

    observation, scope, expected = _BATCHES[day]
    records, partitions = {}, {}
    for path in sorted((Path(root) / scope).glob("partition-*.json.gz")):
        with gzip.open(path, "rb") as stream:
            part = json.loads(stream.read(2_000_000))
        req = part["request"]
        if req["method"] != "instrument_details":
            continue
        digest = part.pop("sha256")
        evidence = part["evidence"]
        stamp = evidence["captured_at"]
        start, end = map(datetime.fromisoformat, (evidence["started_at"], stamp))
        if (part["schema"] != SCHEMA or _digest(part) != digest or _digest(part["scope"]) != scope
                or path.name != f"partition-{_digest(req)}.json.gz" or not req["kwargs"]["iscomplete"]
                or part["scope"]["observation_date"] != observation or end.date().isoformat() != observation
                or not start <= end < datetime.fromisoformat(day + "T09:26:00")):
            raise ValueError(f"invalid name partition or observation time {day}")
        for capability in (evidence["capabilities_before"], evidence["capabilities_after"]):
            if (capability["source"] != "gj_big_qmt_inner" or capability["status"] != "ok"
                    or capability["read_only"] is not True or capability["real_order_authority"] is not False
                    or capability["strategy_identity_status"] != "BOUND"):
                raise ValueError(f"unverified QMT name source {day}")
        requested, = req["args"]
        rows = part["value"]["rows"]
        if sorted(requested) != sorted(row["qmt_code"] for row in rows):
            raise ValueError(f"QMT name batch coverage differs {day}")
        partitions[digest] = stamp
        for row in rows:
            code, name = row["stock_code"], row["short_name"]
            if not code.startswith(("00", "30", "60", "68")):
                continue
            exchange = "SH" if code.startswith("6") else "SZ"
            if row["qmt_code"] != code + "." + exchange:
                continue  # e.g. the SH index 000001.SH is not the SZ stock.
            if code in records or row["exchange"] != exchange or len(code) != 6 or not code.isdigit():
                raise ValueError(f"ambiguous name identity {day} {code}")
            if not name or not name.strip():
                continue
            notice = _NOTICES.get(day, {}).get(code)
            if not notice and not 19900000 < (row["list_date"] or 0) <= int(day.replace("-", "")):
                continue
            records[code] = [name.strip(), digest]
    if _digest(sorted(partitions)) != expected:
        raise ValueError(f"unverified name partition set {day}")
    notices = {}
    for code, (prior, name, article, kind) in _NOTICES.get(day, {}).items():
        if code not in records or records[code][0] != prior or article[:10] >= day:
            raise ValueError(f"unmatched name notice {day} {code}")
        notices[code] = dict(effective=day, name=name, kind=kind,
                             url=f"https://static.cninfo.com.cn/finalpage/{article}.PDF")
    return dict(schema="probiga.replay-names.v1", timezone="Asia/Shanghai", trade_date=day,
                observation_date=observation, scope=scope, source="gj_big_qmt_inner",
                partitions=partitions, records=records, notices=notices)


def _metadata(doc, raw):
    return dict(file=f"names-{doc['trade_date']}.json", sha256=sha256(raw).hexdigest(),
                rows=len(doc["records"]), observation_date=doc["observation_date"],
                last_observed_at=max(doc["partitions"].values()), scope=doc["scope"])


def build_name_evidence(folder, archive_root):
    """Offline only. Copy the returned mapping into the digest-bound reference header."""
    from integrations.bigqmt.reference_capture import _canonical

    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    result = {}
    for day in _BATCHES:
        doc = _extract(archive_root, day)
        raw = _canonical(doc)
        result[day] = meta = _metadata(doc, raw)
        if meta["sha256"] != _FILES[day]:
            raise ValueError(f"name evidence differs from verified observations {day}")
        path = folder / meta["file"]
        if path.exists():
            if path.read_bytes() != raw:
                raise ValueError(f"name evidence already differs {day}")
        else:
            with path.open("xb") as stream:
                stream.write(raw)
    return result


def apply_names(part, folder, name_evidence, hashes):
    """Resolve missing ST/retirement flags only. Never overwrite an observed daily name."""
    if not name_evidence:
        return part
    for day in sorted(set(part.trade_date).intersection(name_evidence)):
        if day not in _BATCHES:
            raise ValueError("unrecognized name evidence date")
        path = Path(folder) / f"names-{day}.json"
        raw = path.read_bytes()
        if sha256(raw).hexdigest() != _FILES[day]:
            raise ValueError(f"name evidence digest mismatch {day}")
        doc = json.loads(raw)
        meta = _metadata(doc, raw)
        if (meta != name_evidence[day] or doc["trade_date"] != day
                or meta["scope"] != _BATCHES[day][1] or meta["observation_date"] != _BATCHES[day][0]
                or datetime.fromisoformat(meta["last_observed_at"]) >= datetime.fromisoformat(day + "T09:26:00")):
            raise ValueError(f"name receipt mismatch {day}")
        hashes[path.name] = meta["sha256"]
        excluded = {c: "ST" in name.upper() or "退" in name for c, (name, _) in doc["records"].items()}
        for code, notice in doc["notices"].items():
            excluded[code] = notice["kind"] == "IPO"
        hit = (part.trade_date.eq(day) & part.unknown_name.eq(1)
               & part.stock_code.isin(excluded) & ~part.suspended.eq(1))
        part.loc[hit, "excluded"] = part.loc[hit, "stock_code"].map(excluded).astype(part.excluded.dtype)
        part.loc[hit, "unknown_name"] = False if part.unknown_name.dtype == bool else 0
    return part
