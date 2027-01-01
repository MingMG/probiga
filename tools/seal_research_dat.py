"""Freeze local bars for research, without a terminal request or a write to either cache."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import time

import numpy as np

from integrations.qmt.datadir import DAT_HEADER, DAT_RECORD_BYTES, DAILY_PERIOD, MINUTE_PERIOD
from server.engine.replay_archive import _roots


def _read(path):
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    if not raw.startswith(DAT_HEADER) or (len(raw)-len(DAT_HEADER)) % DAT_RECORD_BYTES:
        raise ValueError(f"invalid QMT archive: {path.name}")
    return raw


def _digest(raw):
    return hashlib.sha256(raw).hexdigest() if raw is not None else None


def _differences(old, new):
    def rows(raw):
        if not raw:
            return {}
        a = np.frombuffer(raw, dtype="<u4", offset=len(DAT_HEADER)).reshape(-1, DAT_RECORD_BYTES//4)
        return {int(row[0]): row.tolist() for row in a}
    a, b = rows(old), rows(new)
    return [[key, a.get(key), b.get(key)] for key in sorted(a.keys() | b.keys()) if a.get(key) != b.get(key)]


def _save(path, raw):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix+".writing")
    tmp.write_bytes(raw)
    tmp.replace(path)


def _json(path, record):
    _save(path, json.dumps(record, sort_keys=True, ensure_ascii=False).encode())


def seal(codes, folder):
    import msvcrt

    roots = [(Path(root).resolve(), name) for root, name in _roots()]
    dest = Path(folder).resolve()
    if any(dest.is_relative_to(root) or root.is_relative_to(dest) for root, _ in roots):
        raise ValueError("separate research storage required")
    dest.mkdir(parents=True, exist_ok=True)
    with (dest/"seal.lock").open("a+b") as lock:
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        return _seal(sorted(set(codes)), dest, roots)


def _seal(codes, dest, roots):
    deadline = time.monotonic()+240
    if not codes or not all(re.fullmatch(r"[0-9]{6}", c) and not c.startswith(("688", "689")) for c in codes):
        raise ValueError("invalid research list")
    manifest = dest/"manifest.json"
    status = dest/"progress.json"
    scope = dict(codes=codes, roots={k: str(p) for p, k in roots})
    record = json.loads(manifest.read_bytes()) if manifest.exists() else dict(scope=scope, hashes={})
    if record["scope"] != scope:
        raise ValueError("changed research scope")
    files = record["hashes"]
    total = len(roots)*len(codes)*2
    for i, code in enumerate(codes):
        if time.monotonic() > deadline:
            raise TimeoutError("seal "+code)
        market = "SH" if code.startswith("6") else "SZ" if code.startswith(("0", "3")) else "BJ"
        for root, name in roots:
            for period in (DAILY_PERIOD, MINUTE_PERIOD):
                rel = Path(market, period, code+".DAT")
                key = (Path(name)/rel).as_posix()
                original, copy = root/rel, dest/key
                if not copy.resolve().is_relative_to(dest):
                    raise ValueError("snapshot path outside research storage")
                if key not in files:
                    initial = _read(original)
                    if not copy.exists() and initial is not None:
                        _save(copy, initial)
                    # On crash recovery compare any orphan copy to the live bytes.
                    # Never adopt an unmanifested file as its own reference.
                    files[key] = _digest(initial)
                before, after = _read(copy), _read(original)
                if _digest(before) != files[key]:
                    raise ValueError("corrupt frozen file: "+key)
                if before != after:
                    report = dict(key=key, old=files[key], new=_digest(after),
                                  rows=_differences(before, after), observed_at=time.time())
                    _json(dest/("drift-"+str(time.time_ns())+".json"), report)
                    _json(manifest, record)
                    _json(status, dict(status="BLOCKED", current=key, total=total,
                                       completed=i*len(roots)*2, last_progress=time.time()))
                    raise ValueError("archive changed: "+key)
        if i % 10 == 0 or i+1 == len(codes):
            _json(manifest, record)
            _json(status, dict(current=code, total=total, completed=(i+1)*len(roots)*2,
                               last_progress=time.time(), status="COMPLETE" if i+1 == len(codes) else "RUNNING"))
    return dict(checked=total, present=sum(v is not None for v in files.values()),
                sha256=_digest(manifest.read_bytes()))


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("demand", type=Path, help="JSON mapping of security codes to required sessions")
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    print(json.dumps(seal(json.loads(args.demand.read_bytes()), args.folder)))
