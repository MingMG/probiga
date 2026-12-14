# -*- coding: utf-8 -*-
"""Zero-DDL persistence for user-reported broker available cash.

Used by Portfolio summary UI/API and ``biz.review.tactical_review`` so real
available cash hard-caps new buy slots without altering database schemas or
fabricating unverified balances.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
from typing import Any

_SHANGHAI_TZ = timezone(timedelta(hours=8))
_DEFAULT_FILENAME = "portfolio_account_cash.json"
_DEFAULT_LOCAL_PATH = Path(__file__).resolve().parents[2] / "runtime" / _DEFAULT_FILENAME
_LINUX_PERSISTENT_ROOT = Path("/var/lib/probiga/data-acceptance")
_MAX_CASH_YUAN = 100_000_000_000.0


def _cash_path(path: Path | str | None = None) -> Path:
    """Resolve persistent storage outside immutable release checkouts and audited job logs."""
    if path is not None:
        return Path(path)
    override = str(os.environ.get("PROBIGA_ACCOUNT_CASH_PATH") or "").strip()
    if override:
        return Path(override)
    data_acc = str(os.environ.get("PROBIGA_DATA_ACCEPTANCE_ROOT") or "").strip()
    if data_acc:
        return Path(data_acc) / _DEFAULT_FILENAME
    if os.name != "nt" and _LINUX_PERSISTENT_ROOT.is_dir() and os.access(_LINUX_PERSISTENT_ROOT, os.W_OK | os.X_OK):
        return _LINUX_PERSISTENT_ROOT / _DEFAULT_FILENAME
    return _DEFAULT_LOCAL_PATH


def _parse_nonneg(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(v) or v < 0 or v > _MAX_CASH_YUAN:
        return None
    return round(v, 2)


def read_account_cash(*, path: Path | str | None = None, allow_env: bool = True) -> dict[str, Any]:
    """Read configured broker available cash; returns ``available_cash_yuan=None`` when unset."""
    if allow_env:
        env_val = _parse_nonneg(os.environ.get("PROBIGA_ACCOUNT_CASH"))
        if env_val is not None:
            return {
                "available_cash_yuan": env_val,
                "source": "env",
                "updated_at": None,
                "note": "PROBIGA_ACCOUNT_CASH",
            }
    target = _cash_path(path)
    if target.is_file():
        try:
            raw = json.loads(target.read_text(encoding="utf-8"))
        except Exception:
            raw = None
        if isinstance(raw, dict):
            saved_val = _parse_nonneg(raw.get("available_cash_yuan"))
            if saved_val is not None:
                return {
                    "available_cash_yuan": saved_val,
                    "source": "file",
                    "updated_at": str(raw.get("updated_at") or "") or None,
                    "note": str(raw.get("note") or "")[:120],
                }
    return {
        "available_cash_yuan": None,
        "source": "unset",
        "updated_at": None,
        "note": "",
    }


def write_account_cash(
    available_cash_yuan: float | None,
    *,
    note: str = "",
    path: Path | str | None = None,
) -> dict[str, Any]:
    """Atomically save or clear broker available cash in ``runtime/portfolio_account_cash.json``."""
    target = _cash_path(path)
    if available_cash_yuan is None:
        try:
            if target.exists():
                target.unlink()
        except OSError:
            pass
        return {
            "available_cash_yuan": None,
            "source": "unset",
            "updated_at": None,
            "note": "",
        }

    val = _parse_nonneg(available_cash_yuan)
    if val is None:
        raise ValueError("available_cash_yuan must be a finite number >= 0")

    now_iso = datetime.now(_SHANGHAI_TZ).isoformat(timespec="seconds")
    payload = {
        "available_cash_yuan": val,
        "updated_at": now_iso,
        "note": str(note or "").strip()[:120],
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, target)
    return {**payload, "source": "file"}
