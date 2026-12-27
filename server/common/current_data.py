"""Dedicated database routing for persisted current-market quotes."""
from __future__ import annotations

import re
import threading

from sqlalchemy.engine import Engine

from server.common.config import get_current_mysql_url, get_minute_mysql_pool_config, get_mysql_url
from server.common.engine_factory import create_pooled_engine

_CURRENT_ENGINE: Engine | None = None
_CURRENT_ENGINE_IS_SHARED = False
_CURRENT_ENGINE_LOCK = threading.Lock()

CURRENT_TABLES = {"sm_stock_current", "sm_rt_quote_snapshot"}
_TABLE_REF_RE = re.compile(r"\b(?:FROM|JOIN)\s+`?([A-Za-z0-9_]+)`?", re.IGNORECASE)


def get_current_engine() -> Engine:
    """Return the engine used to read/write current quote snapshots (reuses primary pool when URLs match)."""
    global _CURRENT_ENGINE, _CURRENT_ENGINE_IS_SHARED
    if _CURRENT_ENGINE is None:
        with _CURRENT_ENGINE_LOCK:
            if _CURRENT_ENGINE is None:
                c_url = get_current_mysql_url()
                primary_url = get_mysql_url(required=False)
                if primary_url and c_url == primary_url:
                    from server.api.routers._engine import get_engine
                    _CURRENT_ENGINE = get_engine()
                    _CURRENT_ENGINE_IS_SHARED = True
                else:
                    _CURRENT_ENGINE = create_pooled_engine(
                        c_url,
                        pool_config=get_minute_mysql_pool_config(),
                    )
                    _CURRENT_ENGINE_IS_SHARED = False
    return _CURRENT_ENGINE


def dispose_current_engine() -> None:
    global _CURRENT_ENGINE, _CURRENT_ENGINE_IS_SHARED
    with _CURRENT_ENGINE_LOCK:
        engine = _CURRENT_ENGINE
        is_shared = _CURRENT_ENGINE_IS_SHARED
        _CURRENT_ENGINE = None
        _CURRENT_ENGINE_IS_SHARED = False
        if engine is not None and not is_shared:
            engine.dispose()


def referenced_tables(sql: str) -> set[str]:
    return {match.group(1).lower() for match in _TABLE_REF_RE.finditer(sql or "")}


def should_use_current_engine(sql: str) -> bool:
    """Route pure current-quote reads to the QMT collector database."""
    tables = referenced_tables(sql)
    return bool(tables) and tables.issubset(CURRENT_TABLES)
