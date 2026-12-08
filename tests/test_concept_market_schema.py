from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from server.db import concept_market_schema as schema


class _FakeResult:
    def __init__(self, *, scalar=None, rows=None):
        self._scalar = scalar
        self._rows = list(rows or ())

    def scalar_one(self):
        return self._scalar

    def mappings(self):
        return self

    def all(self):
        return list(self._rows)


class _FakeMySQLEngine:
    dialect = SimpleNamespace(name="mysql")

    def __init__(self, *, tables=None, indexes=None):
        self.tables = set(tables if tables is not None else (
            schema.CONCEPT_MINUTE_TABLE,
            schema.CONCEPT_KLINE_TABLE,
        ))
        self.indexes: dict[str, dict[str, tuple[str, ...]]] = {
            schema.CONCEPT_MINUTE_TABLE: dict((indexes or {}).get(schema.CONCEPT_MINUTE_TABLE, {})),
            schema.CONCEPT_KLINE_TABLE: dict((indexes or {}).get(schema.CONCEPT_KLINE_TABLE, {})),
        }
        self.ddl: list[str] = []

    def _execute(self, statement, params=None):
        sql = str(statement)
        params = params or {}
        if "FROM information_schema.TABLES" in sql:
            return _FakeResult(scalar=1 if params.get("table_name") in self.tables else 0)
        if "FROM information_schema.STATISTICS" in sql:
            table_name = params["table_name"]
            rows = []
            for idx_name, cols in self.indexes.get(table_name, {}).items():
                for seq, col in enumerate(cols, 1):
                    rows.append({"INDEX_NAME": idx_name, "SEQ_IN_INDEX": seq, "COLUMN_NAME": col})
            return _FakeResult(rows=rows)
        if sql.startswith("ALTER TABLE"):
            self.ddl.append(sql)
            for table, idx_name, cols, ddl in schema.CONCEPT_MARKET_DATE_INDEX_SPECS:
                if sql == ddl:
                    self.indexes.setdefault(table, {})[idx_name] = cols
                    return _FakeResult()
        raise AssertionError(f"unexpected SQL: {sql}")

    @contextmanager
    def begin(self):
        yield SimpleNamespace(execute=self._execute)

    @contextmanager
    def connect(self):
        yield SimpleNamespace(execute=self._execute)


def test_concept_market_trade_date_metadata_requires_both_exact_indexes():
    schema.validate_concept_market_trade_date_metadata({
        schema.CONCEPT_MINUTE_TABLE: [
            ("index_code", "trade_time"),
            schema.CONCEPT_MINUTE_DATE_INDEX_COLUMNS,
        ],
        schema.CONCEPT_KLINE_TABLE: [
            ("index_code", "trade_date"),
            schema.CONCEPT_KLINE_DATE_INDEX_COLUMNS,
        ],
    })

    # Production bug before fix: only (index_code, trade_time) existed, forcing
    # full-table DELETE/SELECT scans on trade_date.
    with pytest.raises(RuntimeError, match="sm_concept_east_minute.*idx_scem_trade_date_code_time"):
        schema.validate_concept_market_trade_date_metadata({
            schema.CONCEPT_MINUTE_TABLE: [("index_code", "trade_time")],
            schema.CONCEPT_KLINE_TABLE: [schema.CONCEPT_KLINE_DATE_INDEX_COLUMNS],
        })

    with pytest.raises(RuntimeError, match="sm_concept_east_kline.*idx_scek_trade_date_type_code"):
        schema.validate_concept_market_trade_date_metadata({
            schema.CONCEPT_MINUTE_TABLE: [schema.CONCEPT_MINUTE_DATE_INDEX_COLUMNS],
            schema.CONCEPT_KLINE_TABLE: [("index_code", "trade_date")],
        })


def test_privileged_migrate_adds_online_indexes_once_and_validates():
    engine = _FakeMySQLEngine(indexes={
        schema.CONCEPT_MINUTE_TABLE: {"idx_scem_code_time": ("index_code", "trade_time")},
        schema.CONCEPT_KLINE_TABLE: {"idx_scek_code_date": ("index_code", "trade_date")},
    })

    first = schema.privileged_migrate_concept_market_trade_date_indexes(engine)
    assert first["validated"] is True
    assert first["tables"][schema.CONCEPT_MINUTE_TABLE]["index_added"] is True
    assert first["tables"][schema.CONCEPT_KLINE_TABLE]["index_added"] is True
    assert engine.ddl == [
        schema.CONCEPT_MINUTE_DATE_INDEX_DDL,
        schema.CONCEPT_KLINE_DATE_INDEX_DDL,
    ]
    assert all("ALGORITHM=INPLACE, LOCK=NONE" in stmt for stmt in engine.ddl)

    second = schema.privileged_migrate_concept_market_trade_date_indexes(engine)
    assert second["validated"] is True
    assert second["tables"][schema.CONCEPT_MINUTE_TABLE]["index_added"] is False
    assert second["tables"][schema.CONCEPT_KLINE_TABLE]["index_added"] is False
    assert len(engine.ddl) == 2


def test_privileged_migrate_rejects_non_mysql_and_missing_tables():
    with pytest.raises(RuntimeError, match="requires MySQL"):
        schema.privileged_migrate_concept_market_trade_date_indexes(
            SimpleNamespace(dialect=SimpleNamespace(name="sqlite"))
        )

    missing_table_engine = _FakeMySQLEngine(tables={schema.CONCEPT_KLINE_TABLE})
    with pytest.raises(RuntimeError, match="sm_concept_east_minute must exist"):
        schema.privileged_migrate_concept_market_trade_date_indexes(missing_table_engine)
