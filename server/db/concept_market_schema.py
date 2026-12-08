# -*- coding: utf-8 -*-
"""Release migration and read-only contract for Eastmoney concept trade-date indexes."""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from sqlalchemy import text


CONCEPT_MINUTE_TABLE = "sm_concept_east_minute"
CONCEPT_MINUTE_DATE_INDEX = "idx_scem_trade_date_code_time"
CONCEPT_MINUTE_DATE_INDEX_COLUMNS = ("trade_date", "index_code", "trade_time")
CONCEPT_MINUTE_DATE_INDEX_DDL = (
    "ALTER TABLE `sm_concept_east_minute` "
    "ADD INDEX `idx_scem_trade_date_code_time` (`trade_date`,`index_code`,`trade_time`), "
    "ALGORITHM=INPLACE, LOCK=NONE"
)

CONCEPT_KLINE_TABLE = "sm_concept_east_kline"
CONCEPT_KLINE_DATE_INDEX = "idx_scek_trade_date_type_code"
CONCEPT_KLINE_DATE_INDEX_COLUMNS = ("trade_date", "k_type", "index_code")
CONCEPT_KLINE_DATE_INDEX_DDL = (
    "ALTER TABLE `sm_concept_east_kline` "
    "ADD INDEX `idx_scek_trade_date_type_code` (`trade_date`,`k_type`,`index_code`), "
    "ALGORITHM=INPLACE, LOCK=NONE"
)

CONCEPT_MARKET_DATE_INDEX_SPECS: tuple[tuple[str, str, tuple[str, ...], str], ...] = (
    (
        CONCEPT_MINUTE_TABLE,
        CONCEPT_MINUTE_DATE_INDEX,
        CONCEPT_MINUTE_DATE_INDEX_COLUMNS,
        CONCEPT_MINUTE_DATE_INDEX_DDL,
    ),
    (
        CONCEPT_KLINE_TABLE,
        CONCEPT_KLINE_DATE_INDEX,
        CONCEPT_KLINE_DATE_INDEX_COLUMNS,
        CONCEPT_KLINE_DATE_INDEX_DDL,
    ),
)


def validate_concept_market_trade_date_metadata(
    table_indexes: Mapping[str, Iterable[Sequence[str]]],
) -> None:
    """Fail closed unless both Eastmoney concept tables have dated access indexes."""

    for table, index_name, expected_columns, _ in CONCEPT_MARKET_DATE_INDEX_SPECS:
        indexes = table_indexes.get(table) or ()
        if not any(tuple(index) == expected_columns for index in indexes):
            raise RuntimeError(
                f"{table} runtime schema is missing index "
                f"{index_name}{expected_columns}"
            )


def _indexes(connection, table_name: str) -> list[tuple[str, ...]]:
    rows = connection.execute(
        text(
            """
            SELECT INDEX_NAME, SEQ_IN_INDEX, COLUMN_NAME
              FROM information_schema.STATISTICS
             WHERE TABLE_SCHEMA=DATABASE()
               AND TABLE_NAME=:table_name
               AND NON_UNIQUE=1
               AND SUB_PART IS NULL
               AND IS_VISIBLE='YES'
             ORDER BY INDEX_NAME, SEQ_IN_INDEX
            """
        ),
        {"table_name": table_name},
    ).mappings().all()
    grouped: dict[str, list[tuple[int, str]]] = {}
    for row in rows:
        grouped.setdefault(str(row["INDEX_NAME"]), []).append(
            (int(row["SEQ_IN_INDEX"]), str(row["COLUMN_NAME"]))
        )
    return [
        tuple(column for _, column in sorted(parts))
        for parts in grouped.values()
    ]


def validate_concept_market_trade_date_runtime(engine, *, connection=None) -> None:
    """Validate Eastmoney concept trade-date indexes using SELECTs only."""

    if connection is None:
        with engine.connect() as bound_connection:
            validate_concept_market_trade_date_runtime(
                engine,
                connection=bound_connection,
            )
        return
    validate_concept_market_trade_date_metadata(
        {
            table: _indexes(connection, table)
            for table, _, _, _ in CONCEPT_MARKET_DATE_INDEX_SPECS
        }
    )


def privileged_migrate_concept_market_trade_date_indexes(engine) -> dict[str, Any]:
    """Add online trade-date indexes for concept minute and kline tables inside the release fence."""

    if engine.dialect.name != "mysql":
        raise RuntimeError(
            "Eastmoney concept trade-date index migration requires MySQL"
        )
    tables_detail: dict[str, dict[str, Any]] = {}
    with engine.begin() as connection:
        for table, index_name, expected_columns, ddl in CONCEPT_MARKET_DATE_INDEX_SPECS:
            exists = connection.execute(
                text(
                    """
                    SELECT COUNT(*)
                      FROM information_schema.TABLES
                     WHERE TABLE_SCHEMA=DATABASE()
                       AND TABLE_NAME=:table_name
                    """
                ),
                {"table_name": table},
            ).scalar_one()
            if int(exists) != 1:
                raise RuntimeError(
                    f"{table} must exist before trade-date index migration"
                )
            index_added = False
            if not any(
                tuple(index) == expected_columns
                for index in _indexes(connection, table)
            ):
                connection.execute(text(ddl))
                index_added = True
            tables_detail[table] = {
                "index": index_name,
                "columns": list(expected_columns),
                "index_added": index_added,
            }
    validate_concept_market_trade_date_runtime(engine)
    return {
        "tables": tables_detail,
        "validated": True,
    }


__all__ = [
    "CONCEPT_KLINE_DATE_INDEX",
    "CONCEPT_KLINE_DATE_INDEX_COLUMNS",
    "CONCEPT_KLINE_DATE_INDEX_DDL",
    "CONCEPT_KLINE_TABLE",
    "CONCEPT_MARKET_DATE_INDEX_SPECS",
    "CONCEPT_MINUTE_DATE_INDEX",
    "CONCEPT_MINUTE_DATE_INDEX_COLUMNS",
    "CONCEPT_MINUTE_DATE_INDEX_DDL",
    "CONCEPT_MINUTE_TABLE",
    "privileged_migrate_concept_market_trade_date_indexes",
    "validate_concept_market_trade_date_metadata",
    "validate_concept_market_trade_date_runtime",
]
