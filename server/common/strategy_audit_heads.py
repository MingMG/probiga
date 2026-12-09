"""Read journal metadata before fetching a single immutable audit body."""
import time

from sqlalchemy import text


STRATEGY_GOVERNANCE_AUDIT_TABLE = "st_strategy_governance_audit"
STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_NAME = (
    "idx_strategy_governance_audit_type_created"
)
STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_COLUMNS = (
    "entity_type",
    "created_at",
    "entity_key",
)
STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_DDL = (
    "ALTER TABLE `st_strategy_governance_audit` "
    "ADD INDEX `idx_strategy_governance_audit_type_created` "
    "(`entity_type`,`created_at`,`entity_key`), "
    "ALGORITHM=INPLACE, LOCK=NONE"
)


def _audit_recent_index_rows(connection):
    return connection.execute(
        text(
            "SELECT INDEX_NAME AS index_name, NON_UNIQUE AS non_unique, "
            "SEQ_IN_INDEX AS seq_in_index, COLUMN_NAME AS column_name, "
            "SUB_PART AS sub_part, INDEX_TYPE AS index_type, "
            "IS_VISIBLE AS is_visible, EXPRESSION AS expression, "
            "COLLATION AS collation FROM information_schema.statistics "
            "WHERE table_schema=DATABASE() AND table_name=:table_name "
            "AND index_name=:index_name ORDER BY SEQ_IN_INDEX"
        ),
        {
            "table_name": STRATEGY_GOVERNANCE_AUDIT_TABLE,
            "index_name": STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_NAME,
        },
    ).mappings().all()


def _validate_audit_recent_index(rows) -> None:
    try:
        actual = [
            (
                row["index_name"],
                int(row["non_unique"]),
                int(row["seq_in_index"]),
                row["column_name"],
                row["sub_part"],
                row["index_type"],
                row["is_visible"],
                row["expression"],
                row["collation"],
            )
            for row in rows
        ]
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError(
            "strategy governance audit recent index metadata differs"
        ) from exc
    expected = [
        (
            STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_NAME,
            1,
            ordinal,
            column,
            None,
            "BTREE",
            "YES",
            None,
            "A",
        )
        for ordinal, column in enumerate(
            STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_COLUMNS, 1
        )
    ]
    if actual != expected:
        raise RuntimeError(
            "strategy governance audit recent index shape differs"
        )


def ensure_strategy_governance_audit_recent_index(engine) -> dict:
    """Ensure the nonunique physical access index on st_strategy_governance_audit."""
    detail = {
        "table": STRATEGY_GOVERNANCE_AUDIT_TABLE,
        "index": STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_NAME,
        "columns": list(STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_COLUMNS),
        "unique": False,
        "created": False,
        "verified": False,
    }
    if engine.dialect.name != "mysql":
        return {**detail, "not_applicable": True}
    with engine.begin() as connection:
        rows = _audit_recent_index_rows(connection)
        if not rows:
            connection.execute(text(STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_DDL))
            detail["created"] = True
            rows = _audit_recent_index_rows(connection)
        _validate_audit_recent_index(rows)
    return {**detail, "verified": True}


def _budget(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError('STRATEGY_AUDIT_HEAD_READ_DEADLINE')
    return max(1, min(15000, int(remaining * 1000)))


def latest_head(connection, entity, key, *, locking=False, latest_at=None, deadline=None):
    deadline = time.monotonic() + 30 if deadline is None else deadline
    suffix = ' FOR UPDATE' if locking and connection.dialect.name == 'mysql' else ''
    parameters = {'entity': entity, 'key': key}
    if latest_at is None:
        latest_at = connection.execute(text(f'''SELECT /*+ MAX_EXECUTION_TIME({_budget(deadline)}) */ created_at
            FROM st_strategy_governance_audit WHERE entity_type=:entity AND entity_key=:key
            ORDER BY created_at DESC LIMIT 1''' + suffix), parameters).scalar()
    if latest_at is None:
        return None
    row = connection.execute(text(f'''SELECT /*+ MAX_EXECUTION_TIME({_budget(deadline)}) */ audit_id,action
        FROM st_strategy_governance_audit WHERE entity_type=:entity AND entity_key=:key AND created_at=:at
        ORDER BY action DESC,audit_id DESC LIMIT 1''' + suffix), {**parameters, 'at': latest_at}).mappings().first()
    return {'entity_key': key, 'latest_at': latest_at, **row} if row else None


def recent_heads(connection, entity, limit, *, deadline=None):
    deadline = time.monotonic() + 30 if deadline is None else deadline
    def batch(rows, sequence=False):
        # Eight constant seeks avoid the measured optimizer blow-up of wider UNIONs.
        parameters = {'entity': entity}
        queries = []
        for index, row in enumerate(rows):
            key = row['entity_key'] if sequence else row
            parameters['key_' + str(index)] = key
            fields = ',action,audit_id' if sequence else ''
            scope = f' AND created_at=:at_{index}' if sequence else ''
            order = 'action DESC,audit_id DESC' if sequence else 'created_at DESC'
            if sequence:
                parameters['at_' + str(index)] = row['latest_at']
            hint = f'/*+ MAX_EXECUTION_TIME({_budget(deadline)}) */ ' if index == 0 else ''
            query = f'''SELECT {hint}:key_{index} AS entity_key,created_at AS latest_at{fields}
                FROM st_strategy_governance_audit WHERE entity_type=:entity AND entity_key=:key_{index}{scope}
                ORDER BY {order} LIMIT 1'''
            queries.append('(' + query + ')' if connection.dialect.name == 'mysql' else 'SELECT * FROM (' + query + ')')
        return [dict(row) for row in connection.execute(text(' UNION ALL '.join(queries)), parameters).mappings()]
    if connection.dialect.name == 'mysql':
        # Keyset-paged backward scan on (entity_type, created_at, entity_key)
        # stops after collecting `limit` distinct keys instead of scanning the
        # entire audit history on cold disks.
        target = max(0, int(limit))
        seen: set[str] = set()
        chosen: list[dict] = []
        cursor_at = None
        cursor_key = None
        page_size = max(64, min(512, max(target * 8, 256)))
        while len(chosen) < target:
            where = 'WHERE entity_type=:entity'
            params: dict = {'entity': entity, 'page_size': page_size}
            if cursor_at is not None:
                where += ' AND (created_at<:cursor_at OR (created_at=:cursor_at AND entity_key<:cursor_key))'
                params['cursor_at'] = cursor_at
                params['cursor_key'] = cursor_key
            page = list(connection.execute(text(f'''SELECT /*+ MAX_EXECUTION_TIME({_budget(deadline)}) */
                entity_key,created_at AS latest_at
                FROM {STRATEGY_GOVERNANCE_AUDIT_TABLE} FORCE INDEX ({STRATEGY_GOVERNANCE_AUDIT_RECENT_INDEX_NAME})
                {where}
                ORDER BY created_at DESC,entity_key DESC LIMIT :page_size'''),
                params).mappings())
            if not page:
                break
            for row in page:
                key = row['entity_key']
                if key not in seen:
                    seen.add(key)
                    chosen.append({'entity_key': key, 'latest_at': row['latest_at']})
                    if len(chosen) >= target:
                        break
            if len(page) < page_size:
                break
            cursor_at = page[-1]['latest_at']
            cursor_key = page[-1]['entity_key']
    else:
        keys = []
        cursor = ''
        while True:
            page = list(connection.execute(text(f'''SELECT /*+ MAX_EXECUTION_TIME({_budget(deadline)}) */ DISTINCT entity_key
                FROM st_strategy_governance_audit WHERE entity_type=:entity AND entity_key>:cursor
                ORDER BY entity_key LIMIT 256'''), {'entity': entity, 'cursor': cursor}).scalars())
            if not page:
                break
            keys.extend(page)
            cursor = page[-1]
            if len(page) < 256:
                break
        times = [row for offset in range(0, len(keys), 8) for row in batch(keys[offset:offset + 8])]
        if len(times) != len(keys):
            raise ValueError('STRATEGY_AUDIT_HEAD_COVERAGE_DIFFERS')
        chosen = sorted(times, key=lambda row: (row['latest_at'], row['entity_key']), reverse=True)[:limit]
    result = [row for offset in range(0, len(chosen), 8) for row in batch(chosen[offset:offset + 8], sequence=True)]
    if len(result) != len(chosen):
        raise ValueError('STRATEGY_AUDIT_HEAD_COVERAGE_DIFFERS')
    return sorted(result, key=lambda row: (row['latest_at'], row['entity_key']), reverse=True)
