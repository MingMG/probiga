from contextlib import contextmanager
from copy import deepcopy
import re
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, event, text

from server.common import pit_facts
from server.common import pit_source_coverage_index as migration


INDEX_NAME = "idx_pit_coverage_batch_stock"
INDEX_COLUMNS = ("fact_kind", "source", "batch_id", "stock_code")
BASELINE_PIT_CONTRACT_HASH = "c374e0ba62eb2e5b9bef802ce2bdd89fae0c63391d918e922ff21781707863ae"


class MetadataRows:
    def __init__(self, rows):
        self.rows = rows

    def mappings(self):
        return self

    def all(self):
        return deepcopy(self.rows)


class MysqlIndexConnection:
    def __init__(self, fixture, connection):
        self.fixture = fixture
        self.connection = connection

    def execute(self, statement, parameters=None):
        sql = " ".join(str(statement).split())
        if "information_schema.statistics" in sql.lower():
            assert parameters == {
                "table_name": "st_pit_source_coverage",
                "index_name": self.fixture.name,
            }
            rows = self.fixture.reflect_index(self.connection)
            for row in rows:
                row.update(self.fixture.metadata_overrides)
            return MetadataRows(rows)
        if sql.upper().startswith("ALTER TABLE"):
            self.fixture.ddl_calls += 1
            assert "ALGORITHM=INPLACE" in sql and "LOCK=NONE" in sql
            match = re.fullmatch(
                r"ALTER TABLE `st_pit_source_coverage` (?:DROP INDEX `[^\x60]+`, )?ADD INDEX `([^\x60]+)` "
                r"\(([^)]+)\), ALGORITHM=INPLACE, LOCK=NONE",
                sql,
            )
            assert match is not None
            assert match.group(1) == self.fixture.name
            columns = tuple(item.strip().strip("`") for item in match.group(2).split(","))
            if self.fixture.ddl_outcome == "missing":
                return MetadataRows([])
            if self.fixture.ddl_outcome == "wrong":
                columns = columns[:-1]
            if "DROP INDEX" in sql:
                self.connection.exec_driver_sql(f'DROP INDEX "{self.fixture.name}"')
            self.fixture.create_index(self.connection, columns)
            return MetadataRows([])
        raise AssertionError("Unexpected statement in the index migration")


class MysqlIndexFixture:
    dialect = SimpleNamespace(name="mysql")

    def __init__(self, storage, *, name=INDEX_NAME, ddl_outcome="correct", metadata_overrides=None):
        self.storage = storage
        self.name = name
        self.ddl_calls = 0
        self.ddl_outcome = ddl_outcome
        self.metadata_overrides = metadata_overrides or {}

    @contextmanager
    def begin(self):
        with self.storage.begin() as connection:
            yield MysqlIndexConnection(self, connection)

    @contextmanager
    def connect(self):
        with self.storage.connect() as connection:
            yield MysqlIndexConnection(self, connection)

    def create_index(self, connection, columns=INDEX_COLUMNS, *, unique=False):
        assert set(columns) <= pit_facts._REQUIRED_COLUMNS[pit_facts.SOURCE_COVERAGE_TABLE]
        quoted_columns = ",".join(f'"{column}"' for column in columns)
        unique_sql = "UNIQUE " if unique else ""
        connection.execute(text(
            f'CREATE {unique_sql}INDEX "{self.name}" ON "st_pit_source_coverage" ({quoted_columns})'
        ))

    def reflect_index(self, connection):
        indexes = connection.exec_driver_sql('PRAGMA index_list("st_pit_source_coverage")').mappings()
        selected = next((row for row in indexes if row["name"] == self.name), None)
        if selected is None:
            return []
        columns = connection.exec_driver_sql(f'PRAGMA index_xinfo("{self.name}")').mappings()
        return [
            {
                "index_name": self.name,
                "non_unique": 0 if selected["unique"] else 1,
                "seq_in_index": row["seqno"] + 1,
                "column_name": row["name"],
                "sub_part": None,
                "index_type": "BTREE",
                "is_visible": "YES",
                "expression": None,
                "collation": "D" if row["desc"] else "A",
            }
            for row in columns if row["key"]
        ]

    def index_sql(self):
        with self.storage.connect() as connection:
            return connection.execute(text(
                "SELECT sql FROM sqlite_master WHERE type='index' AND name=:name"
            ), {"name": self.name}).scalar_one_or_none()


@pytest.fixture
def storage():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    pit_facts.ensure_pit_fact_schema(engine)
    for code in ("000001", "600000"):
        pit_facts.append_source_coverage(
            engine, fact_kind="finance", stock_code=code,
            window_start="1900-01-01", window_end="2026-11-10",
            known_at="2026-11-10 21:00:00", covered_through_at="2026-11-10 21:00:00",
            watermark_kind="CAPTURED_AT", watermark_evidence={"fixture": "原始已封存记录"},
            source_rows=[], fact_bindings=[], source="test.finance", batch_id="original-batch",
        )
    yield engine
    engine.dispose()


def source_rows(storage):
    with storage.connect() as connection:
        return connection.execute(text(
            "SELECT * FROM st_pit_source_coverage ORDER BY coverage_id"
        )).mappings().all()


def test_missing_batch_index_is_created_verified_and_idempotent(storage):
    fixture = MysqlIndexFixture(storage)
    original_rows = source_rows(storage)
    before = pit_facts.pit_fact_schema_health(storage)
    assert before["contract_hash"] == BASELINE_PIT_CONTRACT_HASH
    assert fixture.index_sql() is None

    result = migration.ensure_pit_source_coverage_batch_index(fixture)
    assert result == {
        "table": "st_pit_source_coverage", "index": INDEX_NAME,
        "columns": list(INDEX_COLUMNS), "unique": False, "created": True, "verified": True,
    }
    with storage.connect() as connection:
        observed = fixture.reflect_index(connection)
    assert tuple(row["column_name"] for row in observed) == INDEX_COLUMNS
    assert all(row["non_unique"] == 1 for row in observed)
    assert fixture.ddl_calls == 1

    second = migration.ensure_pit_source_coverage_batch_index(fixture)
    assert second == {**result, "created": False}
    assert fixture.ddl_calls == 1
    assert source_rows(storage) == original_rows
    assert pit_facts.pit_fact_schema_health(storage) == before
    assert INDEX_NAME not in pit_facts.PIT_FACT_TABLE_DDLS[pit_facts.SOURCE_COVERAGE_TABLE]


@pytest.mark.parametrize("columns,unique", [
    (("source", "fact_kind", "batch_id", "stock_code"), False),
    (("fact_kind", "source", "batch_id"), False),
    ((*INDEX_COLUMNS, "known_at"), False),
    (INDEX_COLUMNS, True),
])
def test_wrong_existing_index_is_rejected_and_preserved(storage, columns, unique):
    fixture = MysqlIndexFixture(storage)
    with storage.begin() as connection:
        fixture.create_index(connection, columns, unique=unique)
    original_index = fixture.index_sql()
    original_rows = source_rows(storage)
    with pytest.raises(RuntimeError, match="PIT source coverage batch index"):
        migration.ensure_pit_source_coverage_batch_index(fixture)
    assert fixture.ddl_calls == 0
    assert fixture.index_sql() == original_index
    assert source_rows(storage) == original_rows


@pytest.mark.parametrize("override", [
    {"sub_part": 8},
    {"is_visible": "NO"},
    {"index_type": "HASH"},
    {"expression": "lower(source)"},
    {"collation": "D"},
])
def test_noncanonical_mysql_index_metadata_is_rejected(storage, override):
    fixture = MysqlIndexFixture(storage, metadata_overrides=override)
    with storage.begin() as connection:
        fixture.create_index(connection)
    original_index = fixture.index_sql()
    with pytest.raises(RuntimeError, match="PIT source coverage batch index"):
        migration.ensure_pit_source_coverage_batch_index(fixture)
    assert fixture.ddl_calls == 0
    assert fixture.index_sql() == original_index


@pytest.mark.parametrize("outcome", ["missing", "wrong"])
def test_online_add_requires_a_correct_durable_readback(storage, outcome):
    fixture = MysqlIndexFixture(storage, ddl_outcome=outcome)
    original_rows = source_rows(storage)
    with pytest.raises(RuntimeError, match="PIT source coverage batch index"):
        migration.ensure_pit_source_coverage_batch_index(fixture)
    assert fixture.ddl_calls == 1
    assert source_rows(storage) == original_rows
    if outcome == "missing":
        assert fixture.index_sql() is None


def test_sqlite_call_does_not_apply_mysql_index(storage):
    original_rows = source_rows(storage)
    result = migration.ensure_pit_source_coverage_batch_index(storage)
    assert result["not_applicable"] is True
    assert result["created"] is False
    assert result["verified"] is False
    assert MysqlIndexFixture(storage).index_sql() is None
    assert source_rows(storage) == original_rows


def test_batch_index_contract_is_exact():
    assert migration.PIT_SOURCE_COVERAGE_BATCH_INDEX_NAME == INDEX_NAME
    assert migration.PIT_SOURCE_COVERAGE_BATCH_INDEX_COLUMNS == INDEX_COLUMNS


def test_dated_batch_index_is_managed_without_changing_pit_contract(storage):
    name = migration.PIT_SOURCE_COVERAGE_DATE_INDEX_NAME
    columns = migration.PIT_SOURCE_COVERAGE_DATE_INDEX_COLUMNS
    fixture = MysqlIndexFixture(storage, name=name)
    original = source_rows(storage)
    before = pit_facts.pit_fact_schema_health(storage)

    first = migration.ensure_pit_source_coverage_date_index(fixture)
    assert first == {"table": "st_pit_source_coverage", "index": name, "columns": list(columns),
                     "unique": False, "created": True, "verified": True}
    second = migration.ensure_pit_source_coverage_date_index(fixture)
    assert second == {**first, "created": False}
    assert fixture.ddl_calls == 1
    assert source_rows(storage) == original
    assert pit_facts.pit_fact_schema_health(storage) == before


def test_existing_date_index_stops_fetching_wide_rows_for_batch_inventory(storage):
    name = migration.PIT_SOURCE_COVERAGE_DATE_INDEX_NAME
    fixture = MysqlIndexFixture(storage, name=name)
    original = source_rows(storage)
    query = f'''SELECT batch_id, MIN(stock_code), MIN(known_at), MAX(known_at),
        MIN(received_at), MAX(received_at), MIN(covered_through_at), MAX(covered_through_at),
        MIN(window_start), MAX(window_start), MIN(window_end), MAX(window_end),
        COUNT(*), COUNT(DISTINCT stock_code), SUM(result_count),
        SUM(CASE WHEN coverage_status='COMPLETE' THEN 0 ELSE 1 END)
        FROM st_pit_source_coverage INDEXED BY "{name}"
        WHERE fact_kind='finance' AND source='test.finance' AND watermark_kind='CAPTURED_AT'
        AND known_at>='2026-11-10' GROUP BY batch_id'''
    with storage.begin() as connection:
        fixture.create_index(connection, migration.PIT_SOURCE_COVERAGE_DATE_INDEX_COLUMNS[:5])
        expected = connection.exec_driver_sql(query).all()
        old_plan = str(connection.exec_driver_sql('EXPLAIN QUERY PLAN ' + query).all())
    assert expected and 'COVERING INDEX' not in old_plan
    result = migration.ensure_pit_source_coverage_date_index(fixture)
    assert result['created'] and result['verified']
    with storage.connect() as connection:
        assert connection.exec_driver_sql(query).all() == expected
        assert 'COVERING INDEX' in str(connection.exec_driver_sql('EXPLAIN QUERY PLAN ' + query).all())
    assert source_rows(storage) == original
    assert not migration.ensure_pit_source_coverage_date_index(fixture)['created']
    assert fixture.ddl_calls == 1


def test_scope_covering_index_avoids_wide_row_reads_for_event_inventory(storage):
    name = migration.PIT_SOURCE_COVERAGE_SCOPE_INDEX_NAME
    columns = migration.PIT_SOURCE_COVERAGE_SCOPE_INDEX_COLUMNS
    fixture = MysqlIndexFixture(storage, name=name)
    original = source_rows(storage)
    before = pit_facts.pit_fact_schema_health(storage)

    first = migration.ensure_pit_source_coverage_scope_index(fixture)
    assert first == {
        "table": "st_pit_source_coverage",
        "index": name,
        "columns": list(columns),
        "unique": False,
        "created": True,
        "verified": True,
    }
    second = migration.ensure_pit_source_coverage_scope_index(fixture)
    assert second == {**first, "created": False}
    assert fixture.ddl_calls == 1
    assert source_rows(storage) == original
    assert pit_facts.pit_fact_schema_health(storage) == before

    # InnoDB appends PRIMARY KEY (coverage_id) to every secondary index leaf;
    # SQLite uses implicit rowid, so verify all non-PK columns are covered here.
    query = (
        f'SELECT stock_code, scope_hash, revision_no '
        f'FROM st_pit_source_coverage INDEXED BY "{name}" '
        "WHERE scope_hash IN ('" + "a" * 64 + "') AND fact_kind='event' AND source='cninfo.announcement' "
        "AND known_at<='2026-12-02 00:00:00' AND received_at<='2026-12-02 00:00:00' "
        "ORDER BY scope_hash, revision_no"
    )
    with storage.connect() as connection:
        plan = str(connection.exec_driver_sql("EXPLAIN QUERY PLAN " + query).all())
    assert "COVERING INDEX" in plan


@pytest.mark.parametrize('statement', [
    'ALTER TABLE `st_pit_source_coverage` DROP INDEX `idx_pit_coverage_source_known_batch`, ADD INDEX x (stock_code)',
    ' alter  table probiga.st_pit_source_coverage ADD INDEX x (stock_code)',
])
def test_interrupted_index_owner_must_exit_before_another_migration(statement):
    from tools.prepare_strategy_governance_schema import _assert_pit_index_ddl_terminal, _public_failure_payload
    engine = create_engine('sqlite://')
    with engine.begin() as connection:
        connection.exec_driver_sql('CREATE TABLE owned_processes (Info TEXT, Id INTEGER, Time INTEGER, State TEXT, Command TEXT)')
        connection.execute(text("INSERT INTO owned_processes VALUES (:ddl,51,1200,'altering table','Query')"), {'ddl': statement})

    @event.listens_for(engine, 'before_cursor_execute', retval=True)
    def owned_mysql_process_inventory(connection, cursor, sql, args, context, many):
        if sql == 'SHOW FULL PROCESSLIST':
            return 'SELECT * FROM owned_processes', args
        return sql, args

    with pytest.raises(RuntimeError, match='NATIVE_SCHEMA_PREVIOUS_PIT_DDL_NOT_TERMINAL') as failure:
        _assert_pit_index_ddl_terminal(engine)
    assert failure.value.blocking_ddl_owner == {
        'connection_id':51,'elapsed_seconds':1200,'state':'altering table','command':'Query',
    }
    assert _public_failure_payload(failure.value, phase='native-replay')['blocking_ddl_owner'] == failure.value.blocking_ddl_owner
    with engine.begin() as connection:
        connection.exec_driver_sql('DELETE FROM owned_processes')
        connection.exec_driver_sql("INSERT INTO owned_processes VALUES ('ALTER TABLE probiga.st_quote_event_v2 ADD INDEX idx_quote_event_v2_time_quality (quote_at)',175677,1564,'altering table','Query')")
    _assert_pit_index_ddl_terminal(engine)
    engine.dispose()


def test_mysql_historical_later_scopes_uses_covering_envelope_index_without_primary_reads(monkeypatch):
    from datetime import datetime
    import time
    from server.common import historical_announcement_read as har

    scope_a = "a" * 64
    scope_b = "b" * 64
    captured = []

    def fake_dir(connection, statement, parameters, *, fields, deadline, stage):
        captured.append((str(statement), dict(parameters), fields))
        return [(scope_a, 4), (scope_b, 2)]

    monkeypatch.setattr(har, "_read_historical_directory_rows", fake_dir)
    monkeypatch.setattr(
        pit_facts,
        "_read_historical_metadata_rows",
        lambda *args, **kwargs: pytest.fail("MySQL covering envelope index must not read PRIMARY rows"),
    )
    fake_conn = SimpleNamespace(dialect=SimpleNamespace(name="mysql"))
    later = pit_facts._read_historical_later_scopes(
        fake_conn,
        selected_revisions={scope_a: 3, scope_b: 2},
        source="cninfo.announcement",
        frontier=datetime(2026, 12, 5, 22, 0, 0),
        deadline=time.monotonic() + 60,
        offset=0,
    )
    assert later == {scope_a}
    assert len(captured) == 1
    assert "FORCE INDEX (idx_pit_coverage_scope_rev_envelope)" in captured[0][0]
    assert captured[0][2] == ("scope_hash", "revision_no")


def test_mysql_historical_chain_metadata_caches_verified_rows_by_revision(monkeypatch):
    from datetime import datetime
    import time
    from server.common import historical_announcement_read as har

    scope_a = "1" * 64
    fingerprint = "2" * 64
    cid = pit_facts.canonical_hash({
        "schema": "probiga.pit-source-coverage-id.v1",
        "scope_hash": scope_a,
        "coverage_fingerprint_hash": fingerprint,
    })
    known = datetime(2026, 9, 7, 19, 0, 0)
    meta_calls = []

    def fake_dir(connection, statement, parameters, *, fields, deadline, stage):
        assert "FORCE INDEX (idx_pit_coverage_scope_rev_envelope)" in str(statement)
        assert parameters["received"] == known
        assert fields == ("coverage_id", "stock_code", "known_at", "revision_no")
        return [(cid, "000001", "2026-09-07 19:00:00", 1)]

    def fake_meta(connection, identifiers, **kwargs):
        meta_calls.append(list(identifiers))
        return [{
            "coverage_id": cid,
            "scope_hash": scope_a,
            "stock_code": "000001",
            "revision_no": 1,
            "supersedes_coverage_id": None,
            "known_at": known,
            "received_at": known,
            "covered_through_at": known,
            "coverage_status": "COMPLETE",
            "coverage_fingerprint_hash": fingerprint,
            "fact_kind": "event",
            "source": "cninfo.announcement",
        }]

    monkeypatch.setattr(har, "_read_historical_directory_rows", fake_dir)
    monkeypatch.setattr(pit_facts, "_read_historical_metadata_rows", fake_meta)
    if hasattr(pit_facts._read_historical_chain_metadata, "_row_cache"):
        pit_facts._read_historical_chain_metadata._row_cache.clear()
    fake_conn = SimpleNamespace(dialect=SimpleNamespace(name="mysql"))
    first = pit_facts._read_historical_chain_metadata(
        fake_conn, codes=["000001"], scopes=[scope_a], source="cninfo.announcement",
        received=known, frontier=datetime(2026, 12, 5, 22, 0, 0),
        deadline=time.monotonic() + 60, offset=0,
    )
    second = pit_facts._read_historical_chain_metadata(
        fake_conn, codes=["000001"], scopes=[scope_a], source="cninfo.announcement",
        received=known, frontier=datetime(2026, 12, 5, 22, 0, 0),
        deadline=time.monotonic() + 60, offset=0,
    )
    assert meta_calls == [[cid]]
    assert first == second and len(first) == 1 and first[0]["coverage_id"] == cid


def test_mysql_historical_chain_metadata_packs_tail_revisions_and_prefetches_store(monkeypatch):
    from datetime import datetime
    import time
    from server.common import historical_announcement_read as har

    scope_a = "a" * 64
    known = datetime(2026, 11, 9, 23, 0, 0)
    # 100 tiny tail revisions (1 ID each) must pack into a single batched metadata call
    # rather than 100 per-revision store round trips, and then hit get_many in one batch.
    dir_rows = []
    by_id = {}
    for rev in range(1, 101):
        fp = f"{rev:064x}"
        cid = pit_facts.canonical_hash({
            "schema": "probiga.pit-source-coverage-id.v1",
            "scope_hash": scope_a,
            "coverage_fingerprint_hash": fp,
        })
        dir_rows.append((cid, "000001", "2026-11-09 23:00:00", rev))
        by_id[cid] = {
            "coverage_id": cid, "scope_hash": scope_a, "stock_code": "000001",
            "revision_no": rev, "supersedes_coverage_id": None,
            "known_at": known, "received_at": known, "covered_through_at": known,
            "coverage_status": "COMPLETE", "coverage_fingerprint_hash": fp,
            "fact_kind": "event", "source": "cninfo.announcement",
        }

    store_data = {}
    get_many_calls = []

    class FakeStore:
        def get_many(self, generation, stage, keys):
            get_many_calls.append(len(keys))
            return {k: store_data[k] for k in keys if k in store_data}

    meta_calls = []

    def fake_meta(connection, identifiers, **kwargs):
        meta_calls.append(len(identifiers))
        chunk_rows = [dict(by_id[cid]) for cid in identifiers]
        store_data[pit_facts.canonical_hash(list(identifiers))] = pit_facts._json_safe({
            "ids": list(identifiers), "rows": chunk_rows,
        })
        return chunk_rows

    monkeypatch.setattr(har, "_read_historical_directory_rows", lambda *_a, **_kw: list(dir_rows))
    monkeypatch.setattr(pit_facts, "_read_historical_metadata_rows", fake_meta)
    if hasattr(pit_facts._read_historical_chain_metadata, "_row_cache"):
        pit_facts._read_historical_chain_metadata._row_cache.clear()
    fake_conn = SimpleNamespace(dialect=SimpleNamespace(name="mysql"))
    store = FakeStore()

    first = pit_facts._read_historical_chain_metadata(
        fake_conn, codes=["000001"], scopes=[scope_a], source="cninfo.announcement",
        received=known, frontier=datetime(2026, 12, 5, 23, 0, 0),
        deadline=time.monotonic() + 60, offset=0, metadata_store=store,
    )
    assert len(first) == 100
    assert meta_calls == [100]  # 100 tiny tail revisions packed into ONE call

    # Clear RAM cache and verify second call hits FakeStore.get_many in ONE batch with 0 DB reads.
    pit_facts._read_historical_chain_metadata._row_cache.clear()
    second = pit_facts._read_historical_chain_metadata(
        fake_conn, codes=["000001"], scopes=[scope_a], source="cninfo.announcement",
        received=known, frontier=datetime(2026, 12, 5, 23, 0, 0),
        deadline=time.monotonic() + 60, offset=0, metadata_store=store,
    )
    assert second == first
    assert meta_calls == [100]
    assert get_many_calls == [1, 1]
