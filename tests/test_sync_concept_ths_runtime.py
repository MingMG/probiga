import importlib
import json
import sys
from datetime import datetime
from collections import Counter
from contextlib import contextmanager
from unittest.mock import patch

import pandas as pd
import pytest
import requests
from sqlalchemy import create_engine, text

from biz.stock_info import ths_members as members


def response(index, total, codes, limit=15, order="d"):
    payload = {"block": {"subcodeCount": total}, "items": [{"5": code, "55": "股票"} for code in codes]}
    return f"quotebridge_v2_blockrank_{index}_8_{order}{limit}({json.dumps(payload)});"


def collection(index="885001", codes=("600000",)):
    return members.collect_members(index, as_of="2026-09-11", fetch=lambda _: response(index, len(codes), codes))


def test_cli_opens_shared_tls_engine_only_when_run():
    sys.modules.pop("tools.sync_concept_ths", None)
    with patch("server.common.batch_db.create_batch_engine") as factory:
        module = importlib.import_module("tools.sync_concept_ths")
        factory.assert_not_called()
        with patch.object(module, "run_sync", return_value={"status": "PARTIAL"}):
            assert module.main() == 2
        factory.assert_called_once_with()
        factory.return_value.dispose.assert_called_once()


@pytest.mark.parametrize("change", [None, "date", "catalog", "receipt"])
def test_member_resume_uses_prior_catalog_when_directory_detail_is_unavailable(member_db, monkeypatch, change):
    module = importlib.import_module("tools.sync_concept_ths")
    monkeypatch.setattr(module, "authoritative_closed_trade_date", lambda engine: "2026-09-11")
    receipt = {"schema": members.RESULT_SCHEMA, "provider": "ths_native_members",
               "status": "PARTIAL", "source_trade_date": "2026-09-11", "catalog_count": 1,
               "catalog_sha256": members.result_hash([["885001", "300001"]]),
               "completed_indices": [], "failed_indices": [{"index_code": "885001"}]}
    receipt["result_sha256"] = members.result_hash(receipt)
    if change == "receipt":
        receipt["status"] = "COMPLETE"
    with member_db.begin() as conn:
        conn.execute(text("CREATE TABLE si_concept_code_ths (index_code TEXT,concept_code TEXT,name TEXT,etl_sync_at DATETIME)"))
        conn.execute(text("INSERT INTO si_concept_code_ths VALUES ('885001',:cid,'概念',:stamp)"), {
            "cid": "300002" if change == "catalog" else "300001",
            "stamp": "2026-09-10 18:00:00" if change == "date" else "2026-09-11 18:00:00"})
        conn.execute(text("INSERT INTO st_scheduled_task_history VALUES (1,27,'sync_concept_ths','2026-09-11 18:00:00','2026-09-11 18:10:00','failed',:output)"),
                     {"output": json.dumps(receipt)})
    with patch.object(module, "sync_concept_code_ths", side_effect=RuntimeError("THS detail ReadTimeout")) as refresh:
        with patch.object(module, "sync_member_partitions", return_value={"status": "COMPLETE"}) as collect:
            if change is None:
                assert module.run_sync(member_db) == {"status": "COMPLETE"}
                refresh.assert_not_called()
                assert collect.call_args.args[1]["index_code"].tolist() == ["885001"]
            else:
                with pytest.raises(RuntimeError, match="ReadTimeout"):
                    module.run_sync(member_db)
                collect.assert_not_called()


@pytest.mark.parametrize("body,match", [
    (response("885002", 1, ["600000"]), "identity differs"),
    (response("885001", 2, ["600000"]), "identity differs"),
    (response("885001", 2, ["600000", "600000"]), "full member identity differs"),
    (response("885001", 1, ["60000"]), "identity invalid"),
    ("<html>login</html>", "identity differs"),
])
def test_native_incomplete_or_wrong_identity_never_returns_publishable_collection(body, match):
    with pytest.raises(RuntimeError, match=match):
        members.collect_members("885001", as_of="2026-09-11", fetch=lambda _: body)


def test_native_requests_exact_rounded_limit_and_refuses_changing_total():
    calls = []
    codes = [f"600{i:03d}" for i in range(16)]
    def fetch(url):
        calls.append(url)
        return response("885001", 16, codes[:15]) if len(calls) == 1 else response("885001", 16, codes, limit=30)
    assert len(members.collect_members("885001", as_of="2026-09-11", fetch=fetch)["members"]) == 16
    assert calls[-1].endswith("/d30.js")
    replies = iter([response("885001", 16, codes[:15]), response("885001", 17, codes, limit=30)])
    with pytest.raises(RuntimeError, match="total changed"):
        members.collect_members("885001", as_of="2026-09-11", fetch=lambda _: next(replies))


@pytest.mark.parametrize("day,total,codes,error", [
    ("2026-09-11", 2, ["600000", "600001"], None),
    ("2026-09-10", 2, ["600000", "600001"], "date differs"),
    ("2026-09-11", 3, ["600000", "600001"], "totals disagree"),
    ("2026-09-11", 2, ["600000"], None),
])
def test_native_directory_resolves_non_quoted_members_only_with_matching_date_and_total(day, total, codes, error):
    data = {"result": {"report": day, "listdata": {day: [[code, "XD股票", "", 0, 0, 0, 0, 0] for code in codes]}}}
    html = f'<title>概念(885001) 最新动态_F10_同花顺金融服务网</title><p>概念股数量：{total}家</p><div id="concept_data">{json.dumps(data)}</div>'
    def fetch(url):
        if "basic." in url:
            return html
        suffix = url.rsplit("/", 1)[-1].removesuffix(".js")
        return response("885001", 2, ["600000"], limit=int(suffix[1:]), order=suffix[0])
    if error:
        with pytest.raises(RuntimeError, match=error):
            members.collect_members("885001", as_of="2026-09-11", fetch=fetch)
    else:
        collected = members.collect_members("885001", as_of="2026-09-11", fetch=fetch)["members"]
        assert collected == [
            {"stock_code": code, "short_name": "股票" if code == "600000" else "XD股票"}
            for code in codes
        ]


@pytest.fixture
def member_db(monkeypatch, tmp_path):
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date DATE,trade_status INTEGER)"))
        conn.execute(text("INSERT INTO si_trade_calendar VALUES ('2026-09-11',1)"))
        conn.execute(text("CREATE TABLE si_concept_constituent_ths (query_type TEXT,query_key TEXT,stock_code TEXT,short_name TEXT,etl_sync_at DATETIME)"))
        conn.execute(text("CREATE TABLE st_scheduled_tasks (id INTEGER PRIMARY KEY,script_path TEXT)"))
        conn.execute(text("INSERT INTO st_scheduled_tasks VALUES (27,'tools/sync_concept_ths.py')"))
        conn.execute(text("CREATE TABLE st_scheduled_task_history (id INTEGER PRIMARY KEY,task_id INTEGER,task_type TEXT,run_at DATETIME,finished_at DATETIME,status TEXT,output TEXT)"))
        conn.execute(text("CREATE INDEX idx_member_history_task ON st_scheduled_task_history(task_id,id)"))
        for kind, key in [("index_code", "885001"), ("concept_code", "300001"), ("index_code", "885002")]:
            conn.execute(text("INSERT INTO si_concept_constituent_ths VALUES (:kind,:key,'600999','old','2026-08-11')"), {"kind": kind, "key": key})
    @contextmanager
    def lock(engine, name, **kwargs):
        with engine.connect() as conn:
            yield conn
    monkeypatch.setattr(members, "mysql_named_lock", lock)
    yield engine
    engine.dispose()


def test_verified_partition_replaces_its_alias_and_preserves_other_partition(member_db):
    assert members.publish_members(member_db, collection(), concept_code="300001") == 1
    with member_db.connect() as conn:
        rows = list(conn.execute(text("SELECT query_type,query_key,stock_code FROM si_concept_constituent_ths ORDER BY query_key")))
    assert rows == [("index_code", "885001", "600000"), ("index_code", "885002", "600999")]


def test_insert_failure_rolls_back_partition_and_alias_deletion(member_db, monkeypatch):
    def fail(*args, **kwargs):
        raise RuntimeError("database unavailable")
    monkeypatch.setattr(pd.DataFrame, "to_sql", fail)
    with pytest.raises(RuntimeError, match="database unavailable"):
        members.publish_members(member_db, collection(), concept_code="300001")
    with member_db.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM si_concept_constituent_ths WHERE stock_code='600999'")).scalar() == 3


def test_incomplete_partition_does_not_block_other_verified_partitions(member_db, monkeypatch):
    complete = collection()
    def collect(index, **kwargs):
        if index == "885002":
            raise RuntimeError("THS native members incomplete: 885002")
        return complete
    monkeypatch.setattr(members, "collect_members", collect)
    catalog = pd.DataFrame([{"index_code": "885001", "concept_code": "300001"}, {"index_code": "885002", "concept_code": "300002"}])
    result = members.sync_member_partitions(member_db, catalog)
    assert result["status"] == "PARTIAL"
    assert result["completed_indices"] == ["885001"]
    assert result["failed_indices"][0]["index_code"] == "885002"
    digest = result.pop("result_sha256")
    assert digest == members.result_hash(result)
    with member_db.connect() as conn:
        assert conn.execute(text("SELECT etl_sync_at FROM si_concept_constituent_ths WHERE query_key='885002'")).scalar() == "2026-08-11"


def test_authoritative_empty_partition_removes_old_members_without_synthetic_rows(member_db):
    assert members.publish_members(member_db, collection(codes=()), concept_code="300001") == 0
    with member_db.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM si_concept_constituent_ths WHERE query_key IN ('885001','300001')")).scalar() == 0


def _gateway_failure():
    response = requests.Response()
    response.status_code = 502
    try:
        raise requests.HTTPError(response=response)
    except requests.HTTPError as cause:
        raise RuntimeError("THS public request failed: status=502") from cause


def test_retry_only_failed_network_partitions_without_republishing_success(member_db, monkeypatch):
    results = {index: collection(index, (code,)) for index, code in
               [("885001", "600001"), ("885002", "600002")]}
    calls, publishes, sleeps = Counter(), [], []
    publisher = members.publish_members
    def collect(index, **kwargs):
        calls[index] += 1
        if index == "885003":
            raise RuntimeError("THS native members incomplete: 885003")
        if index == "885002" and calls[index] == 1:
            _gateway_failure()
        return results[index]
    def publish(engine, payload, **kwargs):
        publishes.append(payload["index_code"])
        return publisher(engine, payload, **kwargs)
    monkeypatch.setattr(members, "collect_members", collect)
    monkeypatch.setattr(members, "publish_members", publish)
    monkeypatch.setattr(members.time, "sleep", sleeps.append)
    catalog = pd.DataFrame([{"index_code": f"88500{i}", "concept_code": f"30000{i}"} for i in (1, 2, 3)])
    result = members.sync_member_partitions(member_db, catalog)
    assert calls == {"885001": 1, "885002": 2, "885003": 1}
    assert Counter(publishes) == {"885001": 1, "885002": 1}
    assert sleeps == [5]
    assert result["completed_indices"] == ["885001", "885002"]
    assert result["failed_indices"] == [{"index_code": "885003", "error": "THS native members incomplete: 885003"}]
    assert result["rows_written"] == 2
    with member_db.connect() as conn:
        assert conn.execute(text("SELECT stock_code FROM si_concept_constituent_ths WHERE query_key='885002'")).scalar() == "600002"


def test_persistent_gateway_failure_is_bounded_and_preserves_old_partition(member_db, monkeypatch):
    calls, sleeps = [], []
    def collect(index, **kwargs):
        calls.append(index)
        _gateway_failure()
    monkeypatch.setattr(members, "collect_members", collect)
    monkeypatch.setattr(members.time, "sleep", sleeps.append)
    result = members.sync_member_partitions(member_db, pd.DataFrame([
        {"index_code": "885002", "concept_code": "300002"},
    ]))
    assert calls == ["885002"] * 3
    assert sleeps == [5, 10]
    assert result["status"] == "PARTIAL"
    assert result["rows_written"] == 0
    with member_db.connect() as conn:
        assert conn.execute(text("SELECT stock_code,etl_sync_at FROM si_concept_constituent_ths WHERE query_key='885002'")).one() == ("600999", "2026-08-11")


def _dated_members(index, expected, codes, day="2026-11-02"):
    data = {"result": {"report": day, "listdata": {
        day: [[code, "股票", "", 0, 0, 0, 0, 0] for code in codes]}}}
    return (f'<title>概念({index}) 最新动态_F10_同花顺金融服务网</title>'
            f'<p>概念股数量：{expected}家</p><div id="concept_data">{json.dumps(data)}</div>')


def test_dated_directory_publishes_exact_partition_without_refused_quote_host(member_db, monkeypatch):
    calls = []
    codes = [f"600{i:03d}" for i in range(87)]
    def request(self, url):
        calls.append(url)
        if url != "https://basic.10jqka.com.cn/48/885733/":
            raise RuntimeError("THS public request failed: status=403")
        return _dated_members("885733", len(codes), codes, "2026-09-11")
    monkeypatch.setattr(members.PublicReader, "__call__", request)
    catalog = pd.DataFrame([{"index_code": "885733", "concept_code": "300733"}])
    result = members.sync_member_partitions(member_db, catalog)
    assert result["status"] == "COMPLETE"
    assert result["rows_written"] == result["raw_record_count"] == 87
    assert result["source_proven_indices"] == ["885733"]
    with member_db.connect() as conn:
        assert list(conn.execute(text("SELECT stock_code FROM si_concept_constituent_ths "
                                      "WHERE query_key='885733' ORDER BY stock_code")).scalars()) == codes
    resumed = members.sync_member_partitions(member_db, catalog)
    assert resumed["reused_indices"] == ["885733"] and not resumed["rows_written"]
    assert calls == ["https://basic.10jqka.com.cn/48/885733/"]


@pytest.mark.parametrize("day,expected,reason", [
    ("2026-12-30", 1, "date differs"),
    ("2026-12-31", 2, "status=403"),
])
def test_missing_or_stale_directory_cannot_become_exact_when_ranking_is_blocked(day, expected, reason):
    def blocked(url):
        raise RuntimeError("THS public request failed: status=403")
    with pytest.raises(RuntimeError, match=reason):
        members.collect_members("885431", as_of="2026-12-31", fetch=blocked,
                                directory_fetch=lambda _: _dated_members("885431", expected, ["603836"], day))


def test_saved_short_directory_requires_matching_dated_proof_and_independent_rank():
    def rank(url):
        suffix = url.rsplit("/", 1)[1][:-3]
        return response("885494", 2, ["600287"], int(suffix[1:]), suffix[0])
    result = members.collect_members("885494", as_of="2026-12-31", fetch=rank,
                                    directory_fetch=lambda _: _dated_members("885494", 2, ["600287"], "2026-12-31"))
    members.validate_collection(result)
    with pytest.raises(RuntimeError, match="source identity"):
        members.validate_collection(dict(result, source_trade_date="2027-01-04"))
    with pytest.raises(RuntimeError, match="independent ranking"):
        members.validate_collection(dict(result, source_proofs=result["source_proofs"][1:]))


@pytest.mark.parametrize("case", ["live", "short", "bad_quote", "cached_quote", "wrong_day", "without_price", "quoted_extra",
                                  "reverse_changed", "header_rank_short"])
def test_native_complete_live_members_and_unquoted_identity(member_db, monkeypatch, case):
    class Clock(datetime):
        @classmethod
        def now(cls):
            return cls(2026, 12, 31, 21)
    monkeypatch.setattr(members, "datetime", Clock)
    monkeypatch.setattr(members, "get_kline_engine", lambda: member_db)
    with member_db.begin() as c:
        c.execute(text("CREATE TABLE sm_stock_kline (stock_code TEXT,trade_date TEXT,k_type INT,adjust_type INT,"
                       "quality_status TEXT,permission_status TEXT,pre_close REAL,open REAL,high REAL,low REAL,close REAL)"))
        c.execute(text("INSERT INTO sm_stock_kline VALUES ('002371','2026-12-31',1,0,'VERIFIED','SUPPORTED',"
                       "507.68,502,522.33,495.80,518.60)"))
    def rank(url):
        order = url.split("/")[-1][0]
        first = {"5":"002371", "55":"北方华创", "6":"507.68", "7":"502.00", "8":"522.33",
                 "9":"495.80", "10":"517" if case == "bad_quote" else "518.60"}
        second = {"5":"301700", "55":"季丰电子", "6":"", "7":"", "8":"", "9":"", "10":""}
        if case == "cached_quote" and order == "d":
            first["10"] = "512.34"
        if case == "quoted_extra":
            second["8"] = "9"
        if order == "a" and case == "reverse_changed":
            second["5"] = "301701"
        items = [first] if case == "header_rank_short" else [first,second]
        return f"quotebridge_v2_blockrank_885897_8_{order}15(" + json.dumps(
            {"block":{"subcodeCount":2}, "items":items}) + ");"
    html = "<title>中芯国际概念(885897) 最新动态_F10_同花顺金融服务网</title>概念股数量：2家"
    if case in {"short","reverse_changed","quoted_extra"}:
        html = _dated_members("885897",2,["002371"],"2026-12-31")
    if case == "without_price":
        with member_db.begin() as c:
            c.execute(text("DELETE FROM sm_stock_kline"))
    def collect():
        return members.collect_members("885897", as_of="2026-12-30" if case=="wrong_day" else "2026-12-31",
                                       fetch=rank, directory_fetch=lambda _:html)
    if case not in {"live","short","cached_quote"}:
        with pytest.raises(RuntimeError, match="THS "):
            collect()
        return
    result = collect()
    members.validate_collection(result)
    if case == "cached_quote":
        chosen = next(p for p in result["source_proofs"] if p["raw_inventory_sha256"] == result["raw_inventory_sha256"])
        assert chosen["source"].endswith(":a15")
        assert chosen["rank_evidence"]["prices"]["002371"][-1] == "518.60"
    assert result["members"][-1] == {"stock_code":"301700", "short_name":"季丰电子"}
    assert members.publish_members(member_db, result, concept_code="300007") == 2
    with pytest.raises(RuntimeError, match="independent native ranking"):
        kept = result["source_proofs"][1:] if case == "cached_quote" else result["source_proofs"][:-1]
        members.validate_collection(dict(result, source_proofs=kept))


def test_verified_sibling_and_native_stock_link_complete_short_f10(member_db, monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls):
            return cls(2026, 9, 11, 17)
    monkeypatch.setattr(members, "datetime", Clock)
    catalog = pd.DataFrame([{"index_code": "885772", "concept_code": "300917"},
                            {"index_code": "885956", "concept_code": "308606"}])
    identity = members.result_hash([["885772","300917"],["885956","308606"]])
    store = members.AcquisitionShards("ths_native_members",dict(source_trade_date="2026-09-11", catalog_sha256=identity))
    store.save("885772", collection("885772", ("603295",)))
    calls = []
    def request(self, url):
        calls.append(url)
        if url.endswith("/48/885956/"):
            return _dated_members("885956", 2, ["600001"], "2026-09-11")
        if url.endswith("/603295/concept.html"):
            return ('<title>股票(603295) 概念题材_F10_同花顺金融服务网</title>'
                    '<input id="stockCode" value="603295"><input id="stockName" value="股票">'
                    '<input id="F001" value="A">最新价： -- 涨跌幅： --'
                    '<table><tr><td class="gnName" clid="885956">智慧政务</td>'
                    '<td class="retractCon" cid="308606"></td></tr></table>')
        raise AssertionError("no blocked rank request")
    monkeypatch.setattr(members.PublicReader, "__call__", request)
    monkeypatch.setattr(members,"_unquoted_candidates",lambda engine,saved,day:{
        "603295":("885772","股票",saved["885772"]["raw_inventory_sha256"])})
    result = members.sync_member_partitions(member_db, catalog)
    assert result["status"] == "COMPLETE" and result["published_row_count"] == 3
    part = store.load("885956")
    members.validate_collection(part)
    assert part["source_proofs"][-1]["links"][0]["cid"] == "308606"
    assert members.sync_member_partitions(member_db, catalog)["rows_written"] == 0 and len(calls) == 2
    with pytest.raises(RuntimeError, match="stock profile"):
        members.validate_collection(dict(part,source_proofs=part["source_proofs"][1:]))


@pytest.mark.parametrize("index,expected,duplicated", [
    ("885431", 1068, "603836"), ("885494", 799, "600287"),
    ("885935", 82, "600468"), ("886113", 105, "600346"),
])
def test_complete_native_raw_records_project_identical_duplicates_to_unique_members(index, expected, duplicated):
    # Exact source defect captured 2026-11-02: header counts raw records,
    # one identical native member is repeated; the dated F10 has unique rows.
    codes = [duplicated] + [f"6{i:05d}" for i in range(1, expected + 1)
                            if f"6{i:05d}" != duplicated][:expected - 2]
    calls = []
    def fetch(url):
        calls.append(url)
        if "basic." in url:
            return _dated_members(index, expected, codes)
        if url.endswith("/d15.js"):
            return response(index, expected, codes[:15])
        if url.endswith("/a3000.js"):
            return response(index, expected, codes + [duplicated], limit=3000, order="a")
        limit = min(3000, ((expected + 14) // 15) * 15)
        return response(index, expected, codes, limit=limit, order="a" if f"/a{limit}.js" in url else "d")
    result = members.collect_members(index, as_of="2026-11-02", fetch=fetch)
    members.validate_collection(result)
    assert result["expected_count"] == expected - 1
    assert result["raw_record_count"] == result["expected_raw_record_count"] == expected
    assert result["unique_security_count"] == expected - 1
    assert result["duplicate_record_count"] == 1
    assert set(row["stock_code"] for row in result["members"]) == set(codes)
    assert calls[-1].endswith("/a3000.js")


def test_conflicting_duplicate_cannot_be_projected_or_published():
    body = response("885001", 2, ["600000", "600000"]).replace(
        '"55": "\\u80a1\\u7968"}', '"55": "different"}', 1)
    with pytest.raises(RuntimeError, match="conflicting duplicate"):
        members.collect_members("885001", as_of="2026-09-11", fetch=lambda _: body)


def test_resume_uses_durable_source_shards_and_rechecks_db_without_refetching_success(member_db, monkeypatch):
    calls = Counter()
    ready = False
    payloads = {index: collection(index, (code,)) for index, code in
                [("885001", "600001"), ("885002", "600002")]}
    def collect(index, **_kwargs):
        calls[index] += 1
        if index == "885002" and not ready:
            raise RuntimeError("THS native members incomplete: 885002")
        return payloads[index]
    monkeypatch.setattr(members, "collect_members", collect)
    catalog = pd.DataFrame([{"index_code": "885001", "concept_code": "300001"},
                            {"index_code": "885002", "concept_code": "300002"}])
    first = members.sync_member_partitions(member_db, catalog)
    assert first["status"] == "PARTIAL"
    ready = True
    second = members.sync_member_partitions(member_db, catalog)
    assert second["status"] == "COMPLETE"
    assert second["reused_indices"] == ["885001"]
    assert second["rows_written"] == 1
    assert calls == {"885001": 1, "885002": 2}
    assert second["completed_units"] == second["total_units"] == 2
    # Reusing a source shard never trusts a mutable DB row without readback.
    with member_db.begin() as conn:
        conn.execute(text("UPDATE si_concept_constituent_ths SET short_name='corrupted' WHERE query_key='885001'"))
    third = members.sync_member_partitions(member_db, catalog)
    assert third["status"] == "COMPLETE"
    assert third["rows_written"] == 1
    assert calls == {"885001": 1, "885002": 2}


def _store_member_receipt(engine, result, *, started="2026-09-11 17:00:00", history_id=1):
    with engine.begin() as connection:
        connection.execute(text(
            "INSERT INTO st_scheduled_task_history VALUES "
            "(:id,27,'sync_concept_ths',:started,:finished,:status,:output)"
        ), {"id": history_id, "started": started, "finished": result["observed_at"],
            "status": "failed" if result["status"] == "PARTIAL" else "success",
            "output": json.dumps(result, ensure_ascii=False)})


def _published_receipt(complete, failed, *, rows, empty=()):
    result = dict(schema=members.RESULT_SCHEMA, provider="ths_native_members", status="PARTIAL",
        source_trade_date="2026-09-11", observed_at="2026-09-11T18:00:00",
        catalog_count=len(complete) + len(failed), completed_indices=complete,
        empty_indices=list(empty), failed_indices=[{"index_code": index, "error": "source incomplete"}
                                                  for index in failed],
        rows_written=rows, publication_scope="exact_native_index_partition")
    return {**result, "result_sha256": members.result_hash(result)}


def test_386_published_partitions_resume_without_raw_shards_or_rewriting_them(member_db, monkeypatch):
    # Production shape: the prior native collector published 68,534 rows in
    # 386 of 390 partitions, and retained only this scheduler receipt.
    completed = [f"{885001 + i:06d}" for i in range(386)]
    failed = ["885431", "885494", "885935", "886113"]
    catalog = pd.DataFrame([{"index_code": index, "concept_code": f"{300000 + i:06d}"}
                            for i, index in enumerate(completed + failed)])
    old_rows = [dict(index=index, code=f"{600000 + j:06d}", name="原有股票")
                for i, index in enumerate(completed) for j in range(177 + (i < 212))]
    assert len(old_rows) == 68534
    with member_db.begin() as connection:
        connection.execute(text("DELETE FROM si_concept_constituent_ths"))
        connection.execute(text("INSERT INTO si_concept_constituent_ths VALUES "
                                "('index_code',:index,:code,:name,'2026-09-11 17:30:00')"), old_rows)
    _store_member_receipt(member_db, _published_receipt(completed, failed, rows=len(old_rows)))
    fetched, published = [], []
    publisher = members.publish_members
    remaining = {index: collection(index) for index in failed}

    def fetch(index, **kwargs):
        fetched.append(index)
        assert index in failed, "a verified published partition must not be fetched again"
        return remaining[index]

    def publish(engine, payload, **kwargs):
        published.append(payload["index_code"])
        return publisher(engine, payload, **kwargs)

    monkeypatch.setattr(members, "collect_members", fetch)
    monkeypatch.setattr(members, "publish_members", publish)
    result = members.sync_member_partitions(member_db, catalog)
    assert result["status"] == "COMPLETE"
    assert sorted(fetched) == sorted(published) == sorted(failed)
    assert result["reused_published_indices"] == result["reused_indices"] == completed
    assert result["source_proven_indices"] == sorted(failed)
    assert result["raw_record_count"] == result["unique_security_count"] == 4
    assert result["rows_written"] == 4 and result["published_row_count"] == 68538
    with member_db.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM si_concept_constituent_ths "
            "WHERE etl_sync_at='2026-09-11 17:30:00'")).scalar_one() == 68534
    # A subsequent run can still reuse published rows after its local raw
    # checkpoint files disappear, without inventing raw-inventory evidence.
    _store_member_receipt(member_db, result, history_id=2, started="2026-09-12 00:00:00")
    scope = dict(source_trade_date="2026-09-11", catalog_sha256=result["catalog_sha256"])
    shards = members.AcquisitionShards("ths_native_members", scope)
    for index in failed:
        shards._path(index).unlink()
    second = members.sync_member_partitions(member_db, catalog)
    assert second["status"] == "COMPLETE" and second["rows_written"] == 0
    assert second["raw_record_count"] == 0 and second["source_proven_indices"] == []
    assert len(second["reused_published_indices"]) == 390
    assert second["published_partition_root_sha256"] == result["published_partition_root_sha256"]
    assert len(fetched) == len(published) == 4
    # The new content binding cannot be bypassed by falling back to the older
    # summary-only receipt if a mutable DB partition later changes.
    with member_db.begin() as connection:
        connection.execute(text("UPDATE si_concept_constituent_ths SET short_name='changed' "
                                "WHERE query_key=:index"), {"index": completed[0]})
    assert members._reuse_published_partitions(member_db, sorted(catalog.to_dict("records"),
        key=lambda row: row["index_code"]), as_of="2026-09-11", now=members.datetime.now()) == {}


@pytest.mark.parametrize("corruption", ["hash", "date", "catalog", "count", "timestamp", "duplicate"])
def test_published_partition_reuse_rejects_unproven_receipt_or_readback(member_db, corruption):
    receipt = _published_receipt(["885001"], ["885002"], rows=1)
    with member_db.begin() as connection:
        connection.execute(text("UPDATE si_concept_constituent_ths SET etl_sync_at='2026-09-11 17:30:00' "
                                "WHERE query_key='885001'"))
        if corruption == "timestamp":
            connection.execute(text("UPDATE si_concept_constituent_ths SET etl_sync_at='2026-09-10' "
                                    "WHERE query_key='885001'"))
        elif corruption == "duplicate":
            connection.execute(text("INSERT INTO si_concept_constituent_ths VALUES "
                "('index_code','885001','600999','old','2026-09-11 17:30:00')"))
    if corruption == "hash":
        receipt["result_sha256"] = "0" * 64
    else:
        if corruption == "date": receipt["source_trade_date"] = "2026-09-10"
        if corruption == "catalog": receipt["failed_indices"][0]["index_code"] = "885003"
        if corruption == "count": receipt["rows_written"] = 2
        unsigned = {key: value for key, value in receipt.items() if key != "result_sha256"}
        receipt["result_sha256"] = members.result_hash(unsigned)
    _store_member_receipt(member_db, receipt)
    records = [dict(index_code="885001", concept_code="300001"),
               dict(index_code="885002", concept_code="300002")]
    assert members._reuse_published_partitions(member_db, records, as_of="2026-09-11",
                                              now=members.datetime.now()) == {}


def test_published_authoritative_empty_partition_is_reused_without_synthetic_members(member_db, monkeypatch):
    with member_db.begin() as connection:
        connection.execute(text("DELETE FROM si_concept_constituent_ths WHERE query_key='885001'"))
    _store_member_receipt(member_db, _published_receipt(["885001"], ["885002"], rows=0,
                                                       empty=["885001"]))
    remaining = collection("885002")
    fetched = []

    def fetch(index, **kwargs):
        fetched.append(index)
        return remaining

    monkeypatch.setattr(members, "collect_members", fetch)
    result = members.sync_member_partitions(member_db, pd.DataFrame([
        dict(index_code="885001", concept_code="300001"),
        dict(index_code="885002", concept_code="300002"),
    ]))
    assert result["status"] == "COMPLETE" and fetched == ["885002"]
    assert result["empty_indices"] == result["reused_published_indices"] == ["885001"]
    assert result["published_row_count"] == result["rows_written"] == 1
    with member_db.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM si_concept_constituent_ths "
                                       "WHERE query_key='885001'")).scalar_one() == 0
