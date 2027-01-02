from datetime import date, datetime, timedelta
from pathlib import Path
import json
import shutil
import subprocess

import pytest
from sqlalchemy import create_engine, text, event

from server.api.routers import research_tools as tools
from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
from server.common.formal_analysis_store import FormalAnalysisStore
from server.common.qmt_attestation_contract import canonical_digest

DAY = "2026-11-18"


@pytest.fixture
def database(monkeypatch):
    engine = create_engine("sqlite://")
    days = []
    cursor = date.fromisoformat(DAY)
    while len(days) < 30:
        if cursor.weekday() < 5:
            days.append(cursor.isoformat())
        cursor -= timedelta(days=1)
    days.reverse()
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE si_trade_calendar (trade_date TEXT,trade_status INT)")
        conn.exec_driver_sql("CREATE TABLE st_a_list_info (trade_date TEXT,stock_code TEXT,operate_name TEXT,a_buy_amount REAL,a_sell_amount REAL,reason TEXT)")
        conn.exec_driver_sql("CREATE TABLE qmt_history_coverage_manifest (trade_date TEXT,dataset TEXT,status TEXT,strategy_eligible INT,captured_at TEXT,manifest_hash TEXT)")
        conn.exec_driver_sql("CREATE TABLE sm_stock_kline (stock_code TEXT,short_name TEXT,trade_date TEXT,close REAL,high REAL,amount REAL,data_source TEXT,quality_status TEXT,permission_status TEXT,k_type INT,adjust_type INT,etl_sync_at TEXT)")
        conn.execute(text("INSERT INTO si_trade_calendar VALUES (:day,1)"), [{"day": day} for day in days])
    monkeypatch.setattr(tools, "get_engine", lambda: engine)
    monkeypatch.setattr(tools, "get_kline_engine", lambda: engine)
    monkeypatch.setattr(tools, "_membership", lambda *_: ({"industry_hash": "a"*64,"captured_at":DAY+"T16:00:00"},[
        {"stock_code":code,"industry_code":"I1","industry_name":"电子"} for code in ["000001","000002","000003"]
    ]))
    yield engine, days
    engine.dispose()


def quote(conn, code, day, price, *, peak=150, source="qmt_datadir", amount=100):
    conn.execute(text("INSERT INTO sm_stock_kline VALUES (:code,:code,:day,:price,:peak,:amount,:source,'VERIFIED','SUPPORTED',1,0,:known)"),
                 {"code":code,"day":day,"price":price,"peak":peak,"amount":amount,"source":source,"known":day+" 16:00:00"})


def test_seat_observation_deduplicates_disclosures_and_uses_trade_sessions(database):
    engine, _ = database
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO st_a_list_info VALUES (:day,:code,:seat,:buy,0,:reason)"), [
            {"day":"2026-11-13","code":"000001","seat":"公开营业部","buy":100,"reason":"涨幅榜"},
            {"day":"2026-11-13","code":"000001","seat":"公开营业部","buy":100,"reason":"换手榜"},
            {"day":"2026-11-13","code":"000001","seat":"另一营业部","buy":20,"reason":"涨幅榜"},
            {"day":DAY,"code":"000002","seat":"公开营业部","buy":10,"reason":"涨幅榜"},
        ])
        quote(conn,"000001","2026-11-13",100)
        quote(conn,"000001","2026-11-16",105)
        quote(conn,"000002",DAY,80)
    result = tools.build_seat_observation(DAY, seat="公开营业部")
    assert result["buy_amount"] == 110
    assert result["raw_disclosure_count"] == 4 and result["deduplicated_count"] == 3
    assert result["mature_count"] == 1 and result["positive_ratio_pct"] == 100
    assert result["distribution"][2]["count"] == 1  # Exact 5%, not the >5% bucket.
    assert result["co_disclosures"] == [{"seat":"另一营业部","count":1}]
    assert result["rows"][0]["observation_status"] == "NOT_MATURE"
    mature = result["rows"][1]
    assert mature["exit_date"] == "2026-11-16" and mature["price_change_pct"] == 5


def test_period_drawdowns_exclude_missing_sessions_and_unverified_sources(database):
    engine, days = database
    window = days[-3:]
    with engine.begin() as conn:
        for day in window:
            quote(conn,"000001",day,100,peak=150,amount=200)
            quote(conn,"000002",day,100,peak=125)
            quote(conn,"000003",day,10,peak=1000,source="unverified")
        quote(conn,"000004",window[-1],5,peak=1000)
        quote(conn,"000001","2026-11-19",1,peak=10000)
    result = tools.build_period_drawdowns(DAY,start=window[0],tmt=True)
    assert result["complete_sample_count"] == 2
    assert [r["stock_code"] for r in result["rows"]] == ["000001","000002"]
    assert result["rows"][0]["peak"] == 150
    assert result["rows"][0]["drawdown_pct"] == pytest.approx(100/3)


@pytest.mark.parametrize('period',[20,30])
def test_industry_width_requires_complete_verified_window_and_strict_ma(database,period):
    engine, days = database
    with engine.begin() as conn:
        for day in days[-period:]:
            quote(conn,"000001",day,120 if day == DAY else 100)
            quote(conn,"000002",day,100)  # Equal to MA is not above it.
            if day != days[-2]:
                quote(conn,"000003",day,120)
            quote(conn,"000004",day,500,source="unknown")
        quote(conn,"000001","2026-11-19",1)
    # Reproduce the production boundary: each kline query must stay bounded to
    # <=2 trading days on idx_date_ktype.
    batches=[]
    def bounded(_conn,_cursor,sql,_parameters,context,_many):
        if 'FROM sm_stock_kline' in sql and 'idx_date_ktype' in sql:
            values=context.compiled_parameters[0]
            count=sum(1 for key in values if key.startswith('day'))
            if count>2:
                raise TimeoutError('oversized date batch exceeds live reply budget')
            batches.append(count)
    event.listen(engine,'before_cursor_execute',bounded)
    result = tools.build_industry_breadth(DAY,period=period,days=1)
    assert sum(batches)==period
    assert result["sample_count"] == 2 and result["above_count"] == 1
    assert result["breadth_pct"] == 50
    assert result["average_breadth"] == 50
    assert result["total_heat"] == 50
    assert result["rows"] == [{"industry_code":"I1","industry_name":"电子","short_name":"电子",
                               "group":"科技与自主可控","member_count":3,
                               "sample_count":2,"above_count":1,"breadth_pct":50}]
    assert len(result["matrix"]) == 1
    assert result["matrix"][0]["trade_date"] == DAY
    assert result["matrix"][0]["values"] == [50.0]


def test_industry_breadth_multi_day_matrix_groups_and_heat(database, monkeypatch):
    engine, days = database
    # Add 2 more earlier trading days so period=20, days=3 has 22 sessions.
    extra = []
    cursor = date.fromisoformat(days[0]) - timedelta(days=1)
    while len(extra) < 2:
        if cursor.weekday() < 5:
            extra.append(cursor.isoformat())
        cursor -= timedelta(days=1)
    all_days = sorted(extra + days)
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO si_trade_calendar VALUES (:day,1)"), [{"day": d} for d in extra])
        for d in all_days[-22:]:
            # 000001 (电子): rises on last 2 days -> above MA20 on last 2 days
            quote(conn, "000001", d, 120 if d >= all_days[-2] else 100)
            # 000002 (煤炭): always flat 100 -> never strictly above MA20
            quote(conn, "000002", d, 100)
            # 000003 (银行): rises on last day only -> above MA20 on last day
            quote(conn, "000003", d, 130 if d == all_days[-1] else 100)
    monkeypatch.setattr(tools, "_membership", lambda *_: ({"industry_hash": "b"*64, "captured_at": DAY+"T16:00:00"}, [
        {"stock_code": "000002", "industry_code": "SW_COAL", "industry_name": "煤炭"},
        {"stock_code": "000003", "industry_code": "SW_BANK", "industry_name": "银行"},
        {"stock_code": "000001", "industry_code": "SW_ELEC", "industry_name": "1000SW1电子"},
    ]))
    result = tools.build_industry_breadth(DAY, period=20, days=3)
    assert result["days"] == 3
    assert [g["name"] for g in result["groups"]] == ["科技与自主可控", "复苏线", "周期品"]
    assert [c["short_name"] for c in result["columns"]] == ["电子", "银行", "煤炭"]
    assert [m["trade_date"] for m in result["matrix"]] == [all_days[-1], all_days[-2], all_days[-3]]
    # Newest day: 电子=100, 银行=100, 煤炭=0 -> total_heat=200, avg=66.67
    assert result["matrix"][0]["values"] == [100.0, 100.0, 0.0]
    assert result["matrix"][0]["total_heat"] == 200.0
    assert result["matrix"][0]["average_breadth"] == pytest.approx(200 / 3, rel=1e-3)
    # Previous day: 电子=100, 银行=0, 煤炭=0 -> total_heat=100
    assert result["matrix"][1]["values"] == [100.0, 0.0, 0.0]
    assert result["matrix"][1]["total_heat"] == 100.0
    # 2 days ago: all 0
    assert result["matrix"][2]["values"] == [0.0, 0.0, 0.0]
    assert result["matrix"][2]["total_heat"] == 0.0


def test_industry_breadth_reuses_native_partitions_when_kline_missing(database, monkeypatch):
    engine, days = database
    privileged_migrate_formal_analysis_schema(engine)
    native_day = days[-5]
    core = {"trade_date": native_day, "captured_at": DAY + "T16:00:00", "run_id": "native-run",
            "entities": [{"stock_code": "000001", "classification": "TRADED",
                          "evidence": {"high": "105", "close": "100", "amount": "200"}}]}
    manifest = {**core, "manifest_hash": canonical_digest(core)}
    completion = {"row_count": 1, "run_id": "native-run"}
    monkeypatch.setattr(tools, "load_daily_native_evidence", lambda *a, **kw: (manifest, completion))
    monkeypatch.setattr(tools, "load_daily_manifest_completion", lambda *a, **kw: completion)
    with engine.begin() as conn:
        for d in days[-20:]:
            if d != native_day:
                quote(conn, "000001", d, 120 if d == DAY else 100)
        conn.execute(text("INSERT INTO qmt_history_coverage_manifest VALUES (:day,:dataset,'EXACT',1,:known,:hash)"),
                     {"day": native_day, "dataset": tools.NATIVE_EVIDENCE_DATASET, "known": DAY + " 16:00:00", "hash": manifest["manifest_hash"]})
    result = tools.build_industry_breadth(DAY, period=20, days=1)
    assert result["sample_count"] == 1 and result["above_count"] == 1
    assert result["breadth_pct"] == 100
    assert native_day in result["native_partitions"]


def test_complete_native_partition_supplies_real_prices_and_survives_reader_restarts(database,monkeypatch):
    engine, days = database
    privileged_migrate_formal_analysis_schema(engine)
    native_day = days[-2]
    core = {"trade_date":native_day,"captured_at":DAY+"T16:00:00","run_id":"native-run",
            "entities":[{"stock_code":"000001","classification":"TRADED",
                         "evidence":{"high":"150","close":"100","amount":"200"}}]}
    manifest = {**core,"manifest_hash":canonical_digest(core)}
    completion = {"row_count":1,"run_id":"native-run"}
    loaded = []
    def verified_archive(connection,day,**kwargs):
        loaded.append(day)
        assert kwargs["manifest_hash"] == manifest["manifest_hash"]
        return manifest,completion
    monkeypatch.setattr(tools,"load_daily_native_evidence",verified_archive)
    monkeypatch.setattr(tools,"load_daily_manifest_completion",lambda *args,**kwargs: completion)
    with engine.begin() as conn:
        for day in days[-3:]:
            quote(conn,"000001",day,100,peak=120,source="unverified" if day==native_day else "qmt_datadir")
        conn.execute(text("INSERT INTO qmt_history_coverage_manifest VALUES (:day,:dataset,'EXACT',1,:known,:hash)"),
                     {"day":native_day,"dataset":tools.NATIVE_EVIDENCE_DATASET,"known":DAY+" 16:00:00","hash":manifest["manifest_hash"]})
    first = tools.build_period_drawdowns(DAY,start=days[-3])
    second = tools.build_period_drawdowns(DAY,start=days[-3])
    assert loaded == [native_day]
    assert first["complete_sample_count"] == second["complete_sample_count"] == 1
    assert first["rows"][0]["peak"] == 150  # The verified native price, not the unqualified vendor row.
    assert native_day in first["native_partitions"]
    # A valid artifact cannot be rebound to a different source manifest identity.
    wrong = "f"*64
    FormalAnalysisStore(engine).put(wrong,"research_native_daily",native_day,
                                   {"manifest":manifest,"completion_sha256":canonical_digest(completion)})
    with engine.begin() as conn:
        conn.execute(text("UPDATE qmt_history_coverage_manifest SET manifest_hash=:hash"),{"hash":wrong})
    with pytest.raises(ValueError,match="数据身份"):
        tools.build_period_drawdowns(DAY,start=days[-3])


def test_research_rendering_escapes_disclosed_names_and_keeps_unknowns():
    node = shutil.which("node")
    if not node:
        pytest.skip("node unavailable")
    path = Path(__file__).resolve().parents[1]/"server/static/js/research-tools.js"
    body = """
const assert=require('node:assert/strict');
const tools=require(PATH);
const html=tools.render('seats',{security_count:1,buy_amount:100,sell_amount:0,mature_count:0,
 positive_ratio_pct:null,mean_change_pct:null,median_change_pct:null,distribution:[],co_disclosures:[],
 rows:[{trade_date:'2026-11-18',stock_code:'000001',short_name:'<script>bad()</script>',price_change_pct:null,
 observation_status:'NOT_MATURE',buy_amount:100,sell_amount:0}]});
assert.ok(html.includes('&lt;script&gt;bad()&lt;/script&gt;'));
assert.ok(!html.includes('<script>bad()'));
assert.ok(html.includes('未成熟'));
assert.ok(!html.includes('NaN'));
""".replace("PATH",json.dumps(str(path)))
    result = subprocess.run([node,"-e",body],capture_output=True,text=True,encoding="utf-8",timeout=10)
    assert result.returncode == 0,result.stdout+result.stderr


def test_global_defaults_latest_and_preserves_history_mode_on_date_change():
    node = shutil.which("node")
    if not node:
        pytest.skip("node unavailable")
    path = Path(__file__).resolve().parents[1]/"server/static/js/research-tools.js"
    body = r'''
const assert=require('node:assert/strict');
global.setTimeout=()=>1;global.clearTimeout=()=>{};
const tools=require(PATH), calls=[], container={dataset:{},innerHTML:''};
const request=async url=>{
 calls.push(url);const q=new URL('http://unit.test'+url).searchParams;
 return {trade_date:q.get('date'),view_mode:q.get('mode'),status:'available',available_count:1,expected_count:41,
  known_at:'2026-11-21 16:00:00',rows:[{display_name:'test',availability:'missing',missing_reason:'<source failed>'}]};
};
(async()=>{
 await tools.load('global','2026-11-20',container,{request});
 assert.match(calls[0],/mode=latest/);assert.match(container.innerHTML,/当前观察/);
 assert.match(container.innerHTML,/&lt;source failed&gt;/);
 container.onchange({target:{closest:()=>({dataset:{rtControl:'mode'},value:'history'})}});
 await new Promise(resolve=>setImmediate(resolve));
 assert.match(calls.at(-1),/mode=history/);
 await tools.load('global','2026-11-19',container,{request});
 assert.match(calls.at(-1),/date=2026-11-19.*mode=history/);
 assert.match(container.innerHTML,/观察日期 2026-11-19/);
})().catch(error=>{console.error(error);process.exitCode=1;});
'''.replace("PATH",json.dumps(str(path)))
    result=subprocess.run([node,"-e",body],capture_output=True,text=True,encoding="utf-8",timeout=10)
    assert result.returncode == 0,result.stdout+result.stderr


def test_breadth_heatmap_defaults_ma30_and_renders_grouped_matrix():
    node = shutil.which("node")
    if not node:
        pytest.skip("node unavailable")
    path = Path(__file__).resolve().parents[1]/"server/static/js/research-tools.js"
    body = r'''
const assert=require('node:assert/strict');
const tools=require(PATH), calls=[], container={dataset:{},innerHTML:''};
const request=async url=>{
 calls.push(url);
 return {
  trade_date:'2026-11-20',status:'available',period:30,days:2,
  sample_count:100,above_count:40,breadth_pct:40,average_breadth:45,total_heat:90,
  known_at:'2026-11-20 16:00:00',membership_captured_at:'2026-11-20T16:00:00',membership_hash:'a'.repeat(64),
  groups:[{name:'科技与自主可控',industries:[{industry_code:'I1',industry_name:'电子',short_name:'电子'}]},
          {name:'周期品',industries:[{industry_code:'I2',industry_name:'煤炭',short_name:'煤炭'}]}],
  columns:[{industry_code:'I1',industry_name:'电子',short_name:'电子',group:'科技与自主可控',member_count:50},
           {industry_code:'I2',industry_name:'煤炭',short_name:'煤炭',group:'周期品',member_count:50}],
  matrix:[
   {trade_date:'2026-11-20',average_breadth:45,total_heat:90,sample_count:100,above_count:40,breadth_pct:40,values:[80,10],counts:[[40,50],[5,50]]},
   {trade_date:'2026-11-19',average_breadth:null,total_heat:null,sample_count:0,above_count:0,breadth_pct:null,values:[null,null],counts:[[0,0],[0,0]]}
  ],
  rows:[],method:'m',reconstruction_basis:'r'
 };
};
(async()=>{
 await tools.load('breadth','2026-11-20',container,{request});
 assert.match(calls[0],/period=30/);
 assert.match(calls[0],/days=25/);
 assert.ok(container.innerHTML.includes('科技与自主可控'));
 assert.ok(container.innerHTML.includes('周期品'));
 assert.ok(container.innerHTML.includes('总热度'));
 assert.ok(container.innerHTML.includes('2026/11/20'));
 assert.ok(container.innerHTML.includes('background:rgb('));
 assert.ok(container.innerHTML.includes('—'));
 assert.ok(!container.innerHTML.includes('NaN'));
})().catch(error=>{console.error(error);process.exitCode=1;});
'''.replace("PATH",json.dumps(str(path)))
    result=subprocess.run([node,"-e",body],capture_output=True,text=True,encoding="utf-8",timeout=10)
    assert result.returncode == 0,result.stdout+result.stderr


def test_intraday_today_resolves_to_previous_closed_session_and_ui_accepts_it(database, monkeypatch):
    engine, days = database
    intraday_day = "2026-11-19"
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO si_trade_calendar VALUES (:day,1)"), {"day": intraday_day})
        conn.execute(text("INSERT INTO st_a_list_info VALUES (:day,:code,:seat,:buy,0,:reason)"), [
            {"day": DAY, "code": "000001", "seat": "公开营业部", "buy": 50, "reason": "涨幅榜"},
        ])
        quote(conn, "000001", DAY, 100)

    class _FakeDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            base = datetime(2026, 11, 19, 11, 0, tzinfo=tools.SHANGHAI)
            return base.astimezone(tz) if tz is not None else base.replace(tzinfo=None)

    monkeypatch.setattr(tools, "datetime", _FakeDateTime)
    result = tools.build_seat_observation(intraday_day)
    assert result["status"] == "available"
    assert result["trade_date"] == DAY
    assert result["requested_date"] == intraday_day

    node = shutil.which("node")
    if node:
        path = Path(__file__).resolve().parents[1] / "server/static/js/research-tools.js"
        body = r'''
const assert=require('node:assert/strict');
const tools=require(PATH), container={dataset:{},innerHTML:''};
const request=async()=>({trade_date:'2026-11-18',requested_date:'2026-11-19',status:'available',
 known_at:'2026-11-19 11:00:00',selected_seat:'S',seats:[{seat:'S',buy_amount:1}],
 security_count:1,buy_amount:1,sell_amount:0,mature_count:0,positive_ratio_pct:null,
 mean_change_pct:null,median_change_pct:null,distribution:[],co_disclosures:[],rows:[]});
(async()=>{
 await tools.load('seats','2026-11-19',container,{request});
 assert.match(container.innerHTML,/观察日期 2026-11-18/);
 assert.ok(!container.innerHTML.includes('rt-error'));
})().catch(error=>{console.error(error);process.exitCode=1;});
'''.replace("PATH", json.dumps(str(path)))
        proc = subprocess.run([node, "-e", body], capture_output=True, text=True, encoding="utf-8", timeout=10)
        assert proc.returncode == 0, proc.stdout + proc.stderr


def test_research_daily_kline_persists_in_formal_store_and_invalidates_on_fingerprint_change(monkeypatch):
    engine = create_engine("sqlite://")
    privileged_migrate_formal_analysis_schema(engine)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE sm_stock_kline (id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "stock_code TEXT,short_name TEXT,trade_date TEXT,close REAL,high REAL,amount REAL,"
            "data_source TEXT,quality_status TEXT,permission_status TEXT,k_type INT,adjust_type INT,etl_sync_at TEXT)"
        )
        conn.execute(
            text(
                "INSERT INTO sm_stock_kline (stock_code,short_name,trade_date,close,high,amount,"
                "data_source,quality_status,permission_status,k_type,adjust_type,etl_sync_at) "
                "VALUES ('000001','平安银行','2026-11-18',10.0,11.0,1000,'qmt_datadir','VERIFIED','SUPPORTED',1,0,'2026-11-18 16:00:00')"
            )
        )
    monkeypatch.setattr(tools, "get_engine", lambda: engine)
    monkeypatch.setattr(tools, "get_kline_engine", lambda: engine)
    from server.api.routers import hot_data
    ram_cache: dict[str, object] = {}
    monkeypatch.setattr(hot_data, "_cache_get", lambda k, ttl_seconds=0: ram_cache.get(k))
    monkeypatch.setattr(hot_data, "_cache_set", lambda k, v: ram_cache.__setitem__(k, v))

    now = datetime(2026, 11, 19, 10, 0)
    kline_reads: list[str] = []

    def track(_conn, _cursor, sql, _params, _ctx, _many):
        if "FROM sm_stock_kline WHERE trade_date IN" in sql:
            kline_reads.append(sql)

    event.listen(engine, "before_cursor_execute", track)

    # First call populates FormalAnalysisStore + RAM cache.
    first = tools._load_research_daily_kline(["2026-11-18"], now, tools.monotonic() + 30, use_cache=True, stage_prefix="test")
    assert first["2026-11-18"]["000001"] == ["平安银行", 11.0, 10.0, 1000.0]
    assert len(kline_reads) == 1

    # Simulate process restart (RAM cache cleared): FormalAnalysisStore serves the day with zero kline row reads.
    ram_cache.clear()
    second = tools._load_research_daily_kline(["2026-11-18"], now, tools.monotonic() + 30, use_cache=True, stage_prefix="test")
    assert second["2026-11-18"]["000001"] == ["平安银行", 11.0, 10.0, 1000.0]
    assert len(kline_reads) == 1

    # Insert a new row for the same day -> covering fingerprint changes -> automatic cache miss & reload.
    ram_cache.clear()
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO sm_stock_kline (stock_code,short_name,trade_date,close,high,amount,"
                "data_source,quality_status,permission_status,k_type,adjust_type,etl_sync_at) "
                "VALUES ('000002','万科A','2026-11-18',8.0,8.5,500,'qmt_datadir','VERIFIED','SUPPORTED',1,0,'2026-11-18 16:00:00')"
            )
        )
    third = tools._load_research_daily_kline(["2026-11-18"], now, tools.monotonic() + 30, use_cache=True, stage_prefix="test")
    assert set(third["2026-11-18"]) == {"000001", "000002"}
    assert len(kline_reads) == 2
    engine.dispose()


def test_capital_flow_daily_latest_date_uses_loose_index_scan_and_cache(monkeypatch):
    from server.api.routers import hot_data, screener

    seen_sql: list[str] = []
    monkeypatch.setattr(
        screener,
        "_engine_rows",
        lambda sql, params=None, context="": (seen_sql.append(sql), [{"value": "2026-12-03"}])[1],
    )
    assert screener._latest_date("sm_stock_capital_flow_daily", column="trade_date") == "2026-12-03"
    assert "GROUP BY `stock_code`" in seen_sql[-1]

    ram_cache: dict[str, object] = {}
    hd_sql: list[str] = []
    monkeypatch.setattr(hot_data, "_cache_get", lambda k, ttl_seconds=0: ram_cache.get(k))
    monkeypatch.setattr(hot_data, "_cache_set", lambda k, v: ram_cache.__setitem__(k, v))
    monkeypatch.setattr(
        hot_data,
        "_read_sql",
        lambda sql, params=None: (hd_sql.append(sql), [{"md": "2026-12-03"}])[1],
    )
    assert hot_data._latest_date_inline("sm_stock_capital_flow_daily", "trade_date") == "2026-12-03"
    assert hot_data._latest_date_inline("sm_stock_capital_flow_daily", "trade_date") == "2026-12-03"
    assert len(hd_sql) == 1
    assert "GROUP BY `stock_code`" in hd_sql[0]


def test_post_close_capital_flow_prefers_indexed_minute_snapshot_and_avoids_redundant_daily_scans(monkeypatch):
    from server.api.routers import hot_data

    ram_cache: dict[str, object] = {}
    monkeypatch.setattr(hot_data, "_cache_get", lambda k, ttl_seconds=0: ram_cache.get(k))
    monkeypatch.setattr(hot_data, "_cache_set", lambda k, v: ram_cache.__setitem__(k, v))
    monkeypatch.setattr(hot_data, "_portfolio_market_mode", lambda: "post_close")
    monkeypatch.setattr(hot_data, "_portfolio_close_trade_date", lambda: "2026-12-04")
    monkeypatch.setattr(hot_data, "_latest_date", lambda table, col="trade_date": "2026-12-02")

    min_calls: list[str] = []
    monkeypatch.setattr(
        hot_data,
        "_capital_flow_intraday_min_rows",
        lambda td, sort, top, stock_code="": (
            min_calls.append(td),
            ([{"stock_code": "000001", "main_net_inflow": 123.0}], "2026-12-04 15:00:00"),
        )[1],
    )
    res1 = hot_data.capital_flow(trade_date="2026-12-04", sort="desc", top=50, stock_code="")
    res2 = hot_data.capital_flow(trade_date="2026-12-04", sort="desc", top=50, stock_code="")
    assert res1["date"] == "2026-12-04"
    assert res1["source"] == "intraday_flow_min"
    assert res2 == res1
    assert len(min_calls) == 1

    # When minute snapshot is empty, daily fallback skips empty target scan + _fallback_date + _capital_flow_daily_time.
    ram_cache.clear()
    monkeypatch.setattr(hot_data, "_capital_flow_intraday_min_rows", lambda *a, **kw: ([], ""))
    monkeypatch.setattr(hot_data, "_fallback_date", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not call _fallback_date")))
    monkeypatch.setattr(hot_data, "_capital_flow_daily_time", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not call _capital_flow_daily_time")))
    seen_daily_dates: list[str] = []

    def fake_read_sql(sql, params=None):
        if "FROM sm_stock_capital_flow_daily" in sql:
            seen_daily_dates.append(str((params or {}).get("d")))
            return [{"stock_code": "000001", "trade_date": "2026-12-02", "main_net_inflow": 50.0, "etl_sync_at": "2026-12-02 18:01:00"}]
        return []

    monkeypatch.setattr(hot_data, "_read_sql", fake_read_sql)
    res3 = hot_data.capital_flow(trade_date="2026-12-04", sort="desc", top=50, stock_code="")
    assert res3["date"] == "2026-12-02"
    assert res3["fallback"] is True
    assert res3["data_time"] == "2026-12-02 18:01:00"
    assert seen_daily_dates == ["2026-12-02"]


def _seed_qmt_membership_snapshot(conn, snapshot_date: str, members: list[dict], *, captured_at: str | None = None):
    from integrations.bigqmt.reference import PROVIDER_ID
    from server.engine.strategy_industry_history import _canonical_qmt_industry_hash

    ts = captured_at or f"{snapshot_date} 16:00:00"
    digest = _canonical_qmt_industry_hash(members)
    industries = {row["industry_code"] for row in members}
    conn.execute(
        text(
            "INSERT INTO qmt_membership_snapshot_run "
            "(snapshot_date, source, quality_status, capture_mode, industry_count, industry_relation_count, industry_hash, captured_at) "
            "VALUES (:d, :src, 'QMT_VALIDATED', 'qmt_close_full_refresh', :icnt, :rcnt, :h, :ts)"
        ),
        {"d": snapshot_date, "src": PROVIDER_ID, "icnt": len(industries), "rcnt": len(members), "h": digest, "ts": ts},
    )
    for row in members:
        conn.execute(
            text(
                "INSERT INTO qmt_industry_member_snapshot "
                "(snapshot_date, source, industry_code, industry_name, industry_type, stock_code, short_name, quality_status, captured_at) "
                "VALUES (:d, :src, :ic, :inm, :it, :sc, :sn, 'QMT_VALIDATED', :ts)"
            ),
            {
                "d": snapshot_date,
                "src": PROVIDER_ID,
                "ic": row["industry_code"],
                "inm": row["industry_name"],
                "it": row["industry_type"],
                "sc": row["stock_code"],
                "sn": row["short_name"],
                "ts": ts,
            },
        )
    return digest


def test_membership_carries_forward_verified_prior_session_without_future_leakage(monkeypatch):
    engine = create_engine("sqlite://")
    days = []
    cursor = date.fromisoformat("2026-12-31")
    while len(days) < 35:
        if cursor.weekday() < 5:
            days.append(cursor.isoformat())
        cursor -= timedelta(days=1)
    days.reverse()
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE si_trade_calendar (trade_date TEXT,trade_status INT)")
        conn.exec_driver_sql("CREATE TABLE qmt_history_coverage_manifest (trade_date TEXT,dataset TEXT,status TEXT,strategy_eligible INT,captured_at TEXT,manifest_hash TEXT)")
        conn.exec_driver_sql("CREATE TABLE sm_stock_kline (stock_code TEXT,short_name TEXT,trade_date TEXT,close REAL,high REAL,amount REAL,data_source TEXT,quality_status TEXT,permission_status TEXT,k_type INT,adjust_type INT,etl_sync_at TEXT)")
        conn.exec_driver_sql(
            "CREATE TABLE qmt_membership_snapshot_run ("
            "snapshot_date TEXT, source TEXT, quality_status TEXT, capture_mode TEXT, "
            "industry_count INT, industry_relation_count INT, industry_hash TEXT, captured_at TEXT)"
        )
        conn.exec_driver_sql(
            "CREATE TABLE qmt_industry_member_snapshot ("
            "snapshot_date TEXT, source TEXT, industry_code TEXT, industry_name TEXT, "
            "industry_type TEXT, stock_code TEXT, short_name TEXT, quality_status TEXT, captured_at TEXT)"
        )
        conn.execute(text("INSERT INTO si_trade_calendar VALUES (:day,1)"), [{"day": d} for d in days])
        # Reproduce 2026-12-31 production gap: 12-30 verified snapshot exists, 12-31 missing.
        # Also insert a later 2027-01-04 snapshot to prove no future leakage for 12-31 or 12-29.
        prev_day = days[-2]
        target_day = days[-1]
        earlier_day = days[-4]
        _seed_qmt_membership_snapshot(
            conn,
            earlier_day,
            [{"industry_code": "I1", "industry_name": "电子", "industry_type": "L1", "stock_code": "000001", "short_name": "平安银行"}],
        )
        prev_hash = _seed_qmt_membership_snapshot(
            conn,
            prev_day,
            [
                {"industry_code": "I1", "industry_name": "电子", "industry_type": "L1", "stock_code": "000001", "short_name": "平安银行"},
                {"industry_code": "I2", "industry_name": "银行", "industry_type": "L1", "stock_code": "000002", "short_name": "万科A"},
            ],
        )
        _seed_qmt_membership_snapshot(
            conn,
            "2027-01-04",
            [{"industry_code": "I9", "industry_name": "煤炭", "industry_type": "L1", "stock_code": "000001", "short_name": "平安银行"}],
        )
        for d in days[-30:]:
            quote(conn, "000001", d, 120 if d == target_day else 100)
            quote(conn, "000002", d, 100)

    monkeypatch.setattr(tools, "get_engine", lambda: engine)
    monkeypatch.setattr(tools, "get_kline_engine", lambda: engine)

    # Case 1: target_day (2026-12-31) carries forward immediately preceding open session (2026-12-30).
    result = tools.build_industry_breadth(target_day, period=30, days=1)
    assert result["trade_date"] == target_day
    assert result["membership_snapshot_date"] == prev_day
    assert result["membership_fallback_reason"] == "QMT_VALIDATED_PREVIOUS_OPEN_SESSION"
    assert result["membership_hash"] == prev_hash
    assert result["sample_count"] == 2 and result["above_count"] == 1
    assert f"沿用{prev_day}已核验QMT一级行业快照" in result["reconstruction_basis"]

    # Case 2: multi-day gap (days[-3] has neither days[-3] nor days[-4] if querying days[-2] wait -> test days[-3] missing while days[-4] exists, and test days[-2]+1 vs gap).
    # Create a 2-session gap by checking a day 2 open sessions after earlier_day where prior session is absent.
    gap_day = days[-3]
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM qmt_membership_snapshot_run WHERE snapshot_date = :d"), {"d": prev_day})
        conn.execute(text("DELETE FROM qmt_industry_member_snapshot WHERE snapshot_date = :d"), {"d": prev_day})
    # Now both target_day (days[-1]) and prev_day (days[-2]) and gap_day (days[-3]) lack snapshots;
    # only earlier_day (days[-4]) and future 2027-01-04 exist.
    run_gap, members_gap = tools._membership(target_day, tools.monotonic() + 30)
    assert run_gap["trade_date"] == earlier_day
    assert run_gap["fallback_reason"] == "RETROSPECTIVE_RESEARCH_LAST_KNOWN_QMT_SNAPSHOT"
    assert [m["industry_name"] for m in members_gap] == ["电子"]
    engine.dispose()


def test_research_tools_ui_renders_carry_forward_and_actionable_error():
    node = shutil.which("node")
    if not node:
        pytest.skip("node unavailable")
    path = Path(__file__).resolve().parents[1] / "server/static/js/research-tools.js"
    body = r'''
const assert=require('node:assert/strict');
const tools=require(PATH), container={dataset:{},innerHTML:''};
const okHtml=tools.render('breadth',{
 trade_date:'2026-12-31',status:'available',period:30,days:1,
 sample_count:100,above_count:40,breadth_pct:40,average_breadth:45,total_heat:90,
 membership_snapshot_date:'2026-12-30',membership_captured_at:'2026-12-30T19:50:45',membership_hash:'a'.repeat(64),
 groups:[{name:'科技与自主可控',industries:[{industry_code:'I1',industry_name:'电子',short_name:'电子'}]}],
 columns:[{industry_code:'I1',industry_name:'电子',short_name:'电子',group:'科技与自主可控',member_count:50}],
 matrix:[{trade_date:'2026-12-31',average_breadth:45,total_heat:90,sample_count:100,above_count:40,breadth_pct:40,values:[80],counts:[[40,50]]}],
 rows:[],method:'m',reconstruction_basis:'r'
});
assert.ok(okHtml.includes('沿用 2026-12-30 已核验QMT快照'));
(async()=>{
 await tools.load('breadth','2026-12-31',container,{request:async()=>{throw new Error('build_industry_breadth: 测试异常');}});
 assert.ok(!container.innerHTML.includes('build_industry_breadth:'));
 assert.ok(container.innerHTML.includes('测试异常'));
 assert.ok(container.innerHTML.includes('data-rt-refresh'));
 assert.ok(container.innerHTML.includes('重新加载'));
})().catch(error=>{console.error(error);process.exitCode=1;});
'''.replace("PATH", json.dumps(str(path)))
    result = subprocess.run([node, "-e", body], capture_output=True, text=True, encoding="utf-8", timeout=10)
    assert result.returncode == 0, result.stdout + result.stderr
