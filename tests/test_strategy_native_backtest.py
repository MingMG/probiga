from copy import deepcopy
from datetime import datetime

import pandas as pd
import pytest
from sqlalchemy import create_engine,text

from server.engine import strategy_native_backtest as native
from server.engine.strategy_native_replay import replay_native
from server.engine.shadow_trial_policy import SHADOW_EXECUTION_POLICY
from server.api.strategy_performance import _research,rank_results


def test_inventory_changes_only_after_daily_publication(monkeypatch):
    from server.engine import autonomous_strategy_research as research

    day = '2026-11-27'
    monkeypatch.setattr(research, '_historical_inventory', lambda *_: ([day], {}))
    engine = create_engine('sqlite://')
    with engine.begin() as connection:
        for ddl in (
            'qmt_membership_snapshot_run(snapshot_date,industry_hash,captured_at,quality_status,source)',
            'qmt_industry_member_snapshot(stock_code,snapshot_date,source)',
            'st_pit_source_coverage(coverage_id,known_at,fact_kind,coverage_status,stock_code,source)',
            'qmt_datadir_import_partition(dataset,status,trade_date,run_id,content_sha256,finished_at)',
        ):
            connection.execute(text('CREATE TABLE ' + ddl))
        monkeypatch.setattr(native, 'now_shanghai', lambda: datetime(2026, 11, 27, 23, 51, 20))
        prior = native._inventory(connection, day)
        connection.execute(text("""INSERT INTO qmt_datadir_import_partition VALUES
            ('stock_daily','COMPLETE','2026-11-27','qdd_20261128','digest','2026-11-28 00:28:31')"""))
        assert native._inventory(connection, day) == prior
        monkeypatch.setattr(native, 'now_shanghai', lambda: datetime(2026, 11, 28, 0, 29))
        after = native._inventory(connection, day)
        assert prior[:2] == after[:2] and prior[2] != after[2]
        assert native._inventory(connection, day) == after


def fixture():
    days=[str(d.date()) for d in pd.bdate_range('2026-07-01',periods=30)]
    bars=[{'stock_code':'000001','trade_date':d,'open':10.,'close':10.,'pre_close':10.,
           'high':10.1,'low':9.9,'amount':1e8,'volume':1e7} for d in days]
    strategy={'strategy_key':'native','current_version':'v1','version_hash':'a'*64,
        'source_kind':'immutable_manifest','parameters':{'max_holding_days':3,
        'shadow_execution_policy':deepcopy(SHADOW_EXECUTION_POLICY)}}
    signal={'stock_code':'000001','stock_name':'证券','industry':'银行','rank':1,
        'signal_known_at':days[20]+' 16:00:00','stop_loss':9.7,'initial_stop_pct':None}
    return days,bars,strategy,signal


def test_native_uses_frozen_one_percent_risk_t1_stop_and_real_fees():
    days,bars,strategy,signal=fixture()
    bars[21].update(open=9.9,close=9.9,low=9.6)
    bars[22].update(open=9.5,pre_close=9.9)
    report=replay_native(strategy,[signal],bars,days,evaluation_start=days[20],source_gaps=[])
    trade=report['trades'][0]
    assert trade['quantity']==200
    assert trade['entry_at']==days[21]+' 09:30:00' and trade['exit_at']==days[22]+' 09:30:00'
    assert trade['exit_reason']=='HARD_STOP' and trade['execution_contract']['signal_stop_price']==9.7
    assert trade['estimated_fee_cny']>0 and trade['net_pnl_cny']<200*(9.5-9.9)
    assert report['net_return_pct']<0 and report['real_order_authority'] is False


def test_native_missing_entry_close_blocks_buy_before_next_session():
    days, bars, strategy, signal = fixture()
    bars[21]["close"] = None
    late = dict(signal, signal_known_at=days[-1] + " 16:00:00")
    result = replay_native(strategy, [signal, late], bars, days, evaluation_start=days[20], source_gaps=[])
    assert not any(row["fills"] for row in result["ledger"])
    assert [(d["side"], d["status"]) for d in result["dispositions"]] == [
        ("BUY", "RIGHT_CENSORED"), ("BUY", "DATA_BLOCKED")
    ]


def test_native_exit_above_capacity_waits_without_fees():
    days, bars, strategy, signal = fixture()
    bars[21].update(low=9.6)
    bars[22].update(amount=199_999, volume=20_000)
    bars[23].update(amount=200_000, volume=20_000)
    result = replay_native(strategy, [signal], bars, days, evaluation_start=days[20], source_gaps=[])
    assert result['ledger'][2]['fills'] == []
    assert result['ledger'][2]['cash_cny'] == result['ledger'][1]['cash_cny']
    assert result['dispositions'][0]['side'] == 'SELL'
    assert result['dispositions'][0]['quantity'] == 200
    assert result['trades'][0]['exit_at'] == days[23] + ' 09:30:00'


def test_native_reserves_the_last_slot_before_daily_volume_and_same_open_exits():
    days, bars, strategy, signal = fixture()
    strategy['parameters']['shadow_execution_policy']['capacity_policy']['maximum_positions'] = 1
    strategy['parameters']['max_holding_days'] = 1
    picks = [signal, dict(signal, stock_code='000002', rank=2),
             dict(signal, stock_code='000002', signal_known_at=days[21] + ' 16:00:00')]
    data = bars + [dict(bar, stock_code='000002') for bar in bars]
    def replay():
        return replay_native(strategy, picks, data, days, evaluation_start=days[20], source_gaps=[])
    result = replay()
    assert [t['stock_code'] for t in result['trades']] == ['000001']
    assert result['ledger'][2]['fills'][0]['side'] == 'SELL'
    bars[21].update(amount=100_000, volume=10_000)
    result = replay()
    assert result['ledger'][1]['fills'] == []
    assert result['ledger'][1]['cash_cny'] == result['initial_cash_cny']
    assert result['trades'][0]['entry_at'] == days[22] + ' 09:30:00'
    assert next(d for d in result['dispositions'] if d['stock_code'] == '000001')['quantity'] == 200


@pytest.mark.parametrize("corrupt_fee", [False, True])
def test_persisted_replay_requires_cash_positions_and_every_fill_to_reconcile(tmp_path, corrupt_fee):
    from server.common.formal_analysis_store import FormalAnalysisStore
    from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
    from server.engine.native_research_dataset import PreparedDataset

    days, bars, strategy, signal = fixture()
    # Prior liquidity must admit the frozen order before the daily lock is observable.
    locked_buy = [dict(row, stock_code="000002") for row in bars[:22]]
    locked_buy[-1].update(open=11., close=11., low=11., high=11.)
    bars[21].update(low=9.6)
    bars[22].update(open=9., close=9., low=9., high=9.)
    raw = replay_native(strategy, [signal, {**signal, "stock_code": "000002"}], [*bars, *locked_buy],
                        days[:23], evaluation_start=days[20], source_gaps=[])
    assert raw["open_position_count"] == 1 and raw["trades"] == []
    assert raw["ledger"][1]["fills"][0]["fee_cny"] > 0
    if corrupt_fee:
        raw["ledger"][1]["fills"][0]["fee_cny"] += 1

    engine = create_engine("sqlite://")
    privileged_migrate_formal_analysis_schema(engine)
    store = FormalAnalysisStore(engine)
    dataset = PreparedDataset(tmp_path / "writer")
    state = {"run_id": "f" * 64, "cursor": 0, "completed_units": 0, "reports": {}, "bars": {},
             "proposals": [{"validation": {"status": "RUNNING"}}], "prepared_references": {}}
    tree = native._put(dataset, store, state, "replay-ledger:native", raw)
    for day in days[20:23]:
        state["bars"][day] = {"tree": native._put(dataset, store, state, "bar:" + day,
                                                  [bar for bar in bars if bar["trade_date"] == day])}
    state["pending_report"] = {"strategy_key": "native", "tree": tree,
        "validation": {"status": raw["status"], "evaluation_sessions": days[20:23],
                       "signal_counts": {days[20]: {"evaluated_stocks": 3, "signaled_stocks": 2}}}}
    assert "report" not in state["proposals"][0]["validation"]
    native._reconcile_report(state, PreparedDataset(tmp_path / "fresh-reader"), store)
    validation = state["proposals"][0]["validation"]
    assert validation["reconciliation"]["raw_evidence"] == tree
    if corrupt_fee:
        assert validation["status"] == "BLOCKED" and "report" not in validation
        assert {row["check"] for row in validation["reconciliation"]["differences"]} >= {"CASH", "NAV", "FILL_FEE"}
    else:
        report = validation["report"]
        assert validation["reconciliation"]["status"] == "PASSED"
        assert report["daily"][0]["evaluated_stocks"] == 3 and report["daily"][0]["signaled_stocks"] == 2
        assert report["daily"][1]["buy_fills"] == 1 and report["daily"][1]["fees_cny"] > 0
        assert report["one_price_unfilled"] == {"buy": 1, "sell": 1}


def test_missing_data_keeps_full_return_unknown_and_nav_gap_blocks_ranking():
    days,bars,strategy,signal=fixture()
    r=replay_native(strategy,[signal],bars,days,evaluation_start=days[20],source_gaps=[{'trade_date':days[0]}])
    assert r['status']=='PARTIAL' and r['net_return_pct'] is None
    assert r['verified_input_subset_return_pct']<0
    bars[23]['pre_close'] = 9.99
    missing=[r for r in bars if r['trade_date']!=days[22]]
    r=replay_native(strategy,[signal],missing,days,evaluation_start=days[20],source_gaps=[])
    assert r['status']=='BLOCKED' and r['verified_input_subset_return_pct'] is None
    assert any(d['trade_date'] == days[23] and '公司行动' in d['reason'] for d in r['dispositions'])


def test_native_cannot_use_late_reconstructed_scores_as_historical_signals(monkeypatch):
    from server.common import daily_delivery_control
    from server.common import analysis_pool_receipt
    def source(_c,_day,**kwargs):
        return {'published_at':'2026-11-21 21:00:00','score_snapshot':{}}
    monkeypatch.setattr(daily_delivery_control,'load_published_analysis_receipt',source)
    monkeypatch.setattr(analysis_pool_receipt,'read_score_snapshot_header',lambda *_a,**_k:{'decision_at':'2026-11-21 19:05:17'})
    monkeypatch.setattr(analysis_pool_receipt,'decode_score_snapshot',lambda *_a,**_k:pytest.fail('late scores must not be materialized'))
    from server.engine.native_original_prepare import prepare_original_day
    r=prepare_original_day(None,{'published':{'2026-11-20':'receipt'},'requested_at':'2026-11-22 09:00:00'},'2026-11-20')
    assert r['status']=='BLOCKED' and r['signals']=={}
    assert r['actual_decision_at']=='2026-11-21 19:05:17'


def test_native_audit_integrity_and_native_result_namespace():
    from server.engine.strategy_governance import _digest
    engine=create_engine('sqlite://')
    state={'schema':native.SCHEMA,'run_id':'run','proposals':[]}
    import json
    payload={'after':state}
    with engine.begin() as c:
        c.execute(text('CREATE TABLE st_strategy_governance_audit(audit_id INT,entity_type TEXT,entity_key TEXT,action TEXT,created_at TEXT,payload_json TEXT,audit_hash TEXT,after_json TEXT)'))
        c.execute(text('INSERT INTO st_strategy_governance_audit VALUES(1,:entity,\'run\',\'CHECKPOINT_00000001\',\'2026-11-22\',:payload,:hash,:after)'),
            {'entity':native.ENTITY,'payload':json.dumps(payload),'hash':_digest(payload),'after':json.dumps(state)})
        assert native.read_runs(c)==[state]
        c.execute(text("UPDATE st_strategy_governance_audit SET after_json='{}'"))
        with pytest.raises(ValueError,match='integrity'):native.read_runs(c)
    proposal={'name':'native','strategy_key':'native','version':'v1','rule_hash':'a'*64,
        'validation':{'status':'BLOCKED','sessions':['2026-11-20'],'reason':'缺少原始事件证据'}}
    r=_research({'run_id':'run'},proposal,native=True)
    assert r['result_id'].startswith('native:') and r['kind']=='NATIVE_SHADOW_RETROSPECTIVE'
    assert r['net_return_pct'] is None and rank_results([r])==[]


def test_driver_replays_partial_sources_without_fabricating_zero_profit(tmp_path):
    days,bars,strategy,signal=fixture()
    strategy['strategy_name']='native'
    from server.engine.native_research_dataset import PreparedDataset
    from server.engine.strategy_rule_replay import ACCOUNT
    state={'phase':'REPLAY','status':'RUNNING','run_id':'a'*64,'rule_hash':'hash',
        'sessions':days[20:],'input_sessions':days,'strategies':[strategy],
        'contract':'code','total_units':62,'completed_units':60,'cursor':0,'reports':{},
        'plans':{},'plan_summary':{day:{'status':'BLOCKED','reason':'历史身份不可得'} for day in days[20:]},
        'signal_parts':{},'bars':{},'execution_input_sessions':[],
        'account':ACCOUNT,'allocation_policy':'FIXED_SHADOW',
        'price_cutoff':'2026-11-22 05:59:24','requested_at':'2026-11-22 18:05:19',
        'proposals':[{'strategy_key':'native','version':'v1','rule_hash':'a'*64,'name':'native','validation':{}}]}
    native._report_one(state,PreparedDataset(tmp_path))
    native._report_one(state,PreparedDataset(tmp_path))
    validation=state['proposals'][0]['validation']
    assert state['phase']=='FINISHED' and state['status']=='BLOCKED' and state['completed_units']==62
    assert validation['available_feature_sessions']==0 and len(validation['source_gaps'])==10
    assert validation['report']['net_return_pct'] is None and validation['report']['nav']==[]


def test_historical_uncovered_finance_members_do_not_block_other_securities(monkeypatch):
    from types import SimpleNamespace
    from server.common import pit_facts
    from server.common import historical_announcement_read
    identity={str(i).zfill(6):{} for i in range(4755)}
    covered=set(sorted(identity)[4:])
    from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
    engine=create_engine('sqlite://');privileged_migrate_formal_analysis_schema(engine)
    from server.engine import strategy_price_backtest as price
    from server.engine import native_research_prepare as prepare
    monkeypatch.setattr(price,'_identity_rows',lambda *_:(identity,{'status':'VERIFIED','sha256':'a'*64}))
    monkeypatch.setattr(pit_facts,'load_latest_finance_atomic_batch_baseline',lambda *_a,**_k:{'as_of_date':'2026-08-03','members':dict.fromkeys(covered),'seal_coverage_id':'b'*64})
    monkeypatch.setattr(historical_announcement_read,'has_dated_announcement_candidate',lambda *_a,**_k:True)
    def cutoff(_engine,*,codes,**_kwargs):
        if not set(codes)<=covered:raise ValueError('finance atomic batch seal code scope differs')
        assert len(codes)==4751
        return {'status':'DATA_BLOCKED','reason':'公告窗口尚无完成记录'}
    monkeypatch.setattr(pit_facts,'resolve_common_fact_cutoff',cutoff)
    codes=sorted(covered)
    state={'requested_at':'2026-11-22 09:00:00','proposals':[]}
    connection=SimpleNamespace(engine=engine)
    plan=prepare.plan_v3_day(connection,state,'2026-08-03')
    assert len(plan['eligible'])==4751
    result=prepare.prepare_selection(connection,state,None,plan)
    assert result['reason']=='公告窗口尚无完成记录'


def test_entry_scope_filters_stock_features_without_removing_market_bars(monkeypatch):
    from server.trading_v3 import daily_features
    days=[d.date() for d in pd.bdate_range('2026-04-01',periods=70)]
    frame=pd.DataFrame([{'stock_code':code,'trade_date':d} for code in ['000001','000002'] for d in days])
    frame.attrs['qmt_daily_input_window']={'sessions':[str(d) for d in days]}
    class ReachedScope(Exception):pass
    def industries(_engine,codes,**_kwargs):
        assert codes==['000001'] and len(frame)==140
        raise ReachedScope()
    monkeypatch.setattr(daily_features,'_load_industries',industries)
    with pytest.raises(ReachedScope):
        daily_features.build_daily_feature_universe(None,as_of=days[-1],dates=days,frame=frame,entry_scope_codes=['000001'])


@pytest.mark.parametrize('reason',[
    'QMT_ANNOUNCEMENT_LIVE_BATCH_REPLY_FAILED:batch-payload:3000',
    'PIT_COMMON_CUTOFF_SCHEMA_UNAVAILABLE:QMT_ANNOUNCEMENT_LIVE_BATCH_REPLY_FAILED:common-cutoff-coverage:80:size:400',
    'PIT_QMT_EVENT_BATCH_UNAVAILABLE:FormalAnalysisArtifactIntegrityError',
])
def test_observed_reply_failures_are_not_completed_no_data_dates(reason):
    with pytest.raises(RuntimeError,match='历史事实读取失败'):native._assert_read_succeeded(reason)
    native._assert_read_succeeded('QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND')


def test_job_deadline_cannot_be_swallowed_by_source_exception_handlers():
    with pytest.raises(native.NativeStepDeadline):
        try:raise native.NativeStepDeadline('bounded job deadline')
        except Exception:pytest.fail('source error wrapper swallowed the deadline')


@pytest.mark.parametrize('stale_connection',[False,True])
def test_failure_lock_recovers_after_connection_invalidation_without_stealing(stale_connection):
    from itertools import count
    from sqlalchemy import event
    from sqlalchemy.pool import QueuePool
    engine=create_engine('sqlite://',poolclass=QueuePool)
    sessions,owners={},{}
    sequence=count(1)
    @event.listens_for(engine,'connect')
    def functions(dbapi,_record):
        session=next(sequence);sessions[id(dbapi)]=session
        def acquire(name,_timeout):
            if name in owners and owners[name]!=session:return 0
            owners[name]=session;return 1
        dbapi.create_function('CONNECTION_ID',0,lambda:session)
        dbapi.create_function('IS_USED_LOCK',1,lambda name:owners.get(name))
        dbapi.create_function('GET_LOCK',2,acquire)
    @event.listens_for(engine,'close')
    def release(dbapi,_record):
        session=sessions.pop(id(dbapi))
        for name in list(owners):
            if owners[name]==session:del owners[name]
    try:
        with engine.connect() as first,engine.connect() as second:
            native._restore_failure_lock(first)
            old=first.execute(text('SELECT CONNECTION_ID()')).scalar()
            if stale_connection:
                # The server can close a socket before SQLAlchemy knows it is dead.
                first.connection.driver_connection.close()
            else:
                first.invalidate();first.rollback()
            native._restore_failure_lock(first)
            assert first.execute(text('SELECT CONNECTION_ID()')).scalar()!=old
            with pytest.raises(RuntimeError,match='互斥锁'):native._restore_failure_lock(second)
            assert first.execute(text('SELECT IS_USED_LOCK(:name)=CONNECTION_ID()'),{'name':native.LOCK}).scalar()==1
    finally:engine.dispose()


def test_native_journal_reads_latest_heads_without_sorting_historical_bodies():
    import json
    from sqlalchemy import event
    from server.engine.strategy_governance import _digest
    engine=create_engine('sqlite://')
    with engine.begin() as c:
        c.execute(text('CREATE TABLE st_strategy_governance_audit(audit_id INT,entity_type TEXT,entity_key TEXT,action TEXT,created_at TEXT,payload_json TEXT,audit_hash TEXT,after_json TEXT)'))
        for number,stamp in [(1,'2026-11-20'),(2,'2026-11-21'),(3,'2026-11-21')]:
            state={'schema':native.SCHEMA,'run_id':'run','checkpoint_sequence':number,'proposals':[]}
            payload={'after':state}
            c.execute(text('INSERT INTO st_strategy_governance_audit VALUES(:n,:entity,\'run\',:action,:stamp,:payload,:hash,:after)'),
                {'n':number,'entity':native.ENTITY,'action':f'CHECKPOINT_{number:08d}',
                 'stamp':stamp,'payload':json.dumps(payload),'hash':_digest(payload),'after':json.dumps(state)})
    def cold_history(_c,_cur,sql,params,_ctx,_many):
        if 'MAX(action)' in sql:
            from sqlalchemy.exc import OperationalError
            raise OperationalError(sql,params,Exception(3024,'observed native journal history deadline'))
        if 'payload_json' in sql:
            assert 'audit_id=' in sql and 'ORDER BY' not in sql, 'read only the verified journal head body'
    event.listen(engine,'before_cursor_execute',cold_history)
    with engine.connect() as c:
        assert native.read_runs(c)[0]['checkpoint_sequence']==3
        assert native.read_runs(c,run_id='run')[0]['checkpoint_sequence']==3
        assert native.read_runs(c,run_id='absent')==[]
    engine.dispose()


def test_run_directory_seeks_latest_heads_within_the_old_aggregate_work_budget():
    import json
    from sqlalchemy.exc import OperationalError
    from server.engine.strategy_governance import _digest
    engine=create_engine('sqlite://')
    with engine.begin() as c:
        c.execute(text('CREATE TABLE st_strategy_governance_audit(audit_id INT PRIMARY KEY,entity_type TEXT,entity_key TEXT,action TEXT,created_at TEXT,payload_json TEXT,audit_hash TEXT,after_json TEXT)'))
        c.execute(text('CREATE INDEX idx_strategy_governance_audit_entity ON st_strategy_governance_audit(entity_type,entity_key,created_at)'))
        rows=[]
        for run in range(80):
            for checkpoint in range(100):
                state={'schema':native.SCHEMA,'run_id':f'{run:064x}','checkpoint_sequence':checkpoint,'proposals':[]}
                payload={'after':state}
                rows.append({'id':len(rows),'entity':native.ENTITY,'key':state['run_id'],
                    'action':f'CHECKPOINT_{checkpoint:08d}','stamp':f'2026-11-22 00:{checkpoint//60:02d}:{checkpoint%60:02d}',
                    'payload':json.dumps(payload),'hash':_digest(payload),'after':json.dumps(state)})
        c.execute(text('INSERT INTO st_strategy_governance_audit VALUES(:id,:entity,:key,:action,:stamp,:payload,:hash,:after)'),rows)
    old="SELECT entity_key,MAX(created_at) AS latest_at FROM st_strategy_governance_audit WHERE entity_type='NATIVE_REPLAY' GROUP BY entity_type,entity_key ORDER BY latest_at DESC,entity_key DESC LIMIT 8"
    with engine.connect() as c:
        db=c.connection.driver_connection
        count=[0]
        def count_steps():count[0]+=1;return 0
        db.set_progress_handler(count_steps,1)
        expected=c.execute(text(old)).mappings().all()
        old_steps=count[0]
        count[0]=0
        result=native.read_runs(c)
        new_steps=count[0]
        db.set_progress_handler(None,0)
        assert [r['run_id'] for r in result]==[r['entity_key'] for r in expected]
        assert all(r['checkpoint_sequence']==99 for r in result)
        assert new_steps<old_steps*0.75
        budget=int(old_steps*0.75)
        def exhausted():count[0]+=1;return int(count[0]>budget)
        db.set_progress_handler(exhausted,1);count[0]=0
        with pytest.raises(OperationalError,match='interrupted'):c.execute(text(old)).all()
        count[0]=0
        assert len(native.read_runs(c))==8
        db.set_progress_handler(None,0)
    engine.dispose()


def test_original_signals_evaluate_only_historical_scored_identified_securities(monkeypatch):
    from tests.test_native_shadow_trials import _strategy,_analysis_row
    from server.engine.native_research_math import evaluate_manifest_signals
    from server.common import versioned_strategy_config
    strategy=_strategy()
    row=_analysis_row()
    row['model_version']=strategy['evaluator_config']['model_version']
    missing={**row,'stock_code':'000002',strategy['evaluator_config']['score_field']:None}
    no_identity={**row,'stock_code':'000003'}
    prepared={'scored_rows':[row,missing,no_identity],'market':{'market_state':'trend_bullish'},
        'identities':{row['stock_code']:{'short_name':'历史名称','industry_name':'银行'}},
        'identity':{'status':'VERIFIED'},'source_run_uid':'old-receipt','source_sha256':'b'*64,
        'signal_clock':'2026-08-21 18:05:00'}
    monkeypatch.setattr(versioned_strategy_config,'load_stock_manifest',lambda:pytest.fail('pure original math read live rules'))
    result=evaluate_manifest_signals(prepared,[strategy],day='2026-08-21')
    key=strategy['strategy_key']
    assert result['evaluation_security_sets'][key]==[row['stock_code']]
    assert result['missing_feature_stocks'][key]==2
    assert result['signals'][key][0]['industry']=='银行'
    assert result['signals'][key][0]['signal_known_at']==prepared['signal_clock']


def test_opening_replay_binds_last_completed_batch_before_open():
    from server.engine.native_opening_research import select_before_open
    days = ['2026-11-24', '2026-11-25']
    decision = '2026-11-25 08:09:51'
    def publication(id_, uid, at, finished):
        return dict(id=id_, trade_date=days[0], output_dataset_id=uid, decision_at=decision,
                    published_at=at, finished_at=finished)
    valid = publication(3, 'premarket', '2026-11-25 08:49:24', '2026-11-25 08:49:25')
    late = publication(4, 'afternoon', '2026-11-25 15:14:56', '2026-11-25 15:14:57')
    unfinished = publication(5, 'unfinished', '2026-11-25 09:29:59', '2026-11-25 09:30:00')
    earlier = publication(2, 'earlier', '2026-11-25 08:15:00', '2026-11-25 08:15:01')
    assert select_before_open(days, [late, earlier, unfinished, valid]) == {days[0]: 'premarket'}
    assert select_before_open(days[:1], [valid]) == {}


def test_opening_research_is_an_independent_simulation_version():
    from server.engine.native_opening_research import OPENING_STRATEGIES, is_opening, opening_strategy
    from server.engine.strategy_native_control import _experiment_strategies
    from server.engine import strategy_native_backtest as native
    bases = [
        {'strategy_key': key, 'strategy_name': name.replace('（开盘模拟）', ''), 'source_kind': 'immutable_manifest',
         'current_version': f'stock_strategy_v2.4.0:{key}', 'evaluator_type': 'manifest_score_adapter',
         'version_hash': f'original-{key}', 'parameters': {}, 'evaluator_config': {
             'score_field': score_field, 'model_version': 'ai-rec-v3-ext-v3'}}
        for key, score_field, name in OPENING_STRATEGIES
    ]
    seen_hashes = set()
    for base in bases:
        simulation = opening_strategy(bases, base['strategy_key'])
        assert is_opening([simulation]) and not is_opening([base])
        assert simulation['version_hash'] != base['version_hash']
        assert simulation['version_hash'] not in seen_hashes
        seen_hashes.add(simulation['version_hash'])
        assert simulation['current_version'] == base['current_version'] + ':tactical-v4-open-v1'
        assert simulation['evaluator_config']['model_version'] == 'ai-rec-v3-tactical-v4'
        assert base['evaluator_config']['model_version'] == 'ai-rec-v3-ext-v3'
    # Default call remains backward-compatible for short_term.
    assert opening_strategy(bases)['strategy_key'] == 'short_term'
    # Control-plane resolution preserves each strategy's exact opening identity.
    old_strategies = native._strategies
    try:
        native._strategies = lambda _c: bases
        for base in bases:
            sim = opening_strategy(bases, base['strategy_key'])
            resolved = _experiment_strategies(None, {'strategies': [sim]})
            assert resolved == [sim]
    finally:
        native._strategies = old_strategies


def test_opening_replay_uses_published_clock_and_bound_market(monkeypatch):
    from server.common import analysis_pool_receipt, daily_delivery_control
    from server.engine import native_original_prepare, strategy_center
    from server.engine.native_opening_research import OPENING_POLICY
    day, next_day = '2026-11-24', '2026-11-25'
    decision, published = next_day+'T08:09:51', next_day+'T08:49:24'
    conf = {'publication_policy':OPENING_POLICY, 'market_state_config_hash':'frozen',
            'score_field':'short_term_score', 'model_version':'ai-rec-v3-tactical-v4'}
    row = {'stock_code':'000001','short_term_score':71,'model_version':conf['model_version']}
    state = {'strategies':[{'source_kind':'immutable_manifest','evaluator_config':conf}],
             'calendar':[day,next_day], 'published':{day:'before-open'}, 'requested_at':'2026-11-28 12:00:00'}
    def publication(c, target, *, run_uid, decision_at):
        assert run_uid == 'before-open' and str(decision_at) == next_day+' 09:29:59.999999'
        return {'score_snapshot':{}, 'published_at':published, 'score_snapshot_sha256':'original'}
    monkeypatch.setattr(daily_delivery_control, 'load_published_analysis_receipt', publication)
    monkeypatch.setattr(analysis_pool_receipt,'read_score_snapshot_header',lambda *a,**kw:{'decision_at':decision})
    monkeypatch.setattr(analysis_pool_receipt,'decode_score_snapshot',lambda *a,**kw:{
        'fixed_market_context':{'market_state_config_hash':'frozen'}, 'scored_rows':[row]})
    monkeypatch.setattr(strategy_center,'_fixed_market_snapshot',lambda *a:{'market_state':'high_range'})
    monkeypatch.setattr(native_original_prepare,'_identity_rows',lambda *a:(
        {'000001':{'industry_name':'银行'}}, {'status':'VERIFIED','captured_at':day+' 16:00:00'}))
    result = native_original_prepare.prepare_original_day(None,state,day)
    assert result['status']=='COMPLETE' and result['signal_clock']==next_day+' 08:49:24'
    row['model_version']='ai-rec-v3-ext-v3'
    assert native_original_prepare.prepare_original_day(None,state,day)['status']=='BLOCKED'


def test_manifest_plan_arms_prepare_budget_and_yields_after_one_published_day(tmp_path, monkeypatch):
    from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
    from server.engine import native_original_prepare, native_research_dataset

    engine = create_engine('sqlite://')
    privileged_migrate_formal_analysis_schema(engine)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE st_job_v2 (job_type TEXT, status TEXT, result_ref TEXT)"))
    Dataset = native_research_dataset.PreparedDataset
    monkeypatch.setattr(native_research_dataset, 'PreparedDataset', lambda *a, **kw: Dataset(tmp_path / 'ds'))
    monkeypatch.setattr(native, '_begin_unit', lambda *a, **kw: None)
    saved = []
    monkeypatch.setattr(native, '_save', lambda c, s, o, **kw: saved.append((s['cursor'], dict(s['plan_summary']))))
    prepared = []

    def fake_prepare(conn, state, day):
        prepared.append(day)
        if not state['published'].get(day):
            return {'status': 'BLOCKED', 'reason': '缺少完整冻结评分及市场上下文批次', 'signals': {}}
        return {'status': 'COMPLETE', 'source_sha256': 's' * 64, 'source_run_uid': 'r' * 32,
                'identities': {}, 'identity': {'status': 'VERIFIED'}, 'fixed_market_context': {}}

    monkeypatch.setattr(native_original_prepare, 'prepare_original_day', fake_prepare)
    budgets = []
    state = {
        'run_id': 'e' * 64, 'phase': 'PLAN', 'cursor': 0, 'completed_units': 1, 'total_units': 4,
        'input_index': {'status': 'VERIFIED'}, 'prepared_references': {}, 'plans': {},
        'signal_parts': {}, 'base_data_by_day': {}, 'plan_summary': {}, 'reports': {},
        'sessions': ['2026-11-12', '2026-11-13', '2026-11-16'],
        'published': {'2026-11-13': 'u1', '2026-11-16': 'u2'},
        'strategies': [{'strategy_key': 'short_term', 'source_kind': 'immutable_manifest'}],
        'proposals': [{'strategy_key': 'short_term', 'validation': {'status': 'RUNNING'}}],
    }
    with engine.connect() as conn:
        native._step(conn, state, {'pid': 1}, prepare_budget=lambda: budgets.append(state['cursor']))
        assert prepared == ['2026-11-12', '2026-11-13']
        assert budgets == [1]
        assert state['cursor'] == 2 and '2026-11-16' not in state['plan_summary']
        native._step(conn, state, {'pid': 1}, prepare_budget=lambda: budgets.append(state['cursor']))
        assert prepared == ['2026-11-12', '2026-11-13', '2026-11-16']
        assert budgets == [1, 2]
        assert state['cursor'] == 3 and state['plan_summary']['2026-11-16']['status'] == 'COMPLETE'


def test_published_daily_trade_date_caps_to_available_daily_receipt():
    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        conn.execute(text(
            'CREATE TABLE qmt_datadir_import_partition '
            '(dataset TEXT, status TEXT, trade_date TEXT, finished_at TEXT)'
        ))
        conn.execute(text(
            'CREATE TABLE qmt_kline_attestation_run '
            '(provider TEXT, status TEXT, start_date TEXT, end_date TEXT, finished_at TEXT)'
        ))
        conn.execute(text(
            "INSERT INTO qmt_datadir_import_partition VALUES "
            "('stock_daily','COMPLETE','2026-12-03','2026-12-04 01:30:00'),"
            "('stock_daily','COMPLETE','2026-12-04','2026-12-05 01:38:18')"
        ))
    with engine.connect() as conn:
        # Before 2026-12-04 daily bars publish, cap at 2026-12-03 instead of failing hours later.
        assert native._published_daily_trade_date(
            conn, '2026-12-04', clock=datetime(2026, 12, 4, 18, 36, 48),
        ) == '2026-12-03'
        assert native._published_daily_trade_date(
            conn, '2026-12-04', clock=datetime(2026, 12, 5, 1, 0, 0),
        ) == '2026-12-03'
        assert native._published_daily_trade_date(
            conn, '2026-12-04', clock=datetime(2026, 12, 5, 1, 40, 0),
        ) == '2026-12-04'
    engine.dispose()


def test_prepare_bar_reuses_immutable_handoff_across_distinct_cutoffs(tmp_path, monkeypatch):
    from server.common.formal_analysis_store import FormalAnalysisStore
    from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
    from server.engine import native_research_dataset as storage
    from server.engine import strategy_price_backtest as price

    engine = create_engine('sqlite://')
    privileged_migrate_formal_analysis_schema(engine)
    store = FormalAnalysisStore(engine)
    dataset = storage.PreparedDataset(tmp_path / 'ds')
    proof = {'run_id': 'qdd_1', 'truth_hash': 'h' * 64, 'attested_row_count': 1, 'catalog_batch_id': 'cat1'}
    scope = {'catalog': 'cat1', 'excluded_codes': [], 'stock_count': 1, 'stock_set_hash': 's' * 64}
    monkeypatch.setattr(price, '_source_scope', lambda *_a, **_k: scope)
    reads = []

    def read_bars(_conn, days, _inputs, _cutoff):
        reads.append(list(days))
        return [{'stock_code': '000001', 'trade_date': days[0], 'open': 10.0, 'high': 10.2,
                 'low': 9.9, 'close': 10.1, 'pre_close': 10.0, 'volume': 1000, 'amount': 10000.0}]

    monkeypatch.setattr(native, '_read_bars', read_bars)

    def make_state(run_id, cutoff):
        return {
            'run_id': run_id, 'price_cutoff': cutoff, 'producer_identity': {'p': '1'},
            'input_index': {'2026-12-04': {'sessions': ['2026-12-04'], 'proofs': {'2026-12-04': proof}}},
            'prepared_references': {}, 'bars': {}, 'reused_input_sessions': 0,
        }

    first = make_state('1' * 64, '2026-12-05 01:40:00')
    second = make_state('2' * 64, '2026-12-05 02:15:30')
    with engine.connect() as conn:
        native._prepare_bar(conn, first, {'pid': 1}, dataset, store, '2026-12-04')
        native._prepare_bar(conn, second, {'pid': 1}, dataset, store, '2026-12-04')
    assert reads == [['2026-12-04']]
    assert first['reused_input_sessions'] == 0 and second['reused_input_sessions'] == 1
    assert second['bars']['2026-12-04']['tree'] == first['bars']['2026-12-04']['tree']
    engine.dispose()


def test_fast_plan_throttles_checkpoints_and_flushes_at_phase_transition(tmp_path, monkeypatch):
    from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
    from server.engine import native_original_prepare, native_research_dataset

    engine = create_engine('sqlite://')
    privileged_migrate_formal_analysis_schema(engine)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE st_job_v2 (job_type TEXT, status TEXT, result_ref TEXT)"))
    Dataset = native_research_dataset.PreparedDataset
    monkeypatch.setattr(native_research_dataset, 'PreparedDataset', lambda *a, **kw: Dataset(tmp_path / 'ds'))
    saves = []
    monkeypatch.setattr(native, '_save', lambda c, s, o, **kw: saves.append((s['phase'], s['cursor'])))
    monkeypatch.setattr(native_original_prepare, 'prepare_original_day',
                        lambda _c, _s, _d: {'status': 'BLOCKED', 'reason': '无批次', 'signals': {}})
    days = [f'2026-11-{d:02d}' for d in range(10, 20)]
    state = {
        'run_id': 'f' * 64, 'phase': 'PLAN', 'cursor': 0, 'completed_units': 1, 'total_units': len(days) + 1,
        'input_index': {}, 'prepared_references': {}, 'plans': {}, 'signal_parts': {}, 'base_data_by_day': {},
        'plan_summary': {}, 'reports': {}, 'sessions': days, 'calendar': days, 'execution_end_date': days[-1],
        'input_sessions': days, 'published': {}, 'account': {}, 'allocation_policy': 'FIXED_SHADOW',
        'price_cutoff': '2026-12-05 02:00:00', 'requested_at': '2026-12-05 02:00:00', 'contract': 'c',
        'strategies': [{'strategy_key': 'short_term', 'source_kind': 'immutable_manifest',
                        'current_version': 'v1', 'version_hash': 'a' * 64,
                        'parameters': {'shadow_execution_policy': deepcopy(SHADOW_EXECUTION_POLICY)}}],
        'proposals': [{'strategy_key': 'short_term', 'version': 'v1', 'rule_hash': 'a' * 64,
                       'name': '短线', 'validation': {'status': 'RUNNING'}}],
        'bars': {}, 'day_inputs': {}, 'feature_windows': {},
    }
    with engine.connect() as conn:
        native._step(conn, state, {'pid': 1})
    assert state['phase'] == 'FINISHED'
    # 10 blocked PLAN days + transitions must not write 2x checkpoints per day.
    assert len(saves) <= 8
    engine.dispose()


def test_inventory_uses_covering_and_decision_indexes_on_mysql(monkeypatch):
    from types import SimpleNamespace
    from server.engine import autonomous_strategy_research as research

    monkeypatch.setattr(research, '_historical_inventory', lambda _c, _s: (['2026-12-04'], {}))
    seen = []

    class FakeResult:
        def __init__(self, value=None):
            self._value = value

        def mappings(self):
            return self

        def first(self):
            return self._value

        def scalar(self):
            return self._value

        def __iter__(self):
            return iter(self._value or [])

    class FakeMySQLConn:
        dialect = SimpleNamespace(name='mysql')

        def execute(self, stmt, params=None):
            sql = str(stmt)
            seen.append((sql, dict(params or {})))
            if 'MIN(stock_code)' in sql:
                return FakeResult('000001')
            if 'FROM st_pit_source_coverage' in sql:
                return FakeResult({'coverage_id': 'c' * 64, 'known_at': '2026-12-04 19:10:43'})
            return FakeResult([])

    days, published, digest = native._inventory(FakeMySQLConn(), '2026-12-04')
    assert days == ['2026-12-04'] and published == {} and len(digest) == 64
    cov_queries = [(sql, p) for sql, p in seen if 'FROM st_pit_source_coverage' in sql]
    assert len(cov_queries) == 2
    fin_sql, fin_p = cov_queries[0]
    ev_sql, ev_p = cov_queries[1]
    assert fin_p['kind'] == 'finance' and 'FORCE INDEX (idx_pit_coverage_source_known_batch)' in fin_sql
    assert "watermark_kind='CAPTURED_AT'" in fin_sql
    assert ev_p['kind'] == 'event' and 'FORCE INDEX (idx_pit_coverage_decision)' in ev_sql


def test_enqueue_opening_requeues_after_daily_price_receipt_publication(monkeypatch):
    from server.common.qmt_datadir_result import RECEIPT_TABLE
    from server.engine import native_opening_research as opening
    from server.engine import native_research_jobs as jobs

    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE st_daily_delivery_session (session_uid TEXT, trade_date TEXT)"))
        conn.execute(text("CREATE TABLE st_daily_stage_attempt (id INT, session_uid TEXT, stage_name TEXT, status TEXT, finished_at TEXT, output_dataset_id TEXT, checkpoint_json TEXT)"))
        conn.execute(text("CREATE TABLE qmt_membership_snapshot_run (source TEXT, snapshot_date TEXT, industry_hash TEXT, captured_at TEXT, quality_status TEXT)"))
        conn.execute(text(f"CREATE TABLE {RECEIPT_TABLE} (dataset TEXT, status TEXT, trade_date TEXT, run_id TEXT, content_sha256 TEXT, finished_at TEXT)"))

    captured_hashes = []
    monkeypatch.setattr(native, '_start', lambda _c, _g, _d, _p, source_hash, **kw: (captured_hashes.append(source_hash) or {'run_id': source_hash}))
    monkeypatch.setattr(jobs, 'enqueue', lambda _c, state, **kw: {'job_id': state['run_id'], 'status': 'PENDING'})
    strategies = [{
        'strategy_key': 'short_term', 'strategy_name': '短线', 'current_version': 'v1',
        'version_hash': 'a' * 64, 'source_kind': 'immutable_manifest', 'evaluator_type': 'manifest',
        'evaluator_config': {'score_field': 'short_term_score'},
        'parameters': {'shadow_execution_policy': deepcopy(SHADOW_EXECUTION_POLICY)},
    }]
    days = ['2026-12-03', '2026-12-04']
    with engine.begin() as conn:
        conn.connection.driver_connection.create_function('JSON_UNQUOTE', 1, lambda value: value)
        first = opening.enqueue_opening(conn, strategies, days, strategy_keys=['short_term'])
        conn.execute(text(
            f"INSERT INTO {RECEIPT_TABLE} VALUES ('stock_daily','COMPLETE','2026-12-04','run1','{'b'*64}','2026-12-05 01:38:18')"
        ))
        second = opening.enqueue_opening(conn, strategies, days, strategy_keys=['short_term'])
    assert len(captured_hashes) == 2 and captured_hashes[0] != captured_hashes[1]
    assert first[0]['job_id'] != second[0]['job_id']
    engine.dispose()


def test_submit_native_experiments_reuses_single_read_runs_scan(monkeypatch):
    from contextlib import contextmanager
    from server.engine import native_opening_research as opening
    from server.engine import native_research_jobs as jobs
    from server.common import authoritative_market_clock as clock

    class DummyEngine:
        @contextmanager
        def begin(self):
            yield object()

    read_calls = []
    monkeypatch.setattr(clock, 'authoritative_closed_trade_date', lambda _c, **_kw: '2026-12-04')
    monkeypatch.setattr(native, '_published_daily_trade_date', lambda _c, day, **_kw: day)
    monkeypatch.setattr(native, '_strategies', lambda _c: [
        {'strategy_key': 'short_term', 'source_kind': 'immutable_manifest', 'current_version': 'v1', 'version_hash': 'a' * 64},
        {'strategy_key': 'trend', 'source_kind': 'immutable_v3_sleeve', 'current_version': 'v1', 'version_hash': 'b' * 64},
    ])
    monkeypatch.setattr(native, '_inventory', lambda _c, _d, **_kw: (['2026-12-04'], {}, 'c' * 64))
    monkeypatch.setattr(native, 'read_runs', lambda _c, limit=32: (read_calls.append(limit) or []))
    seen_existing = []
    monkeypatch.setattr(
        native, '_start',
        lambda _c, g, _d, _p, _h, allocation_policy=None, existing_runs=None, **_kw: (
            seen_existing.append(existing_runs) or {'run_id': f"{g[0]['strategy_key']}-{allocation_policy}"}
        ),
    )
    monkeypatch.setattr(jobs, 'enqueue', lambda _c, state, **_kw: {'job_id': state['run_id'], 'status': 'PENDING'})
    monkeypatch.setattr(
        opening, 'enqueue_opening',
        lambda _c, _s, _d, existing_runs=None: (seen_existing.append(existing_runs) or [{'job_id': 'open-1', 'status': 'PENDING'}]),
    )

    out = native.submit_native_experiments(DummyEngine())
    assert out['status'] == 'COMPLETE' and len(out['jobs']) == 4
    assert read_calls == [32]
    assert all(item is seen_existing[0] for item in seen_existing) and len(seen_existing[0]) == 3


def test_announcement_batch_read_reason_logs_traceback_on_bare_fallback(caplog):
    import logging
    from server.common.pit_facts import _announcement_batch_read_reason

    try:
        raise ValueError("cninfo date-only published_at boom")
    except ValueError as err:
        with caplog.at_level(logging.WARNING, logger="server.common.pit_facts"):
            reason = _announcement_batch_read_reason(err)

    assert reason == "PIT_QMT_EVENT_BATCH_UNAVAILABLE:ValueError"
    assert any(
        "cninfo date-only published_at boom" in rec.getMessage() and rec.exc_info is not None
        for rec in caplog.records
    )


@pytest.mark.parametrize("adjustment", [.50, .01])
def test_reconcile_native_corporate_action_nav_none_reports_data_blocked_not_reconciliation_failure(tmp_path, adjustment):
    from server.common.formal_analysis_store import FormalAnalysisStore
    from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
    from server.engine.native_research_dataset import PreparedDataset
    from server.engine.strategy_native_reporting import reconcile_native

    days, bars, strategy, signal = fixture()
    ex_div_day = days[22]
    for bar in bars:
        if bar["trade_date"] == ex_div_day and bar["stock_code"] == signal["stock_code"]:
            # Simulate an A-share ex-dividend pre_close jump while holding the stock.
            bar["pre_close"] = round(float(bar["pre_close"]) - adjustment, 2)

    raw = replay_native(strategy, [signal], bars, days[:24], evaluation_start=days[20], source_gaps=[])
    assert raw["status"] == "BLOCKED"
    assert any(
        d.get("status") == "DATA_BLOCKED" and d.get("reason") == "公司行动或价格版本变化缺少现金流证据"
        for d in raw["dispositions"]
    )
    assert any(row["trade_date"] == ex_div_day and row["nav_cny"] is None for row in raw["nav"])

    engine = create_engine("sqlite://")
    privileged_migrate_formal_analysis_schema(engine)
    store = FormalAnalysisStore(engine)
    dataset = PreparedDataset(tmp_path / "writer")
    state = {
        "run_id": "a" * 64, "cursor": 0, "completed_units": 0, "reports": {}, "bars": {},
        "proposals": [{"validation": {"status": "RUNNING"}}], "prepared_references": {},
    }
    tree = native._put(dataset, store, state, "replay-ledger:exdiv", raw)
    for day in days[20:24]:
        state["bars"][day] = {
            "tree": native._put(dataset, store, state, "bar:" + day, [b for b in bars if b["trade_date"] == day])
        }
    state["pending_report"] = {
        "strategy_key": "quality_momentum", "tree": tree,
        "validation": {"status": raw["status"], "evaluation_sessions": days[20:24], "signal_counts": {}},
    }
    native._reconcile_report(state, PreparedDataset(tmp_path / "reader"), store)
    validation = state["proposals"][0]["validation"]
    assert validation["reconciliation"]["status"] == "PASSED"
    assert validation["reconciliation"]["differences"] == []
    assert validation["reconciliation"]["nav_unknown_from"] == ex_div_day
    assert validation["status"] == "BLOCKED" and "report" not in validation
    assert "公司行动或价格版本变化缺少现金流证据" in validation["reason"]
    assert "净值对账未通过" not in validation["reason"]

    # An unexcused None NAV (when report is not DATA_BLOCKED) must still fail reconciliation.
    broken = {**raw, "status": "COMPLETE", "dispositions": []}
    prices = {(b["trade_date"], b["stock_code"]): {"open": b["open"], "close": b["close"]} for b in bars}
    failed = reconcile_native(broken, prices)
    assert failed["status"] == "FAILED"
    assert any(diff["check"] == "NAV" and diff["difference_cny"] is None for diff in failed["differences"])


def test_append_state_shares_transaction_and_survives_orphaned_seq_member(monkeypatch):
    from server.common.formal_analysis_store import FormalAnalysisStore, MEMBER_TABLE
    from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
    from server.engine import strategy_governance

    engine = create_engine("sqlite://")
    privileged_migrate_formal_analysis_schema(engine)
    recorded = []
    monkeypatch.setattr(strategy_governance, "_append_audit_connection", lambda _c, **kw: recorded.append(kw))

    run_id = "f" * 64
    # Pre-seed an orphaned seq_00000001 member left by a rolled-back commit.
    FormalAnalysisStore(engine).put(run_id, "native_replay_state_v1", "seq_00000001", {"stale": True})

    state = {
        "schema": native.SCHEMA, "run_id": run_id, "job_id": "job-1", "status": "RUNNING",
        "phase": "PREPARE", "checkpoint_sequence": 1, "completed_units": 1, "total_units": 10,
        "current_unit": "PLAN", "updated_at": "2026-12-14T07:30:00+08:00",
    }
    # If the caller transaction rolls back, no new member row is left behind.
    try:
        with engine.begin() as conn:
            native._append_state(conn, state)
            raise RuntimeError("simulate rollback")
    except RuntimeError:
        pass
    with engine.connect() as conn:
        count_after_rb = conn.execute(text(f"SELECT COUNT(*) FROM {MEMBER_TABLE}")).scalar_one()
    assert count_after_rb == 1

    # Retrying with a new updated_at succeeds despite the orphaned seq_00000001 row
    # and prunes superseded checkpoint members so only the latest survives.
    state2 = {**state, "updated_at": "2026-12-14T07:31:00+08:00"}
    with engine.begin() as conn:
        native._append_state(conn, state2)
    assert recorded[-1]["after"]["_state_artifact_sha256"]
    with engine.connect() as conn:
        count_after_commit = conn.execute(text(f"SELECT COUNT(*) FROM {MEMBER_TABLE}")).scalar_one()
    assert count_after_commit == 1
    engine.dispose()


def test_append_state_storage_is_linear_across_n_checkpoints(monkeypatch):
    """Running N growing checkpoints retains only the latest artifact: O(N) total bytes, not O(N^2)."""
    from server.common.formal_analysis_store import ARTIFACT_TABLE, MEMBER_TABLE
    from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
    from server.engine import strategy_governance

    engine = create_engine("sqlite://")
    privileged_migrate_formal_analysis_schema(engine)
    recorded = []
    monkeypatch.setattr(strategy_governance, "_append_audit_connection", lambda _c, **kw: recorded.append(kw))

    run_id = "e" * 64
    state = {
        "schema": native.SCHEMA, "run_id": run_id, "job_id": "job-linear", "status": "RUNNING",
        "phase": "PREPARE_DAYS", "checkpoint_sequence": 0, "completed_units": 0, "total_units": 50,
        "current_unit": "INIT", "updated_at": "2026-12-20T21:00:00+08:00",
        "prepared_references": {},
    }
    n_steps = 25
    cumulative_single_bytes = 0
    for seq in range(1, n_steps + 1):
        state["checkpoint_sequence"] = seq
        state["completed_units"] = seq
        state["current_unit"] = f"PREPARE day {seq:02d}"
        state["prepared_references"][f"day_{seq:02d}"] = "a" * 2000 + f"_{seq:04d}"
        with engine.begin() as conn:
            native._append_state(conn, state)
        with engine.connect() as conn:
            member_cnt, art_cnt, total_bytes = conn.execute(text(
                f"SELECT (SELECT COUNT(*) FROM {MEMBER_TABLE}), "
                f"(SELECT COUNT(*) FROM {ARTIFACT_TABLE}), "
                f"(SELECT COALESCE(SUM(payload_bytes), 0) FROM {ARTIFACT_TABLE})"
            )).one()
        assert member_cnt == 1
        assert art_cnt == 1
        cumulative_single_bytes += total_bytes

    # Total persisted bytes equals a single latest state (O(N)), orders of magnitude below O(N^2).
    assert total_bytes < cumulative_single_bytes / 5
    # Verify rollback preserves the last committed checkpoint intact.
    prev_digest = recorded[-1]["after"]["_state_artifact_sha256"]
    try:
        with engine.begin() as conn:
            native._append_state(conn, {**state, "checkpoint_sequence": n_steps + 1})
            raise RuntimeError("abort tx")
    except RuntimeError:
        pass
    with engine.connect() as conn:
        surviving = conn.execute(text(f"SELECT artifact_sha256 FROM {ARTIFACT_TABLE}")).scalars().all()
    assert surviving == [prev_digest]
    engine.dispose()


def test_inventory_stable_across_post_close_analysis_fast_reruns_and_v3_decoupled(monkeypatch):
    """Post-close release_catchup analysis_fast reruns must not mutate source_hash for manifest or v3."""
    from server.engine import autonomous_strategy_research as research

    day = "2026-12-18"
    monkeypatch.setattr(research, "_historical_inventory", lambda *_: ([day], {day: "latest_uid"}))
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        for ddl in (
            "qmt_membership_snapshot_run(snapshot_date,industry_hash,captured_at,quality_status,source)",
            "qmt_industry_member_snapshot(stock_code,snapshot_date,source)",
            "st_pit_source_coverage(coverage_id,known_at,fact_kind,coverage_status,stock_code,source)",
            "qmt_datadir_import_partition(dataset,status,trade_date,run_id,content_sha256,finished_at)",
            "st_daily_delivery_session(session_uid,trade_date)",
            "st_daily_stage_attempt(id,session_uid,stage_name,status,output_dataset_id,finished_at)",
        ):
            conn.execute(text("CREATE TABLE " + ddl))
        conn.execute(text("INSERT INTO st_daily_delivery_session VALUES ('sess-1', '2026-12-18')"))
        conn.execute(text(
            "INSERT INTO st_daily_stage_attempt VALUES "
            "(10, 'sess-1', 'analysis_fast', 'SUCCESS', 'uid_first_postclose', '2026-12-19 21:36:18')"
        ))
        monkeypatch.setattr(native, "now_shanghai", lambda: datetime(2026, 12, 20, 12, 0, 0))
        _, pub1, manifest_hash1 = native._inventory(conn, day, include_published=True)
        _, v3_pub1, v3_hash1 = native._inventory(conn, day, include_published=False)
        assert pub1 == {day: "uid_first_postclose"}
        assert v3_pub1 == {}

        # Simulate a Sunday release_catchup rerun of analysis_fast for 2026-12-18.
        conn.execute(text(
            "INSERT INTO st_daily_stage_attempt VALUES "
            "(20, 'sess-1', 'analysis_fast', 'SUCCESS', 'uid_sunday_catchup', '2026-12-20 18:30:00')"
        ))
        monkeypatch.setattr(native, "now_shanghai", lambda: datetime(2026, 12, 20, 19, 0, 0))
        _, pub2, manifest_hash2 = native._inventory(conn, day, include_published=True)
        _, v3_pub2, v3_hash2 = native._inventory(conn, day, include_published=False)
        assert pub2 == pub1
        assert manifest_hash2 == manifest_hash1
        assert v3_pub2 == {}
        assert v3_hash2 == v3_hash1
    engine.dispose()
