from copy import deepcopy
from datetime import datetime, timedelta
import json
import hashlib
import os
import socket
import threading
import time
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, text

from server.engine import autonomous_strategy_research as research
from server.engine.strategy_rule_language import RULE_SCHEMA, feature_frame, feature_catalog, select_rule_rows, validate_rule
from server.engine.strategy_rule_replay import replay_rule


@pytest.fixture(autouse=True)
def no_external_literature(monkeypatch):
    monkeypatch.setattr(research, "load_quant_research_candidates", lambda *_a, **_k: {"candidates": []})


@pytest.fixture
def rule():
    return {"schema": RULE_SCHEMA, "market_all": [{"field": "market_breadth_pct", "op": "lte", "value": 50}],
            "entry_all": [{"field": "change_pct", "op": "gt", "value": 0}], "entry_any": [],
            "ranking": [{"field": "relative_change_pct", "ascending": False, "weight": 1}],
            "top_n": 2, "holding_days": 2, "stop_loss_pct": 5}


@pytest.fixture
def raw_rows():
    return [{"stock_code": code, "short_name": code, "close": 10, "change_pct": move,
             "pct_20": move * 2, "previous_change_pct": -1, "amount": 1e8,
             "industry_name": "行业", "industry_snapshot_source": "gj_big_qmt_inner",
             "industry_snapshot_date": "2026-11-20", "membership_proof_sha256": "a" * 64}
            for code, move in [("000001", 3), ("000002", -2), ("000003", -4)]]


def test_weak_market_rule_selects_relative_strength_and_is_order_independent(rule, raw_rows):
    rows, market = feature_frame(raw_rows, "2026-11-20")
    assert market["market_breadth_pct"] == pytest.approx(100 / 3)
    picked = select_rule_rows(rule, rows, market)
    assert [r["stock_code"] for r in picked] == ["000001"]
    assert picked == select_rule_rows(rule, list(reversed(rows)), market)


def test_research_reuses_equal_features_after_unrelated_republication(raw_rows):
    rows, market = feature_frame(raw_rows, "2026-11-20")
    first = research.research_input_identity(rows, market, "2026-11-20")
    for row in raw_rows:
        row["build_sha"] = "unrelated-release"
        row["published_at"] = "2026-11-21 22:00:00"
    same_rows, same_market = feature_frame(list(reversed(raw_rows)), "2026-11-20")
    assert research.research_input_identity(same_rows, same_market, "2026-11-20") == first
    same_rows[0]["change_pct"] += 1
    assert research.research_input_identity(same_rows, same_market, "2026-11-20") != first


def test_release_preflight_seals_the_actual_nonempty_startup_registry():
    import subprocess
    import sys
    import re
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    script = (root / "deploy/production_deploy.sh").read_text(encoding="utf-8")
    stage = script.split('  COMPUTED_ADAPTER_REGISTRY_SEAL_SHA256="$(', 1)[1].split('  )"', 1)[0]
    code = re.findall(r"^\s*'([^']+)'\s*$", stage, flags=re.MULTILINE)[-1]
    env = {**os.environ, "PROBIGA_DEPLOYMENT_MODE": "development", "PROBIGA_CODE_ROOT": str(root),
           "PROBIGA_RELEASE_TREE_SHA256": "a" * 64, "PYTHONDONTWRITEBYTECODE": "1"}
    observed = subprocess.check_output([sys.executable, "-c", code], cwd=root, env=env, text=True, timeout=30).strip()
    expected_code = ('from server.engine.strategy_execution_adapters import _TRUSTED_STARTUP_ADAPTERS, _digest; '
        'assert len(_TRUSTED_STARTUP_ADAPTERS)>0; '
        'print(_digest({"schema":"probiga.strategy-adapter-registry-seal.v1","adapters":['
        '{"adapter_key":a.adapter_key,"adapter_version":a.adapter_version,"artifact_sha256":a.artifact_sha256,'
        '"evaluator_types":sorted(a.evaluator_types)} for a in _TRUSTED_STARTUP_ADAPTERS]}))')
    expected = subprocess.check_output([sys.executable, "-c", expected_code], cwd=root, env=env, text=True, timeout=30).strip()
    assert observed == expected


@pytest.mark.parametrize("field", ["future_return", "net_pnl", "__import__", "stock_code"])
def test_rule_rejects_future_outcomes_or_executable_content(rule, field):
    rule["entry_all"][0]["field"] = field
    with pytest.raises(ValueError):
        validate_rule(rule)


def test_missing_market_feature_is_not_zero_or_a_valid_empty_pool(rule, raw_rows):
    rows, _ = feature_frame(raw_rows, "2026-11-20")
    with pytest.raises(ValueError, match="市场特征缺失"):
        select_rule_rows(rule, rows, {})


def test_unverified_industry_does_not_supply_sector_features(rule, raw_rows):
    for row in raw_rows:
        row["industry_snapshot_date"] = "2026-11-19"
    rows, market = feature_frame(raw_rows, "2026-11-20")
    assert all(r["industry"] is None for r in rows)
    assert "sector_breadth_pct" not in feature_catalog(rows, market)
    rule["entry_all"] = [{"field": "sector_breadth_pct", "op": "lt", "value": 50}]
    with pytest.raises(ValueError, match="覆盖不足"):
        select_rule_rows(rule, rows, market)


@pytest.mark.parametrize("field,value", [("holding_days", True), ("holding_days", 0), ("stop_loss_pct", 40), ("top_n", 500)])
def test_model_cannot_expand_execution_risk(rule, field, value):
    rule[field] = value
    with pytest.raises(ValueError):
        validate_rule(rule)


@pytest.fixture
def replay_data():
    days = [(datetime(2026, 1, 1) + timedelta(days=i)).date().isoformat() for i in range(27)]
    bars = [{"trade_date": day, "stock_code": "000001", "open": 10, "high": 10.1, "low": 9.9,
             "close": 10, "pre_close": 10, "volume": 1e7, "amount": 1e8} for day in days]
    signals = [{"stock_code": "000001", "stock_name": "测试证券", "industry": "行业", "signal_date": days[20],
                "signal_known_at": days[20] + " 18:00:00", "rank": 1, "score": 90}]
    return days, bars, signals


def test_research_replay_honors_next_session_t_plus_one_and_estimated_fees(rule, replay_data):
    days, bars, signals = replay_data
    rule["holding_days"] = 1
    report = replay_rule(rule, signals, bars, days)
    assert report["status"] == "COMPLETE"
    trade = report["trades"][0]
    assert trade["entry_at"] == days[21] + " 09:30:00"
    assert trade["exit_at"] == days[22] + " 09:30:00"
    assert trade["net_return_pct"] < 0
    assert report["out_of_sample_status"] == "RETROSPECTIVE_NOT_PRISTINE"
    assert report["funding_eligible"] is False


def test_completed_experiment_keeps_its_report_when_reader_release_changes(ledger, rule, replay_data, monkeypatch):
    from server.engine import strategy_price_backtest as price
    days, bars, signals = replay_data
    report = replay_rule(rule, signals, bars, days)
    assert report['completed_trade_count'] == 1
    old_contract = '1' * 64
    validation = {'status': report['status'], 'report': report,
                  'backtest_contract': old_contract, 'replay_run_id': 'old-price-experiment'}
    state = {'schema': research.SCHEMA, 'run_id': 'a' * 64, 'trade_date': days[-1],
             'analysis_run_uid': 'b' * 32,
             'analysis_payload_hash': 'c' * 64, 'stage': 'FINISHED', 'status': 'COMPLETE',
             'proposals': [{'strategy_key': 'fixture', 'version': 'v1', 'rule': rule,
                            'rule_hash': 'd' * 64, 'registration': {'status': 'COMPLETE'},
                            'validation': deepcopy(validation)}],
             'price_backtest': {'run_id': 'old-price-experiment', 'phase': 'FINISHED', 'contract': old_contract},
             'provider_request_id': 'original-paid-request', 'completed_units': 3, 'total_units': 3}
    with ledger.connect() as c:
        c.connection.driver_connection.create_function('GET_LOCK', 2, lambda *_: 1)
        c.connection.driver_connection.create_function('RELEASE_LOCK', 1, lambda *_: 1)
        research._checkpoint(c, state, research._owner(c))
    monkeypatch.setattr(research, 'authoritative_closed_trade_date', lambda *_a, **_k: days[-1])
    monkeypatch.setattr(research, 'load_published_analysis_receipt', lambda *_a, **_k: {
        'run_uid': 'b' * 32, 'score_snapshot': {'payload_sha256': 'c' * 64}})
    monkeypatch.setattr(price, 'replay_contract', lambda: '9' * 64)
    monkeypatch.setattr(research, 'generate_proposals', lambda *_a, **_k: pytest.fail('completed generation restarted'))
    monkeypatch.setattr(research, '_step', lambda *_a, **_k: pytest.fail('completed backtest restarted'))
    assert research.research_tick(ledger)['reused'] is True
    with ledger.connect() as c:
        saved = research._read_states(c)[0]
        assert saved['proposals'][0]['validation'] == validation
        assert saved['price_backtest']['run_id'] == 'old-price-experiment'
        assert saved['provider_request_id'] == 'original-paid-request'
        assert c.execute(text('SELECT COUNT(*) FROM st_strategy_governance_audit')).scalar() == 1


def test_daily_stop_does_not_create_same_day_exit(rule, replay_data):
    days, bars, signals = replay_data
    rule["holding_days"] = 20
    bars[21]["low"] = 9
    result = replay_rule(rule, signals, bars, days)
    assert result["trades"][0]["exit_at"] == days[22] + " 09:30:00"
    assert result["trades"][0]["exit_reason"] == "保护止损"


def test_rejected_buy_keeps_side_and_missing_close_never_creates_a_position(rule, replay_data):
    days, bars, signals = replay_data
    bars[21]["close"] = None
    signals.extend([dict(signals[0], industry=None, rank=2),
                    dict(signals[0], signal_known_at=days[-1] + " 16:00:00")])
    report = replay_rule(rule, signals, bars, days)
    assert not report["trades"]
    assert [(d["side"], d["status"]) for d in report["dispositions"]] == [
        ("BUY", "RIGHT_CENSORED"), ("BUY", "DATA_BLOCKED"), ("BUY", "DATA_BLOCKED")
    ]
    assert report["dispositions"][-1]["reason"] == "INVALID_DAILY_PRICE"


def test_locked_limit_is_unfilled_not_an_invented_trade(rule, replay_data):
    days, bars, signals = replay_data
    bars[21].update(open=11, high=11, low=11, close=11)
    report = replay_rule(rule, signals, bars, days)
    assert report["trades"] == []
    assert report["dispositions"][0]["reason"] == "LOCKED_LIMIT_UP"


def test_order_is_not_resized_using_future_session_turnover(rule, replay_data):
    days, bars, signals = replay_data
    bars[21]["amount"] = 1000
    report = replay_rule(rule, signals, bars, days)
    assert report["trades"] == []
    assert any("未来成交额" in d["reason"] for d in report["dispositions"])


def test_all_opening_orders_ignore_later_fills_in_the_same_industry(rule, replay_data):
    days, sample, signals = replay_data
    codes = [f"{i:06d}" for i in range(1, 5)]
    bars = [dict(bar, stock_code=code) for code in codes for bar in sample]
    picks = [dict(signals[0], stock_code=code, rank=i) for i, code in enumerate(codes, 1)]
    rule.update(top_n=4, holding_days=1)
    bars[21].update(volume=240_000, amount=2_405_000)
    filled = replay_rule(rule, picks, bars, days)
    bars[21]["amount"] = 2_395_000
    refused = replay_rule(rule, picks, bars, days)
    assert filled["status"] == refused["status"] == "COMPLETE"
    assert [t["quantity"] for t in filled["trades"]] == [2400, 2400, 2400, 200]
    assert [(t["stock_code"], t["quantity"]) for t in refused["trades"]] == list(zip(codes[1:], [2400, 2400, 200]))
    assert refused["dispositions"][0]["quantity"] == 2400
    assert refused["nav"][-1]["nav_cny"] == pytest.approx(
        250000 - sum(t["estimated_fee_cny"] for t in refused["trades"]))


@pytest.mark.parametrize("amounts", [[], [2_399_999], [1_000_000, 1_000_000]])
def test_exit_above_capacity_waits_without_fees_until_one_percent_boundary(rule, replay_data, amounts):
    days, bars, signals = replay_data
    rule["holding_days"] = 1
    for i, amount in enumerate([*amounts, 2_400_000], 22):
        bars[i].update(amount=amount, volume=amount / 10)
    report = replay_rule(rule, signals, bars, days)
    assert report["status"] == "COMPLETE"
    trade, = report["trades"]
    assert trade["exit_at"] == days[22 + len(amounts)] + " 09:30:00"
    assert trade["quantity"] == 2400
    assert [d["trade_date"] for d in report["dispositions"] if d["side"] == "SELL"
            and d["status"] == "KNOWN_UNFILLED"] == days[22:22 + len(amounts)]
    assert all(row["return_pct"] == 0 for row in report["nav"][22:22 + len(amounts)])
    assert report["nav"][-1]["nav_cny"] == pytest.approx(250000 - trade["estimated_fee_cny"])


def test_unknown_corporate_action_on_resumption_keeps_returns_unknown(rule, replay_data):
    days, bars, signals = replay_data
    rule["holding_days"] = 1
    bars[23]["pre_close"] = 9.99
    del bars[22]
    report = replay_rule(rule, signals, bars, days)
    assert report["status"] == "BLOCKED" and report["net_return_pct"] is None
    assert any(d["trade_date"] == days[23] and "公司行动" in d["reason"] for d in report["dispositions"])
    assert report["trades"][0]["net_pnl_cny"] is None


@pytest.mark.parametrize("reference", [5, 9.99, 10.01, None])
def test_unknown_corporate_action_does_not_create_fake_loss(rule, replay_data, reference):
    days, bars, signals = replay_data
    rule["holding_days"] = 1
    bars[22].update(open=5, high=5.1, low=4.9, close=5, pre_close=reference)
    report = replay_rule(rule, signals, bars, days)
    assert report["status"] == "BLOCKED"
    assert report["net_return_pct"] is None
    assert report["trades"][0]["net_pnl_cny"] is None
    assert report["nav"][22]["nav_cny"] is None


@pytest.mark.parametrize("change_formula", [False, True])
def test_price_research_runs_shared_inputs_and_resumes_from_real_audit_partitions(ledger, rule, monkeypatch, change_formula):
    from server.engine import strategy_price_backtest as price
    import pandas as pd
    dates = [d.date().isoformat() for d in pd.bdate_range('2026-06-01', periods=32)]
    raw = [{"stock_code": code, "trade_date": day, "open": 10 * rate ** (i - 1),
            "pre_close": 10 * rate ** (i - 1), "close": 10 * rate ** i,
            "high": 10.2 * rate ** i, "low": 9.8 * rate ** i, "amount": 1e8, "volume": 1e7}
           for code, rate in [("000001", 1.01), ("000002", .99)] for i, day in enumerate(dates)]
    with ledger.begin() as c:
        c.execute(text("CREATE TABLE si_trade_calendar(trade_date TEXT,trade_status INT)"))
        c.execute(text("INSERT INTO si_trade_calendar VALUES(:day,1)"), [{"day": d} for d in dates])
    monkeypatch.setattr(research, '_historical_inventory', lambda *_: (dates[20:], {}))
    calls = []
    monkeypatch.setattr(price, '_group_inputs', lambda _c, days, _cutoff: [{"sessions": days, "source_key": "test", "native": True}])
    def validate(_c, group, _cutoff):
        calls.append(group['sessions'])
        return {"sessions": group['sessions'], "catalogs": {d: "test" for d in group['sessions']},
                "proofs": {d: {"provider": "fixture", "catalog_batch_id": "test", "row_count": 2} for d in group['sessions']},
                "row_counts": {d: 2 for d in group['sessions']}}
    monkeypatch.setattr(price, '_validate_group', validate)
    monkeypatch.setattr(price, '_read_bars', lambda _c, days, _inputs, _cutoff: [r for r in raw if r['trade_date'] in days])
    def identity(_c, day):
        if day == dates[20]:
            return {}, {"status": "UNAVAILABLE"}
        return {code: {"short_name": "测试证券", "industry_name": "测试行业", "industry_snapshot_date": day,
                       "industry_snapshot_source": "gj_big_qmt_inner", "membership_proof_sha256": "a" * 64}
                for code in ['000001', '000002']}, {"status": "VERIFIED", "captured_at": day + ' 18:00:00'}
    monkeypatch.setattr(price, '_identity_rows', identity)
    proposals = [{"strategy_key": 'test' + str(i), "version": 'v1', "name": 'fixture', "rule": deepcopy(rule),
                  "rule_hash": str(i) * 64, "validation": {"status": "NOT_STARTED"}, "registration": {"status": "COMPLETE"}}
                 for i in (1, 2)]
    proposals[1]['rule']['holding_days'] = 3
    feature = deepcopy(proposals[0])
    feature["rule"]["entry_all"][0]["field"] = "capital_score"
    feature.update(strategy_key="other_rule", rule_hash="3" * 64, validation={"status": "COMPLETE", "receipt": "feature"})
    proposals.append(deepcopy(feature))
    state = {"schema": research.SCHEMA, "run_id": 'a' * 64, "trade_date": dates[-1], "stage": "VALIDATE",
             "analysis_run_uid": 'b' * 32, "analysis_payload_hash": 'c' * 64, "status": "NOT_STARTED",
             "proposal_generated_at": '2026-11-21 20:00:00', "decision_known_at": '2026-11-21 20:00:00',
             "completed_units": 5, "total_units": 7, "proposals": proposals}
    with ledger.connect() as c:
        owner = research._owner(c)
        for step in range(8):
            research._step(c, state, owner)
            state = research._read_states(c)[0]
            if change_formula and step == 1:
                old = state["price_backtest"]
                assert old["phase"] == "PRICES"
                monkeypatch.setattr(price, "replay_contract", lambda: "f" * 64)
            if state['stage'] == 'FINISHED':
                break
        assert len(calls) == 1
        assert state['stage'] == 'FINISHED' and state['completed_units'] == 7
        assert state["proposals"][2] == feature
        evaluated = state["proposals"][:2]
        assert all(p['validation']['report']['completed_trade_count'] > 0 for p in evaluated)
        assert all(p['validation']['status'] == 'PARTIAL' for p in evaluated)
        assert len({p['validation']['source_input_sha256'] for p in evaluated}) == 1
        if change_formula:
            assert state["price_backtest"]["run_id"] != old["run_id"]
            assert state["price_backtest"]["reused_input_sessions"] == len(dates)
            assert all(p["validation"]["backtest_contract"] == "f" * 64 for p in evaluated)
        expected = 45 + (len(dates[20:]) if change_formula else 0)
        assert c.execute(text("SELECT COUNT(*) FROM st_strategy_governance_audit WHERE entity_type='AUTO_REPLAY_PART'")).scalar() == expected


@pytest.mark.parametrize('failure', ['source', 'timeout_once', 'timeout_repeated', 'saved_timeout'])
def test_price_source_recovery_preserves_verified_prefix_and_bounds_timeouts(ledger, rule, monkeypatch, failure):
    from server.engine import strategy_price_backtest as price
    import pandas as pd
    days = [d.date().isoformat() for d in pd.bdate_range('2026-06-01', periods=32)]
    with ledger.begin() as c:
        c.connection.driver_connection.create_function('GET_LOCK', 2, lambda *_: 1)
        c.connection.driver_connection.create_function('RELEASE_LOCK', 1, lambda *_: 1)
        c.execute(text('CREATE TABLE si_trade_calendar(trade_date TEXT,trade_status INT)'))
        c.execute(text('INSERT INTO si_trade_calendar VALUES(:day,1)'), [{'day': d} for d in days])
    groups = [{"sessions": days[:16]}, {"sessions": days[16:]}]
    monkeypatch.setattr(price, '_group_inputs', lambda *_: groups)
    monkeypatch.setattr(research, '_historical_inventory', lambda *_: (days[20:], {}))
    monkeypatch.setattr(research, 'authoritative_closed_trade_date', lambda *_a, **_k: days[-1])
    monkeypatch.setattr(research, 'load_published_analysis_receipt', lambda *_: {'run_uid': 'b' * 32, 'score_snapshot': {'payload_sha256': 'c' * 64}})
    monkeypatch.setattr(research, 'generate_proposals', lambda *_a, **_k: pytest.fail('must not regenerate model proposals'))
    calls, repaired = [], [False]
    def validate(_c, group, _cutoff):
        calls.append(group['sessions'][0])
        if group['sessions'] == days[16:] and not repaired[0]:
            if failure != 'source':
                from sqlalchemy.exc import OperationalError
                from pymysql.err import OperationalError as DriverError
                raise OperationalError('SELECT historical source', {}, DriverError(3024, 'maximum statement execution time exceeded'))
            raise ValueError('observed source classification failure')
        return {"sessions": group['sessions'], "catalogs": {d: 'test' for d in group['sessions']},
                "proofs": {'fixture': True}, "row_counts": {d: 2 for d in group['sessions']}}
    monkeypatch.setattr(price, '_validate_group', validate)
    proposal = {"strategy_key": 'fixture', "version": 'v1', "name": 'fixture', "rule": rule,
                "rule_hash": 'd' * 64, "validation": {"status": "NOT_STARTED"}, "registration": {"status": "COMPLETE"}}
    state = {"schema": research.SCHEMA, "run_id": 'a' * 64, "trade_date": days[-1], "stage": "VALIDATE",
             "analysis_run_uid": 'b' * 32, "analysis_payload_hash": 'c' * 64, "status": "NOT_STARTED",
             "proposal_generated_at": '2026-11-21 20:00:00', "decision_known_at": '2026-11-21 20:00:00',
             "deadline_at": (research.now_shanghai() + timedelta(hours=24)).isoformat(sep=' '),
             "created_at": research.now_shanghai().isoformat(sep=' '), "completed_units": 2, "total_units": 3,
             "provider_request_id": 'original-model-request', "proposals": [proposal]}
    with ledger.connect() as c:
        research._checkpoint(c, state, research._owner(c))
    result = research.research_tick(ledger)
    assert result['status'] == ('FAILED' if failure == 'source' else 'BLOCKED')
    with ledger.connect() as c:
        failed = research._read_states(c)[0]
    assert failed['proposals'][0]['validation']['status'] == ('FAILED' if failure == 'source' else 'NOT_STARTED')
    assert failed['price_backtest']['completed_units'] == 16
    old_run = failed['price_backtest']['run_id']
    if failure == 'source':
        monkeypatch.setattr(price, 'replay_contract', lambda: 'f' * 64)
    else:
        if failure == 'saved_timeout':
            failed.update(status='FAILED', retryable=False, retry_count=0)
            failed['proposals'][0]['validation']['status'] = 'FAILED'
            with ledger.connect() as c:
                research._checkpoint(c, failed, research._owner(c))
        research.research_tick(ledger)
        assert calls == [days[0], days[16]]
        clock = research.now_shanghai() + timedelta(minutes=6)
        monkeypatch.setattr(research, 'now_shanghai', lambda: clock)
    repaired[0] = failure != 'timeout_repeated'
    research.research_tick(ledger)
    if failure == 'timeout_repeated':
        with ledger.connect() as c:
            stopped = research._read_states(c)[0]
        assert stopped['status'] == 'FAILED' and stopped['retry_count'] == 1
        assert stopped['price_backtest']['run_id'] == old_run
        assert stopped['price_backtest']['completed_units'] == 16
        assert research.research_tick(ledger)['status'] == 'FAILED'
        assert calls == [days[0], days[16], days[16]]
        return
    with ledger.connect() as c:
        resumed = research._read_states(c)[0]
        campaign = resumed['price_backtest']
        assert campaign['reused_input_sessions'] == (16 if failure == 'source' else 0)
        assert campaign['completed_units'] == 32 and campaign['phase'] == 'SIGNALS'
        assert (campaign['run_id'] != old_run) == (failure == 'source')
        assert resumed['provider_request_id'] == 'original-model-request'
        assert calls == [days[0], days[16], days[16]]
        assert c.execute(text("SELECT COUNT(*) FROM st_strategy_governance_audit WHERE entity_type='AUTO_REPLAY_PART'")).scalar() == 2


@pytest.fixture
def ledger(monkeypatch):
    engine = create_engine("sqlite://")
    @event.listens_for(engine, "connect")
    def functions(dbapi, _record):
        dbapi.create_function("IS_USED_LOCK", 1, lambda _name: 1)
        dbapi.create_function("CONNECTION_ID", 0, lambda: 1)
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE st_strategy_governance_audit (
            audit_id TEXT PRIMARY KEY,entity_type TEXT,entity_key TEXT,action TEXT,reason TEXT,
            operator_name TEXT,before_json TEXT,after_json TEXT,evidence_json TEXT,payload_json TEXT,
            audit_hash TEXT,created_at TEXT DEFAULT CURRENT_TIMESTAMP)"""))
        c.execute(text("""CREATE TABLE st_scheduled_task_history (id INTEGER PRIMARY KEY,run_uid TEXT,task_id INT,
            task_name TEXT,task_type TEXT,run_at TEXT,status TEXT,host_name TEXT,scheduler_instance_id TEXT,
            build_sha TEXT,trigger_source TEXT,output TEXT)"""))
        from server.common.scheduler_task_lease import encode
        now = research.now_shanghai()
        identity = {"run_uid": "1" * 32, "task_id": 70, "task_name": "Worker", "task_type": "trading_v2_job_worker",
                    "run_at": now.isoformat(sep=" "), "host_name": socket.gethostname(),
                    "scheduler_instance_id": socket.gethostname() + "-123", "build_sha": "a" * 40,
                    "trigger_source": "scheduled"}
        c.execute(text("""INSERT INTO st_scheduled_task_history VALUES
            (1,:run_uid,:task_id,:task_name,:task_type,:run_at,'running',:host_name,:scheduler_instance_id,:build_sha,:trigger_source,:output)"""),
                  {**identity, "output": encode(identity, now)})
    monkeypatch.setenv("PROBIGA_SCHEDULER_TASK_ID", "70")
    monkeypatch.setenv("PROBIGA_SCHEDULER_TASK_TYPE", "trading_v2_job_worker")
    yield engine
    engine.dispose()


def test_checkpoint_readback_uses_sequence_not_second_precision_or_random_uuid(ledger):
    state = {"schema": research.SCHEMA, "run_id": "a" * 64, "stage": "GENERATE", "analysis_run_uid": "2" * 32,
             "analysis_payload_hash": "b" * 64, "status": "RUNNING"}
    with ledger.connect() as c:
        owner = research._owner(c)
        research._checkpoint(c, state, owner)
        state["stage"] = "VALIDATE"
        research._checkpoint(c, state, owner)
        assert research._read_states(c)[0]["stage"] == "VALIDATE"
        c.execute(text("UPDATE st_strategy_governance_audit SET after_json='{}' WHERE action='RESEARCH_CHECKPOINT_00000002'"))
        c.commit()
        with pytest.raises(ValueError, match="哈希"):
            research._read_states(c)


def test_terminal_scheduler_owner_cannot_publish_research(ledger):
    with ledger.connect() as c:
        owner = research._owner(c)
        c.execute(text("UPDATE st_scheduled_task_history SET status='failed'")); c.commit()
        state = {"schema": research.SCHEMA, "run_id": "a" * 64, "stage": "GENERATE", "analysis_run_uid": "2" * 32,
                 "analysis_payload_hash": "b" * 64}
        with pytest.raises(ValueError, match="运行身份"):
            research._checkpoint(c, state, owner)
        assert c.execute(text("SELECT COUNT(*) FROM st_strategy_governance_audit")).scalar() == 0


def test_owner_lock_rereads_exact_run_and_rejects_terminal_transition(ledger):
    changed=[]
    def terminate(connection,cursor,statement,parameters,context,many):
        if 'WHERE run_uid=' in statement and not changed:
            changed.append(True)
            connection.execute(text("UPDATE st_scheduled_task_history SET status='failed' WHERE id=1"))
    event.listen(ledger,'before_cursor_execute',terminate)
    try:
        with ledger.connect() as c, pytest.raises(ValueError,match='身份.*失效'):
            research._owner(c,locking=True)
    finally:
        event.remove(ledger,'before_cursor_execute',terminate)


def test_complete_feature_history_is_required_without_rebuilding_with_current_factors(ledger, rule):
    from server.engine.strategy_rule_backtest import run_rule_backtest
    rule["entry_all"][0]["field"] = "technical_score"
    state = {"run_id": "a" * 64, "decision_known_at": "2026-11-21 20:00:00"}
    days = [(datetime(2026, 5, 1) + timedelta(days=i)).date().isoformat() for i in range(120)]
    proposal = {"rule": rule, "rule_hash": "b" * 64, "validation": {"status": "NOT_STARTED"}}
    with ledger.connect() as c:
        result = run_rule_backtest(c, state, proposal, inventory=(days, {days[-1]: "c" * 32}))
    assert result["status"] == "BLOCKED"
    assert result["available_feature_sessions"] == 1
    assert len(result["missing_feature_dates"]) == 119
    assert result["net_return_pct"] is None


def test_generated_rule_has_a_real_deployed_candidate_receipt(rule, raw_rows, monkeypatch):
    from server.engine import strategy_execution_adapters as adapters
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "development")
    monkeypatch.setattr(adapters, "_REGISTRY", {})
    monkeypatch.setattr(adapters, "_REGISTRY_SEALED", False)
    adapters.bootstrap_strategy_execution_adapter_registry(registry_rows=())
    proposal = {"name": "弱市相对强势", "rule": rule, "rule_hash": "b" * 64, "strategy_key": "auto_" + "b" * 24,
                "version": "research-rule-v1:b", "thesis": "研究假设", "applicability": "弱市", "invalidations": "强势失效",
                "validation": {"status": "BLOCKED"}}
    state = {"run_id": "a" * 64, "proposal_generated_at": "2026-11-19 20:00:00", "analysis_run_uid": "c" * 32}
    from server.engine.strategy_challenger_factory import _normalized_registration_payload
    from server.engine.strategy_governance import _strategy_content_digest
    payload, version_hash = _normalized_registration_payload(research._registration_payload(proposal, state), operator="test")
    content_hash = _strategy_content_digest(strategy_key=payload["strategy_key"], evaluator_type=payload["evaluator_type"],
        evaluator_config=payload["evaluator_config"], parameters=payload["parameters"], source_kind="runtime_registry")
    strategy = {"strategy_key": payload["strategy_key"], "current_version": payload["version"], "version_hash": version_hash, "content_hash": content_hash,
                "source_kind": "runtime_registry", "evaluator_type": payload["evaluator_type"], "enabled": True, "version_integrity_valid": True,
                "current_status": "SHADOW", "parameters": payload["parameters"], "evaluator_config": payload["evaluator_config"]}
    from server.engine.strategy_center import _research_execution_context
    snapshot = {"trade_date": "2026-11-20", "run_uid": "c" * 32, "stock_count": len(raw_rows),
                "decision_at": "2026-11-20 15:35:00", "scored_rows": raw_rows}
    receipt = {"trade_date": "2026-11-20", "run_uid": "c" * 32,
               "score_snapshot": {"payload_sha256": "d" * 64}}
    context = _research_execution_context(None, {"trade_date": "2026-11-20",
        "recommendation_rows": [], "market": {}, "configs": {}, "metrics": {}}, source=(receipt, snapshot))
    assert len(context["recommendation_rows"]) == 3  # The formal pool is empty, not the market universe.
    batch = adapters.execute_dynamic_adapter_candidate_batch(strategy, context)
    assert batch["receipt"]["candidate_count"] == 1
    assert batch["signals"][0]["stock_code"] == "000001"
    assert batch["signals"][0]["real_order_authority"] is False
    strategy["evaluator_config"]["autonomous_research"]["proposed_at"] = "2026-11-21 20:00:00"
    with pytest.raises(ValueError, match="禁止回填"):
        adapters.execute_dynamic_adapter_candidate_batch(strategy, context)


def test_model_result_reuses_one_durable_request_after_caller_restart(rule, raw_rows, tmp_path, monkeypatch):
    from server.ai_bridge import research as bridge
    from server.ai_bridge.schema import metadata
    engine = create_engine(f"sqlite:///{tmp_path / 'bridge.db'}", connect_args={"check_same_thread": False})
    metadata.create_all(engine)
    monkeypatch.setitem(research.POLICY, "generation_seconds", 5)
    rows, market = feature_frame(raw_rows, "2026-11-20")
    packet = {"trade_date": "2026-11-20", "decision_known_at": "2026-11-21 20:00:00",
              "feature_catalog": feature_catalog(rows, market), "market": market, "previous_research": []}
    response = {"summary": "仅为确定性单元测试响应", "proposals": [{"name": "测试规则", "thesis": "测试假设",
        "applicability": "测试弱市", "invalidations": "测试条件失效", "source_candidate_ids": [], "rule": rule}]}
    request_id, failures = str(uuid4()), []
    def test_provider():
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                claimed = bridge.claim_research(engine, worker_id="unit-test-provider")
                if not claimed:
                    time.sleep(0.02)
                    continue
                payload = claimed["payload"]
                raw = json.dumps(response, ensure_ascii=False)
                receipt = {"source": "codex_gpt", "request_id": request_id, "model": "TEST_ONLY",
                           "input_sha256": payload["input_sha256"], "rules_sha256": payload["rules_sha256"],
                           "raw_sha256": hashlib.sha256(raw.encode()).hexdigest()}
                bridge.complete_research(engine, request_id=request_id, worker_id="unit-test-provider", claim_generation=1,
                                         status="completed", raw_response=raw, provider_receipt=receipt)
                return
            raise TimeoutError("unit test request not claimed")
        except BaseException as exc:
            failures.append(exc)
    thread = threading.Thread(target=test_provider)
    thread.start()
    try:
        first = research.generate_proposals(packet, engine=engine, request_id=request_id)
        thread.join(timeout=5)
        assert not thread.is_alive() and not failures
        second = research.generate_proposals(packet, engine=engine, request_id=request_id)
        assert first == second
        with engine.connect() as c:
            assert c.execute(text("SELECT COUNT(*) FROM st_ai_bridge_job")).scalar() == 1
            assert c.execute(text("SELECT attempts FROM st_ai_bridge_job")).scalar() == 1
    finally:
        thread.join(timeout=5)
        engine.dispose()


def test_unfinished_validation_keeps_its_checkpoint_and_does_not_register(ledger, monkeypatch, rule):
    rule["entry_all"][0]["field"] = "technical_score"
    state = {"schema": research.SCHEMA, "run_id": "a" * 64, "trade_date": "2026-11-20", "stage": "VALIDATE",
             "analysis_run_uid": "b" * 32, "analysis_payload_hash": "c" * 64, "status": "NOT_STARTED",
             "completed_units": 1, "total_units": 3,
             "proposals": [{"name": "测试假设", "rule": rule, "validation": {"status": "NOT_STARTED"}, "registration": {"status": "NOT_STARTED"}}]}
    monkeypatch.setattr(research, "_validate_historical", lambda *args: {
        "status": "RUNNING", "current_unit": "SIGNALS:2026-08-01", "cursor": 3, "completed_units": 3, "total_units": 260})
    with ledger.connect() as c:
        result = research._step(c, state, research._owner(c))
        readback = research._read_states(c)[0]
    assert result["stage"] == "VALIDATE"
    assert result["completed_units"] == 1
    assert readback["proposals"][0]["validation"]["cursor"] == 3
    assert readback["proposals"][0]["registration"]["status"] == "NOT_STARTED"
    assert readback["status"] == "NOT_STARTED"


def test_resume_reads_next_partitions_and_reuses_the_durable_cursor(ledger, rule, monkeypatch):
    from server.engine import strategy_rule_backtest as backtest
    rule["entry_all"][0]["field"] = "technical_score"
    days = [(datetime(2026, 5, 1) + timedelta(days=i)).date().isoformat() for i in range(120)]
    with ledger.begin() as c:
        c.execute(text("CREATE TABLE si_trade_calendar (trade_date TEXT,trade_status INT)"))
    seen = []
    def published_partition(_connection, _state, _proposal, day, source):
        seen.append(day)
        return {"day": day, "signals": [], "publication_run_uid": source, "publication_payload_sha256": "e" * 64}
    monkeypatch.setattr(backtest, "_signals", published_partition)
    proposal = {"name": "测试规则", "rule": rule, "rule_hash": "d" * 64,
                "validation": {"status": "NOT_STARTED"}, "registration": {"status": "NOT_STARTED"}}
    state = {"schema": research.SCHEMA, "run_id": "a" * 64, "trade_date": days[-1], "stage": "VALIDATE",
             "analysis_run_uid": "b" * 32, "analysis_payload_hash": "c" * 64, "status": "NOT_STARTED",
             "decision_known_at": "2026-11-21 20:00:00", "completed_units": 1, "total_units": 3, "proposals": [proposal]}
    inventory = (days, {day: "f" * 32 for day in days})
    monkeypatch.setattr(research, "_historical_inventory", lambda *_: inventory)
    with ledger.connect() as c:
        owner = research._owner(c)
        research._step(c, state, owner)
        resumed = research._read_states(c)[0]
        research._step(c, resumed, owner)
        assert research._read_states(c)[0]["proposals"][0]["validation"]["cursor"] == 6
        assert c.execute(text("SELECT COUNT(*) FROM st_strategy_governance_audit WHERE entity_type='AUTO_REPLAY_PART'")).scalar() == 6
    assert seen == days[:6]


def test_schema_diagnostic_retains_errno_without_sql_or_credentials():
    from sqlalchemy.exc import OperationalError
    from tools.check_schema_expected import collect_schema_guard
    def unavailable(_engine):
        raise OperationalError("SELECT secret_column FROM private", {}, Exception(2013, "private connection details"))
    report = collect_schema_guard(object(), validators=(("source", unavailable),))
    assert report["checks"]["source"]["database_errno"] == 2013
    assert report["status"] == "MIGRATION_REQUIRED"
    assert "private" not in json.dumps(report) and "secret" not in json.dumps(report)


def test_literature_cutoff_and_latest_batch_are_frozen_in_experiment_identity(monkeypatch, raw_rows):
    base = {'candidate_id': 'a'*64, 'source_published_date': '2026-11-23',
            'batch_published_at': '2026-11-27 04:00:00', 'qmt_feasibility': 'ADAPTATION_REQUIRED', 'priority': 1}
    older = {**base, 'candidate_id': 'b'*64, 'batch_published_at': '2026-11-20 04:00:00'}
    later = {**base, 'candidate_id': 'c'*64, 'batch_published_at': '2026-11-27 19:00:00'}
    unpublished = {**base, 'candidate_id': 'd'*64, 'source_published_date': '2026-11-28'}
    monkeypatch.setattr(research, 'load_quant_research_candidates', lambda *_a, **_k: {
        'candidates': [older, later, unpublished, base]})
    frozen = research._research_candidates(None, '2026-11-27 18:00:00')
    assert frozen == [base]
    rows, market = feature_frame(raw_rows, '2026-11-20')
    original = research.research_input_identity(rows, market, '2026-11-20')
    applied = research.research_input_identity(rows, market, '2026-11-20', research_candidates=frozen)
    assert original != applied
    assert applied == research.research_input_identity(list(reversed(rows)), market, '2026-11-20', research_candidates=frozen)


def test_generated_hypothesis_retains_frozen_paper_and_rejects_invented_citation(rule, raw_rows, monkeypatch):
    from types import SimpleNamespace
    from biz.review import market_decision
    rows, market = feature_frame(raw_rows, '2026-11-20')
    paper = {'candidate_id': 'a'*64, 'title': 'Frozen research', 'source_url': 'https://example.org/paper',
             'reproducibility_status': 'NOT_REPRODUCED', 'performance_metrics': {'sharpe': 'unavailable'}}
    packet = {'feature_catalog': feature_catalog(rows, market), 'research_candidates': [paper]}
    output = {'summary': '新假设', 'proposals': [{'name': '新假设', 'thesis': '只借鉴机制', 'applicability': '弱市',
        'invalidations': '需独立样本外验证', 'source_candidate_ids': [paper['candidate_id']], 'rule': rule}]}
    monkeypatch.setattr(market_decision, '_call_codex', lambda *_a, **_k: SimpleNamespace(
        raw_response=json.dumps(output), provider_receipt={'test': True}))
    result = research.generate_proposals(packet, engine=None, request_id='test')
    proposed = result['proposals'][0]
    assert proposed['research_sources'] == [paper]
    assert proposed['literature_application'] == 'ADAPTED_HYPOTHESIS'
    assert proposed['validation'] == {'status': 'NOT_STARTED'}
    assert proposed['research_sources'][0]['reproducibility_status'] == 'NOT_REPRODUCED'
    output['proposals'][0]['source_candidate_ids'] = ['b'*64]
    with pytest.raises(ValueError, match='未冻结'):
        research.generate_proposals(packet, engine=None, request_id='test')
    output['proposals'][0]['source_candidate_ids'] = [paper['candidate_id'], paper['candidate_id']]
    with pytest.raises(ValueError, match='重复引用'):
        research.generate_proposals(packet, engine=None, request_id='test')


def test_proposal_schema_excludes_openai_unsupported_unique_items():
    def walk(node):
        if isinstance(node, dict):
            assert 'uniqueItems' not in node
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)
    walk(research.proposal_schema())


def test_failed_generate_rearms_once_on_schema_change_with_fresh_request_id(ledger, monkeypatch):
    old_req = '48300e71-e360-5736-bac1-4cdc9862b379'
    now = research.now_shanghai()
    state = {'schema': research.SCHEMA, 'run_id': 'a' * 64, 'trade_date': '2026-12-04',
             'analysis_run_uid': 'b' * 32, 'analysis_payload_hash': 'c' * 64,
             'decision_known_at': now.isoformat(sep=' '), 'created_at': now.isoformat(sep=' '),
             'updated_at': now.isoformat(sep=' '), 'deadline_at': (now + timedelta(hours=24)).isoformat(sep=' '),
             'stage': 'GENERATE', 'status': 'FAILED', 'step_status': 'FAILED',
             'provider_attempted': True, 'provider_request_id': old_req, 'proposals': [],
             'research_candidates': [], 'completed_units': 0, 'total_units': 1}
    with ledger.connect() as c:
        c.connection.driver_connection.create_function('GET_LOCK', 2, lambda *_: 1)
        c.connection.driver_connection.create_function('RELEASE_LOCK', 1, lambda *_: 1)
        c.execute(text('CREATE TABLE si_trade_calendar(trade_date TEXT,trade_status INT)'))
        research._checkpoint(c, state, research._owner(c))
    monkeypatch.setattr(research, 'authoritative_closed_trade_date', lambda *_a, **_k: '2026-12-04')
    monkeypatch.setattr(research, 'load_published_analysis_receipt', lambda *_a, **_k: {
        'run_uid': 'b' * 32, 'score_snapshot': {'payload_sha256': 'c' * 64}})
    seen = []

    def fail_once(conn, current, owner):
        seen.append((current['provider_request_id'], current['provider_attempted'], current.get('proposal_schema_sha256')))
        raise RuntimeError('simulated second failure under updated schema')

    monkeypatch.setattr(research, '_step', fail_once)
    first = research.research_tick(ledger)
    assert first['status'] == 'FAILED'
    assert len(seen) == 1
    new_req, attempted, schema_sha = seen[0]
    assert new_req != old_req and attempted is False and len(schema_sha) == 64
    second = research.research_tick(ledger)
    assert second['status'] == 'FAILED' and second.get('reused') is True
    assert len(seen) == 1


def test_price_signals_phase_checkpoints_before_step_deadline(ledger, rule, monkeypatch):
    from server.engine import strategy_price_backtest as price
    import pandas as pd
    dates = [d.date().isoformat() for d in pd.bdate_range('2026-06-01', periods=24)]
    raw = [{'stock_code': '000001', 'trade_date': day, 'open': 10, 'pre_close': 10, 'close': 10.1,
            'high': 10.2, 'low': 9.9, 'amount': 1e8, 'volume': 1e7} for day in dates]
    monkeypatch.setattr(price, '_input_parts', lambda *_: {})
    monkeypatch.setattr(price, '_partitions', lambda *_: {})
    monkeypatch.setattr(price, '_read_bars', lambda *_: raw)
    ticks = iter([0.0, 200.0])
    monkeypatch.setattr(price.time, 'monotonic', lambda: next(ticks, 200.0))
    monkeypatch.setattr(price, '_identity_rows', lambda *_: ({}, {'status': 'UNAVAILABLE'}))
    proposal = {'strategy_key': 'test1', 'version': 'v1', 'name': 'fixture', 'rule': rule,
                'rule_hash': '1' * 64, 'validation': {'status': 'NOT_STARTED'}, 'registration': {'status': 'COMPLETE'}}
    campaign = {'run_id': 'a' * 64, 'rule_hash': 'b' * 64, 'contract': 'c' * 64, 'phase': 'SIGNALS',
                'status': 'RUNNING', 'cursor': 0, 'sessions': dates[20:], 'input_sessions': dates,
                'warmup_count': 20, 'knowledge_cutoff': '2026-12-05 18:00:00', 'requested_at': '2026-12-05 18:00:00',
                'groups': [], 'completed_units': 0, 'total_units': 52}
    state = {'proposal_generated_at': '2026-12-05 18:00:00'}
    with ledger.connect() as c:
        updated, events = price.advance_replay(c, state, [proposal], campaign)
    assert updated['phase'] == 'SIGNALS'
    assert updated['cursor'] == 1
    assert updated['completed_units'] == 1
    assert updated['current_unit'] == '历史选股 ' + dates[20]
    assert len(events) == 1


def test_mysql_audit_state_and_retry_reads_force_entity_index():
    from types import SimpleNamespace
    from server.engine import strategy_native_control as control

    seen = []

    class FakeResult:
        def mappings(self):
            return self

        def all(self):
            return []

        def __iter__(self):
            return iter([])

    class FakeMySQLConn:
        dialect = SimpleNamespace(name='mysql')

        def execute(self, stmt, params=None):
            seen.append(str(stmt))
            return FakeResult()

    conn = FakeMySQLConn()
    assert research._read_states(conn) == []
    assert control.read_requests(conn) == []
    assert len(seen) == 2
    assert 'FORCE INDEX (idx_strategy_governance_audit_type_created)' in seen[0]
    assert 'ORDER BY created_at DESC,entity_key DESC LIMIT :page_size' in seen[0]
    assert seen[1].count('FORCE INDEX (idx_strategy_governance_audit_entity)') == 2


def test_newly_proposed_research_rule_awaits_forward_session_without_blocking_governance(monkeypatch, rule):
    from server.engine import strategy_center as sc
    from server.engine import strategy_governance as sg

    strategy = {
        "strategy_key": "auto_cd3cf2d8d75aa89d05b7c81e",
        "current_version": "research-rule-v1:cd3cf2d8d75aa89d05b7c81e",
        "version_hash": "a" * 64,
        "source_kind": "runtime_registry",
        "evaluator_type": "declarative_daily_research",
        "enabled": True,
        "current_status": "SHADOW",
        "parameters": {"rule_spec": rule, "max_holding_days": 5, "label_horizon_days": 5},
        "evaluator_config": {
            "autonomous_research": {"proposed_at": "2026-12-10 07:44:17"},
        },
        "execution_adapter": {
            "status": "RESEARCH_READY",
            "status_label": "研究就绪",
            "reason": "ok",
            "executable": True,
            "execution_binding_hash": "b" * 64,
            "artifact_sha256": "c" * 64,
            "cost_model_hash": "d" * 64,
            "funding_pipeline_ready": False,
        },
    }
    monkeypatch.setattr(sg, "load_registry", lambda: [strategy])
    monkeypatch.setattr(sc, "current_bound_sql_connection", lambda: object())
    monkeypatch.setattr(
        sc, "_dynamic_shadow_trade_session_ordinal", lambda _conn, *, trade_date: 4113,
    )
    monkeypatch.setattr(
        "server.engine.shadow_capacity_queue.capacity_queue_for_run",
        lambda *_args, **_kwargs: {
            "selected": {},
            "inventories": [{"strategy_key": strategy["strategy_key"], "capacity_status": "CANDIDATE_SUPPLY_INSUFFICIENT"}],
            "authorized_plan_ids": [],
            "queue_hash": "e" * 64,
        },
    )
    called = []
    monkeypatch.setattr(
        "server.engine.strategy_execution_adapters.execute_dynamic_adapter_candidate_batch",
        lambda *_args, **_kwargs: called.append(True),
    )

    for trade_date in ("2026-12-09", "2026-12-10"):
        signals, statuses = sc._dynamic_execution_signals(
            trade_date=trade_date,
            recommendation_rows=[],
            market={"trade_date": trade_date},
            configs={},
            metrics={},
            persist_receipts=True,
        )
        assert not called
        assert signals == []
        assert len(statuses) == 1
        assert statuses[0]["status"] == "AWAITING_FORWARD_SESSION"
        assert statuses[0]["proposed_at"] == "2026-12-10 07:44:17"
        assert statuses[0]["run_receipt_valid"] is False

        pub_proof = {
            "schema": "probiga.strategy-candidate-publication-proof.v1",
            "status": "COMPLETED",
            "trade_date": trade_date,
            "publisher_run_uid": "f" * 32,
            "source_row_count": 0,
            "decision_known_at": f"{trade_date}T18:00:00",
            "reason": "ok",
        }
        source = sc._candidate_source_contract(
            trade_date, [], [], dynamic_adapter_statuses=statuses, fixed_publication_proof=pub_proof,
        )
        assert source["status"] == "COMPLETED"
        assert source["query_completed"] is True

        ready, reason = sg.governance_input_ready({
            "source_status": "fresh",
            "is_stale": False,
            "trade_date": trade_date,
            "data_date": trade_date,
            "candidates": [],
            "candidate_source": source,
            "dynamic_adapter_statuses": statuses,
        })
        assert ready is True, reason

        # Fail closed if an awaiting rule claims to emit candidates or is spoofed past its proposal date.
        bad_ready, _ = sg.governance_input_ready({
            "source_status": "fresh",
            "is_stale": False,
            "trade_date": trade_date,
            "data_date": trade_date,
            "candidates": [{"stock_code": "000001", "dominant_strategy": strategy["strategy_key"]}],
            "candidate_source": {**source, "candidate_count": 1, "candidate_identity": ["000001"]},
            "dynamic_adapter_statuses": statuses,
        })
        assert bad_ready is False

    # Past proposal date (2026-12-11 > 2026-12-10), AWAITING_FORWARD_SESSION must NOT bypass receipt validation.
    assert sg.is_awaiting_forward_research_item(statuses[0], "2026-12-11") is False
    next_day_proof = {
        "schema": "probiga.strategy-candidate-publication-proof.v1",
        "status": "COMPLETED",
        "trade_date": "2026-12-11",
        "publisher_run_uid": "f" * 32,
        "source_row_count": 0,
        "decision_known_at": "2026-12-11T18:00:00",
        "reason": "ok",
    }
    next_day_source = sc._candidate_source_contract(
        "2026-12-11", [], [], dynamic_adapter_statuses=statuses, fixed_publication_proof=next_day_proof,
    )
    assert next_day_source["status"] == "INCOMPLETE"


def test_governance_orchestrator_incident_log_includes_safe_code_location(caplog):
    from server.engine import strategy_governance_orchestrator as orch

    try:
        raise ValueError("secret://user:pass@host/db")
    except ValueError as exc:
        with caplog.at_level("ERROR", logger=orch.logger.name):
            orch._log_incident(level="error", stage="GOVERNANCE_PROGRAM", exc=exc)
    assert any(
        "code_location=test_autonomous_strategy_research.py:" in rec.message
        and "secret://" not in rec.message
        for rec in caplog.records
    )
