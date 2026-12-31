"""Digest-bound research reports and the read-only cockpit's profit diagnostics."""
import hashlib
import json
from datetime import date, timedelta
from pathlib import Path
import shutil
import subprocess

import pytest
from sqlalchemy import create_engine, text

from server.engine import selection_study, solo_cockpit

ROOT = Path(__file__).resolve().parents[1]
BASE = ("W1", "W2", "W3", "W4", "W4_LOCK", "COMBO3", "COMBO4")


def _rows(*extra):
    return [dict(strategy=name, cost_bps=cost, trades=3, open_positions=0, missing=0, return_pct=2.0,
                 max_drawdown_pct=4.5, best_pnl_cny=1250., ex_best_pct=-.5, eligible_days=35,
                 decision_days=40, confidential="omit this")
            for cost in (25, 50, 100) for name in (*BASE, *extra)]


def _report():
    dates = [(date(2025, 1, 1)+timedelta(days=i)).isoformat() for i in range(121)]
    return dict(mode="HISTORICAL_REPLAY", request=dict(capital=50000, end=dates[-1], history_from=2025),
                dates=dates, checks=dict(cash=True, positions=True, causality=True, coverage=False,
                                         out_of_sample=False),
                policies={"JOINT": dict(weight=.35, stop=.07, days=20, take=None)},
                summary=_rows("JOINT"), recent_summary=_rows("JOINT"),
                first40_summary=_rows("JOINT"), middle40_summary=_rows("JOINT"))


def _read(tmp_path, monkeypatch, report):
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path))
    uid = hashlib.sha256(json.dumps(report["request"], sort_keys=True).encode()).hexdigest()[:32]
    folder = tmp_path / "causal-research" / uid
    folder.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(report).encode()
    (folder / "replay.json").write_bytes(raw)
    engine = create_engine("sqlite://")
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE st_job_v2(job_type TEXT, job_id TEXT, status TEXT, "
                              "result_ref TEXT, finished_at TEXT)"))
            conn.execute(text("INSERT INTO st_job_v2 VALUES ('CAUSAL_REPLAY', :id, 'COMPLETED', :hash, "
                              "'2025-05-02 10:00:00')"), dict(id=uid, hash=hashlib.sha256(raw).hexdigest()))
        return solo_cockpit._replay_scorecard(engine)
    finally:
        engine.dispose()


def test_original_snapshot_remains_readable_after_new_hypotheses(tmp_path, monkeypatch):
    report = _report()
    policies = selection_study.policies()
    monkeypatch.setattr(selection_study, "policies", lambda: {**policies, "G_REVERT": {"days": 5}})
    for item in report["summary"]:
        item.pop("best_pnl_cny")
        item.pop("ex_best_pct")
    card = _read(tmp_path, monkeypatch, report)
    assert card["status"] == "COMPLETE" and len(card["summary"]) == 8*3
    assert card["summary"][0]["return_pct"] == 2
    assert card["summary"][0]["ex_best_pct"] is card["summary"][0]["best_pnl_cny"] is None
    assert card["recent_summary"][0]["ex_best_pct"] == -.5
    assert card["recent_summary"][0]["best_pnl_cny"] == 1250
    assert "omit this" not in json.dumps(card) and "policies" not in card

    # Original seven accounts had neither an expanded policy snapshot nor the new diagnostics.
    report.pop("policies")
    report["request"].pop("history_from")
    for field in ("summary", "recent_summary", "first40_summary", "middle40_summary"):
        report[field] = [r for r in report[field] if r["strategy"] in BASE]
    assert len(_read(tmp_path, monkeypatch, report)["summary"]) == 21


@pytest.mark.parametrize("change", ["missing_fixed", "missing_policy", "missing_cost", "duplicate",
                                     "extra_strategy", "unknown_snapshot", "no_snapshot", "bad_snapshot"])
def test_archive_requires_exact_known_grid(tmp_path, monkeypatch, change):
    report = _report()
    if change == "missing_fixed":
        report["summary"] = [r for r in report["summary"] if r["strategy"] != "W2"]
    elif change == "missing_policy":
        report["recent_summary"] = _rows()
    elif change == "missing_cost":
        report["first40_summary"].pop()
    elif change == "duplicate":
        report["middle40_summary"][0] = report["middle40_summary"][1]
    elif change == "extra_strategy":
        report["summary"] = _rows("JOINT", "G_TREND")
    elif change == "unknown_snapshot":
        report["policies"]["UNRECOGNIZED"] = {}
        for field in ("summary", "recent_summary", "first40_summary", "middle40_summary"):
            report[field] = _rows("JOINT", "UNRECOGNIZED")
    elif change == "no_snapshot":
        report.pop("policies")
    else:
        report["policies"]["JOINT"] = None
    assert _read(tmp_path, monkeypatch, report) == {"status": "BLOCKED"}


@pytest.mark.parametrize("change", [dict(missing=1), dict(open_positions=1), dict(trades=0),
                                    dict(return_pct=None), dict(ex_best_pct=None), dict(best_pnl_cny=None)])
def test_missing_or_open_trade_diagnostics_unknown(change):
    rows = _rows()
    rows[0].update(change)
    row = solo_cockpit._report_rows(rows)[0]
    assert row["ex_best_pct"] is None and row["best_pnl_cny"] is None


@pytest.mark.parametrize("change", [dict(best_pnl_cny=-50.), dict(best_pnl_cny=True),
                                    dict(ex_best_pct=float("nan")), dict(ex_best_pct=-.49)])
def test_invalid_or_unreconciled_contribution_rejected(change):
    rows = _rows()
    rows[0].update(change)
    with pytest.raises(ValueError):
        solo_cockpit._report_rows(rows)


def test_account_filter_and_recomputed_cash_require_both_costs(tmp_path,monkeypatch):
    report = _report()
    report["excluded_buy_prefixes"] = ["688"]
    rerun = [row for row in report["summary"] if row["strategy"] == "W1" and row["cost_bps"] in (50,100)]
    rerun[0].update(best_pnl_cny=500., ex_best_pct=1.)
    report["without_winner_summary"] = [dict(row, omitted_entry=["private"]) for row in rerun]
    card = _read(tmp_path, monkeypatch, report)
    assert card["excluded_buy_prefixes"] == ["688"]
    assert len(card["without_winner_summary"]) == 2 and "private" not in json.dumps(card)
    report["without_winner_summary"].pop()
    assert _read(tmp_path, monkeypatch, report)["status"] == "BLOCKED"


def test_cockpit_displays_counterexample_zero_and_unknown():
    rows = _rows()
    rows[1].update(return_pct=-1.5, best_pnl_cny=0., ex_best_pct=-1.5)
    rows[2].update(open_positions=1)
    rows[3].pop("best_pnl_cny")
    data = dict(status="COMPLETE", summary=solo_cockpit._report_rows(rows)[:4], checks={},
                excluded_buy_prefixes=["688"], without_winner_summary=rows[:1],
                period="2026", trading_days=40, review_status="NOT_STARTED")
    html = _render(data)
    assert "后续仓位保持不变" in html and "扣除后不再盈利" in html
    assert "排除 688" in html and "重算收益" in html
    assert "1250.00" in html and "-0.50%" in html
    assert "<td>0.00</td>" in html and html.count("<td>未知</td>") == 4
    assert "仍有持仓" in html and "报告未提供反证" in html
    assert "未提供完整的三笔盈利压力测试" in html


def _render(data):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required for the cockpit rendering check")
    script = """
const payload = JSON.parse(require('fs').readFileSync(0, 'utf8'));
global.window = {};
global.document = {createElement: () => ({get firstChild(){return this.innerHTML;}})};
global.fetch = async () => ({json: async () => ({backtest_scorecard:payload})});
require('./server/static/js/solo-cockpit.js');
window.SoloCockpit.mountBacktestScorecard({
  querySelector: () => null,
  insertBefore: html => process.stdout.write(html)
}).catch(e => {console.error(e); process.exitCode=1;});
"""
    return subprocess.run([node, "-e", script], cwd=ROOT, input=json.dumps(data), encoding="utf8",
                          capture_output=True, check=True, timeout=10).stdout


def _stress_report():
    report = _report()
    report["checks"].update(cash=False, positions=False, causality=False)
    report["excluded_buy_prefixes"] = ["688"]
    report["policies"] = {"C_TIME":{}, "CT_CONFIRM":{}}
    for field in ("summary", "first40_summary", "middle40_summary", "recent_summary"):
        report[field] = _rows(*report["policies"])
    for r in report["summary"]:
        r.update(trades=24, h1_trades=12, h2_trades=12, h1_return_pct=5., h2_return_pct=5.,
                 return_pct=10.25, best_pnl_cny=2000., ex_best_pct=6.25,
                 top3_count=3, top3_pnl_cny=5000., ex_top3_pct=.25, max_drawdown_pct=10.)
        if r["strategy"] == "C_TIME":
            r.update(top3_pnl_cny=5125., ex_top3_pct=0.)
    report["without_winner_summary"] = [dict(r, omitted_entry="omit this")
                                         for r in report["summary"] if r["cost_bps"] >= 50]
    report["without_top3_summary"] = [
        dict(r, trades=17, h1_trades=5, omitted_count=2, blocked_count=1, unreached_count=0,
             omitted_entries=["omit this"] * 3, omission_reasons=["omit this"] * 3)
        for r in report["summary"] if r["cost_bps"] == 100]
    return report


def test_screen_is_per_book_and_never_a_strategy_approval(tmp_path, monkeypatch):
    report = _stress_report()
    main = {r["strategy"]:r for r in report["summary"] if r["cost_bps"] == 100}
    reruns = {r["strategy"]:r for r in report["without_top3_summary"]}
    main["W2"]["max_drawdown_pct"] = 10.000001
    main["W3"].update(h1_return_pct=0., h2_return_pct=10.25)
    main["W4"].update(h1_trades=0, h2_trades=24, h1_return_pct=None)
    reruns["W4_LOCK"]["max_drawdown_pct"] = 10.000001
    reruns["COMBO3"].update(return_pct=0., best_pnl_cny=2000., ex_best_pct=-4.,
                            h1_return_pct=0., h2_return_pct=0., ex_top3_pct=-10.)
    reruns["COMBO4"].update(missing=1, top3_count=None, top3_pnl_cny=None, ex_top3_pct=None,
                            omitted_count=1, blocked_count=1, unreached_count=1,
                            h1_return_pct=None, h2_return_pct=None)
    report["without_top3_summary"].reverse()
    card = _read(tmp_path, monkeypatch, report)
    assert card["status"] == "COMPLETE"
    assert card["stress_100"] == {"W1":"PASS", "W2":"FAIL", "W3":"FAIL", "W4":"UNKNOWN",
                                   "W4_LOCK":"FAIL", "COMBO3":"FAIL", "COMBO4":"UNKNOWN",
                                   "C_TIME":"FAIL", "CT_CONFIRM":"PASS"}
    assert len(card["without_winner_summary"]) == 18 and len(card["without_top3_summary"]) == 9
    assert card["performance_conclusion"] == "UNKNOWN"
    assert not card["funding_eligible"] and not card["real_order_authority"]
    assert "omit this" not in json.dumps(card)
    html = _render(card)
    assert "历史数值达标 2 组，未达标 5 组，未知 2 组" in html
    assert "17 笔 · 小样本" in html and "2 / 1 / 0" in html and "1 / 1 / 1" in html
    assert "因缺口未触及目标买单" in html
    assert "09:32" in html and "单边滑点 0.50%" in html and "过拟合" in html


@pytest.mark.parametrize("bad", [{"top3_pnl_cny":4500.}, {"top3_count":2}, {"h1_trades":False},
                                 {"h1_return_pct":3.}, {"omitted_count":0}, {"blocked_count":0},
                                 {"unreached_count":False}, {"unreached_count":1, "blocked_count":0},
                                 {"unreached_count":-1, "blocked_count":2},
                                 {"h2_return_pct":float("nan")}, {"cost_bps":50}])
def test_contradictory_top_three_evidence_is_rejected(tmp_path, monkeypatch, bad):
    report = _stress_report()
    report["without_top3_summary"][0].update(bad)
    assert _read(tmp_path, monkeypatch, report) == {"status":"BLOCKED"}


def test_short_positive_history_is_unknown_and_c_time_requires_control(tmp_path, monkeypatch):
    report = _stress_report()
    row = next(r for r in report["summary"] if r["strategy"] == "W1" and r["cost_bps"] == 100)
    row.update(top3_count=2, top3_pnl_cny=None, ex_top3_pct=None)
    report["without_top3_summary"].pop(0)
    assert _read(tmp_path, monkeypatch, report)["stress_100"]["W1"] == "UNKNOWN"
    report["without_top3_summary"] = [r for r in report["without_top3_summary"] if r["strategy"] != "C_TIME"]
    assert _read(tmp_path, monkeypatch, report) == {"status":"BLOCKED"}


def test_known_adverse_evidence_precedes_small_sample_but_not_gaps_or_open_positions(tmp_path, monkeypatch):
    report = _stress_report()
    main = {r["strategy"]:r for r in report["summary"] if r["cost_bps"] == 100}
    for r in main.values():
        r.update(trades=5, h1_trades=5, h2_trades=None, h2_return_pct=None,
                 h1_return_pct=10.25, top3_count=2, top3_pnl_cny=None, ex_top3_pct=None)
    report["without_top3_summary"] = []
    main["W1"].update(return_pct=-3., h1_return_pct=None, ex_best_pct=-7.)
    main["W2"]["max_drawdown_pct"] = 35.
    main["W3"]["h1_return_pct"] = 0.
    main["W4"].update(top3_count=3, top3_pnl_cny=5125., ex_top3_pct=0.)
    for name, reason in (("COMBO3","missing"), ("COMBO4","open_positions")):
        main[name].update({reason:1}, max_drawdown_pct=35., h1_return_pct=None, top3_count=None,
                          best_pnl_cny=None, ex_best_pct=None)
    card = _read(tmp_path, monkeypatch, report)
    assert card["stress_100"] == {name:"FAIL" if name in ("W1","W2","W3","W4") else "UNKNOWN"
                                   for name in main}


def test_gap_in_c_time_rerun_takes_priority_over_static_failure(tmp_path, monkeypatch):
    report = _stress_report()
    row = next(r for r in report["without_top3_summary"] if r["strategy"] == "C_TIME")
    row.update(missing=1, omitted_count=1, blocked_count=0, unreached_count=2,
               top3_count=None, top3_pnl_cny=None, ex_top3_pct=None, h1_return_pct=None, h2_return_pct=None)
    card = _read(tmp_path, monkeypatch, report)
    assert card["stress_100"]["C_TIME"] == "UNKNOWN"


def _half_report():
    report = _stress_report()
    for field in ("recent_summary", "first40_summary", "middle40_summary"):
        report[field] = [dict(row) for row in report["summary"]]
    for field in ("summary", "recent_summary", "first40_summary", "middle40_summary",
                  "without_winner_summary", "without_top3_summary"):
        rows = report[field]
        for name in ("CT_GREEN", "CT_TAKE"):
            report["policies"][name] = {}
            rows.extend(dict(r, strategy=name) for r in rows if r["strategy"] == "W1")
        for r in rows:
            r.update(h1_start_equity=50000., h2_start_equity=52500., cross_half_position=False,
                     h1_top3_count=3, h1_top3_pnl_cny=2400., h1_ex_top3_pct=.2,
                     h2_top3_count=3, h2_top3_pnl_cny=2600., h2_ex_top3_pct=round(5.-2600/525,6))
    report["without_half_top3_summary"] = [
        dict(r, omitted_count=5, blocked_count=1, omitted_entries=["omit this"] * 6,
             omission_reasons=["omit this"] * 6) for r in reversed(report["without_top3_summary"])]
    return report


def _crossing(row):
    row["cross_half_position"] = True
    for half in ("h1", "h2"):
        row.update({half+k:None for k in ("_top3_count","_top3_pnl_cny","_ex_top3_pct")})


def test_halves_separate_static_deduction_and_two_replayed_paths(tmp_path, monkeypatch):
    report = _half_report()
    full = {r["strategy"]:r for r in report["summary"] if r["cost_bps"] == 100}
    three = {r["strategy"]:r for r in report["without_top3_summary"]}
    six = {r["strategy"]:r for r in report["without_half_top3_summary"]}
    # Removing the year's three winners can hurt H1 more than removing six orders.
    three["CT_GREEN"].update(h1_return_pct=0., h2_return_pct=10.25, h2_start_equity=50000.,
                             h1_ex_top3_pct=-4.8, h2_ex_top3_pct=5.05)
    full["CT_TAKE"].update(h2_top3_pnl_cny=2625., h2_ex_top3_pct=0.)
    full["C_TIME"].update(h1_top3_pnl_cny=2600., h1_ex_top3_pct=-.2)
    six["W1"].update(h2_return_pct=0., h1_return_pct=10.25, h2_start_equity=55125.,
                     h1_ex_top3_pct=5.45, h2_ex_top3_pct=round(-2600/551.25,6))
    six["W2"]["max_drawdown_pct"] = 10.000001
    _crossing(six["W3"])
    _crossing(full["W4"])
    del six["W4"]
    full["COMBO3"].update(h1_top3_count=2, h1_top3_pnl_cny=None, h1_ex_top3_pct=None)
    del six["COMBO3"]
    report["without_half_top3_summary"] = list(six.values())
    card = _read(tmp_path, monkeypatch, report)
    assert card["status"] == "COMPLETE"
    assert card["stress_100"]["W2"] == card["stress_100"]["CT_TAKE"] == "PASS"
    assert card["half_stress_100"] == {
        "CT_GREEN":"PASS", "C_TIME":"FAIL", "CT_TAKE":"FAIL", "W1":"FAIL", "W2":"FAIL",
        "W3":"UNKNOWN", "W4":"UNKNOWN", "W4_LOCK":"PASS", "COMBO3":"UNKNOWN", "COMBO4":"PASS",
        "CT_CONFIRM":"PASS"}
    assert "omit this" not in json.dumps(card)
    html = _render(card)
    assert "各半年扣除三笔" in html and "跳过全年前三笔后收益" in html
    assert "半年小样本" in html and "跨半年持仓" in html and "5 / 1 / 0" in html
    assert "2600.00 元" in html and "仅 2 笔盈利" in html


@pytest.mark.parametrize("bad", [{"h2_start_equity":50000.}, {"h1_top3_count":False},
                                  {"h2_ex_top3_pct":-.2}, {"cross_half_position":True},
                                  {"cross_half_position":0}, {"h2_top3_pnl_cny":None},
                                  {"omitted_count":2}, {"unreached_count":1, "blocked_count":0}])
def test_half_diagnostics_reject_misbound_or_contradictory_evidence(tmp_path, monkeypatch, bad):
    report = _half_report()
    report["without_half_top3_summary"][0].update(bad)
    assert _read(tmp_path, monkeypatch, report) == {"status":"BLOCKED"}


def test_halves_require_controls_and_archived_reports_keep_original_scope(tmp_path, monkeypatch):
    report = _half_report()
    report["without_half_top3_summary"] = [r for r in report["without_half_top3_summary"]
                                           if r["strategy"] != "CT_GREEN"]
    assert _read(tmp_path, monkeypatch, report) == {"status":"BLOCKED"}
    card = _read(tmp_path, monkeypatch, _stress_report())
    assert "half_stress_100" not in card and "半年检验未知" in _render(card)
