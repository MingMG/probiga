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
    node = shutil.which("node")
    if not node:
        pytest.skip("Node is required for the cockpit rendering check")
    rows = _rows()
    rows[1].update(return_pct=-1.5, best_pnl_cny=0., ex_best_pct=-1.5)
    rows[2].update(open_positions=1)
    rows[3].pop("best_pnl_cny")
    data = dict(status="COMPLETE", summary=solo_cockpit._report_rows(rows)[:4], checks={},
                excluded_buy_prefixes=["688"], without_winner_summary=rows[:1],
                period="2026", trading_days=40, review_status="NOT_STARTED")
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
    html = subprocess.run([node, "-e", script], cwd=ROOT, input=json.dumps(data), encoding="utf8",
                          capture_output=True, check=True, timeout=10).stdout
    assert "后续仓位保持不变" in html and "扣除后不再盈利" in html
    assert "排除 688" in html and "重算收益" in html
    assert "1250.00" in html and "-0.50%" in html
    assert "<td>0.00</td>" in html and html.count("<td>未知</td>") == 4
    assert "仍有持仓" in html and "报告未提供反证" in html
