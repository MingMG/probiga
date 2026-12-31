"""Only deterministic fixtures. No broker, network, database or replay jobs."""
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from server.engine import registry_research as rr
from server.engine.strategy_price_backtest import technical_history
from server.engine.strategy_rule_language import feature_frame, select_rule_rows


def _bars(n=12, dates=67):
    days = pd.bdate_range("2026-01-05", periods=dates).strftime("%Y-%m-%d").tolist()
    codes = [f"{i:06d}" for i in range(n)]
    rng = np.random.default_rng(40)
    growth = 1 + rng.normal(.0035, .013, (dates, n))
    prices = 10*growth.cumprod(axis=0)
    frame = pd.DataFrame(dict(stock_code=np.tile(codes, len(days)), trade_date=np.repeat(days, n),
        open=prices.ravel(), close=prices.ravel(), high=prices.ravel()*1.02, low=prices.ravel()*.99,
        amount=rng.uniform(8e7, 3e8, prices.size), volume=np.full(prices.size, 1e7),
        pre_close=(prices/growth).ravel(), excluded=False, suspended=False))
    sectors = pd.DataFrame(dict(stock_code=codes, effective=days[-3], available=days[-2]+" 09:25:59",
                                value=["group" + str(j % 2) for j in range(n)]))
    return frame, days, codes, sectors


RULE = dict(schema="probiga.research-selection-rule.v1", holding_days=5, stop_loss_pct=4, top_n=3,
            entry_all=[dict(field="pct_20", op="gt", value=-100)], entry_any=[],
            market_all=[dict(field="market_breadth_pct", op="gte", value=0)],
            ranking=[dict(field="volatility_20", ascending=True, weight=2),
                     dict(field="relative_change_pct", ascending=False, weight=1),
                     dict(field="amount_ratio_20", ascending=False, weight=1)])


def test_warning_stock_cannot_take_a_rank_even_if_its_archive_name_looks_safe():
    frame, days, codes, _ = _bars()
    # Move into the confirmed 603389 warning and give it a dominant rank.
    close = frame.trade_date == days[-1]
    frame.loc[close & frame.stock_code.eq(codes[0]), "amount"] = 1e11
    frame.loc[frame.stock_code.eq(codes[0]), "stock_code"] = "603389"
    codes[0] = "603389"
    panel = rr._panel(frame, days, codes)
    assert panel["good"][-1,0] and not panel["allowed"][-1,0]
    rule = dict(RULE, top_n=1, ranking=[dict(field="amount_ratio_20", ascending=False, weight=1)])
    picks = rr._daily_rules(panel, len(days)-1, codes, {"example":rule}, {})
    assert len(picks["example"]) == 1 and picks["example"][0][0] != "603389"


def _sleeves():
    return {w: dict(strategy_key=k, parameters=dict(horizon_days=rr.REGISTRY_POLICIES[w]["days"],
                        default_risk_weight=1.),
                    evaluator_config=dict(shadow_trial_routing=dict(minimum_raw_score=.01,
                        allowed_forecast_statuses=["RESEARCH_ONLY_UNCALIBRATED", "PAPER_DISCOVERY_CANDIDATE"])))
            for k, w in rr._SLEEVES.items()}


def test_wide_history_matches_registered_price_rule_and_native_rank():
    frame, days, codes, _ = _bars()
    source = technical_history(frame)
    raw = source.loc[source.trade_date == days[-3]].to_dict("records")
    rows, market = feature_frame(raw, days[-3])
    expected = select_rule_rows(RULE, rows, market)
    actual = rr._daily_rules(rr._panel(frame, days, codes), len(days)-3, codes, {"A919": RULE}, {})
    assert actual["A919"] == [(r["stock_code"], r["research_rule_score"]) for r in expected]


def test_688_still_counts_for_market_breadth_and_cannot_be_the_only_candidate():
    frame, days, codes, _ = _bars(n=2)
    codes = ["600001", "688001.SH"]
    frame["stock_code"] = np.tile(codes, len(days))
    i = len(days) - 3
    panel = rr._panel(frame, days, codes)
    panel["change"][i] = [-.01, .01]
    rule = dict(RULE, market_all=[dict(field="market_breadth_pct", op="gte", value=50)])
    picks = rr._daily_rules(panel, i, codes, {"A919": rule}, {})
    assert [code for code, _ in picks["A919"]] == ["600001"]
    panel["good"][i, 0] = False
    assert not rr._daily_rules(panel, i, codes, {"A919": rule}, {})


def test_unbuyable_leaders_do_not_take_registered_or_v3_slots(monkeypatch):
    frame, days, _, sectors = _bars(n=60)
    monkeypatch.setattr(rr, "_registry", lambda engine: ([], {"A919": RULE}, _sleeves()))

    def evaluate():
        return rr.registry_signals(None, frame, days, sectors, None, days[-2], days[-3])

    original = evaluate()
    blocked = {next(s["code"] for s in original["signals"] if s["weapon"] == key)
               for key in ("A919", "V3R_PRICE")}
    renamed = {code: f"688{n:03d}" for n, code in enumerate(sorted(blocked))}
    for table in (frame, sectors):
        table["stock_code"] = table.stock_code.replace(renamed)
    result = evaluate()
    assert not any(s["code"].startswith("688") for s in result["signals"])
    for key in ("A919", "V3R_PRICE"):
        assert result["coverage"][0][key] == 60 - len(blocked)
        assert len([s for s in result["signals"] if s["weapon"] == key]) == 3
    source = technical_history(frame)
    rows, market = feature_frame(source.loc[source.trade_date == days[-3]].to_dict("records"), days[-3])
    expected = select_rule_rows(RULE, [r for r in rows if not r["stock_code"].startswith("688")], market)
    assert [(s["code"], s["score"]) for s in result["signals"] if s["weapon"] == "A919"] == [
        (r["stock_code"], r["research_rule_score"]) for r in expected]


def test_past_candidates_immutable_and_industry_cutoff(monkeypatch):
    frame, days, _, sectors = _bars(n=60)
    monkeypatch.setattr(rr, "_registry", lambda engine: ([], {"A919": RULE}, _sleeves()))
    calls = []
    def evaluate():
        return rr.registry_signals(None, frame, days, sectors, None, days[-2], days[-3],
                                   progress=lambda *args: calls.append(args))
    first = evaluate()
    assert first["coverage"][0]["V3D_SW"] == 60
    assert first["coverage"][0]["V3R_PRICE"] == 60
    assert len([s for s in first["signals"] if s["weapon"] == "A919"]) == 3
    assert any(s["weapon"] == "V3R_PRICE" for s in first["signals"])
    assert calls[0][0] == "registry " + days[-3]
    assert all(s["signal_date"] == days[-3] and s["date"] == days[-2] for s in first["signals"])
    frame.loc[frame.trade_date >= days[-2], ["close","high","volume","amount"]] *= 40
    assert first == evaluate()
    sectors["available"] = days[-2] + " 09:26:00"
    late = evaluate()
    assert all(s["industry"] == "" for s in late["signals"])
    assert late["coverage"][0]["V3D_SW"] == 0
    assert late["coverage"][0]["V3R_PRICE"] == 60


def test_no_forward_fill_and_missing_evidence_not_a_zero_signal_day(monkeypatch):
    frame, days, _, sectors = _bars()
    monkeypatch.setattr(rr, "_registry", lambda engine: ([], {"A919": RULE}, _sleeves()))
    frame = frame.loc[frame.trade_date != days[-8]]
    out = rr.registry_signals(None, frame, days, sectors, None, days[-2], days[-3])
    assert not out["signals"]
    assert not out["coverage"][0]["A919"]
    assert not out["coverage"][0]["V3R_PRICE"]
    with pytest.raises(ValueError, match="duplicates"):
        rr._panel(pd.concat([frame, frame.iloc[:1]]), days, sorted(frame.stock_code.unique()))


def test_registry_rejects_changed_version_and_preserves_old_versions():
    from server.engine.strategy_governance import _strategy_version_digest
    import json
    from contextlib import nullcontext

    key = next(iter(rr._RULES))
    version = "research-rule-v1:" + key[5:]
    args = dict(strategy_key=key, version=version, evaluator_type="declarative_daily_research",
                source_kind="runtime_registry", evaluator_config={}, parameters=dict(rule_spec=RULE))
    active = dict(args, current_version=version, current_status="SHADOW", created_at="2026-12-01",
                  strategy_name=key, enabled=True, version_hash=_strategy_version_digest(**args),
                  evaluator_config_json="{}", parameters_json=json.dumps(args["parameters"]))
    old = [dict(strategy_id="swing", version=v, lifecycle_status="SUSPENDED", created_at="", config_hash=v,
                manifest_json="{}") for v in ("v2.0", "v2.2")]

    def load():
        responses = iter([[active], old])
        conn = SimpleNamespace(execute=lambda stmt: SimpleNamespace(
            mappings=lambda: SimpleNamespace(all=lambda: next(responses))))
        return rr._registry(SimpleNamespace(connect=lambda: nullcontext(conn)))

    inv, rules, sleeves = load()
    assert list(rules) == ["A919"] and not sleeves
    assert [x["version"] for x in inv] == [version, "v2.0", "v2.2"]
    assert all(x["status"] == "BLOCKED" for x in inv[1:])
    active["parameters_json"] = json.dumps({"rule_spec": {**RULE, "top_n": 5}})
    inv, rules, _ = load()
    assert not rules and inv[0]["status"] == "BLOCKED"
