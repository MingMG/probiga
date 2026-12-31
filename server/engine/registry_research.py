"""Frozen registry selections for the causal research account.

These are retrospective screens. No historical decisions, calibration, or
strategy-specific live trading permissions are inferred from a match.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import json

import numpy as np
import pandas as pd
from sqlalchemy import text

from server.common.research_execution_math import can_buy
from server.engine.causal_research import exclude_risk_warnings
from server.engine.strategy_rule_language import select_rule_rows, validate_rule

_RULES = {
    "auto_919d7670b93a3de526a27015": "A919",
    "auto_b34cfcefc4e4464b2bed99e7": "AB34",
    "auto_b7acc472135eed7348c3ef07": "AB7A",
    "auto_cd3cf2d8d75aa89d05b7c81e": "ACD3",
}
_SLEEVES = {
    "right_side_trend": "V3R_PRICE", "theme_diffusion": "V3D_SW",
    "low_base_ignition": "V3I_SW", "oversold_reversal": "V3O_SW",
}
REGISTRY_POLICIES = {
    key: dict(weight=.40, stop=stop, take=None, days=days)
    for key, stop, days in (
        ("A919", .04, 5), ("AB34", .06, 5), ("AB7A", .05, 3), ("ACD3", .04, 5),
        ("V3R_PRICE", .05, 10), ("V3D_SW", .05, 5), ("V3I_SW", .05, 5), ("V3O_SW", .05, 5),
    )
}
_BLOCKED = {
    "event_drift": "缺公告可用时间、事件意外程度与消化程度",
    "quality_momentum": "缺当时已披露的财务、估值及横截面排序",
    "intraday_surprise": "缺逐时点量能惊喜、买卖价差及成交概率",
    "weak_market_structural_mainline": "缺可核验的题材成员、新闻新颖度及主线强度",
    "intraday_dynamic_activation": "缺逐时点候选池、激活及风控状态",
    "sector_preheat": "缺历史板块阶段、题材成员及盘前候选证据",
    "etf_trend_risk": "需独立 ETF 宇宙、252 日基金历史及月度组合再平衡",
}
_SCORE_GAP = "缺对应版本的独立评分、事件与追高风险、普通买入资格及市场状态"


def _registry(engine):
    from server.engine.strategy_governance import _strategy_version_digest
    from server.trading_v3.config import load_v3_config

    with engine.connect() as conn:
        rows = conn.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(4000) */ r.strategy_key,r.strategy_name,r.enabled,
                r.current_version,r.current_status,v.version_hash,v.evaluator_type,v.source_kind,
                v.evaluator_config_json,v.parameters_json,v.created_at
            FROM st_strategy_registry r LEFT JOIN st_strategy_version v
              ON v.strategy_key=r.strategy_key AND v.version=r.current_version
            ORDER BY r.strategy_key""")).mappings().all()
        old = conn.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(4000) */ strategy_id,version,lifecycle_status,
                config_hash,manifest_json,created_at FROM st_strategy_version_v2
            ORDER BY strategy_id,version""")).mappings().all()
    inventory, rules, sleeves = [], {}, {}
    for row in rows:
        key, version = row["strategy_key"], row["current_version"]
        item = dict(source="st_strategy_registry", key=key, name=row["strategy_name"], version=version,
                    version_hash=row["version_hash"], lifecycle=row["current_status"], created_at=str(row["created_at"]),
                    status="BLOCKED", reason=_BLOCKED.get(key, _SCORE_GAP))
        inventory.append(item)
        if not row["enabled"] or not row["version_hash"]:
            item.update(reason="策略已禁用或版本缺失")
            continue
        strategy = dict(strategy_key=key, version=version, evaluator_type=row["evaluator_type"],
                        source_kind=row["source_kind"], evaluator_config=json.loads(row["evaluator_config_json"]),
                        parameters=json.loads(row["parameters_json"]))
        if _strategy_version_digest(**strategy) != row["version_hash"]:
            item.update(reason="策略版本内容哈希不匹配")
            continue
        config, params = strategy["evaluator_config"], strategy["parameters"]
        if key in _RULES and row["evaluator_type"] == "declarative_daily_research":
            weapon = _RULES[key]
            rule = validate_rule(params["rule_spec"])
            policy = REGISTRY_POLICIES[weapon]
            if (version != "research-rule-v1:" + key[5:] or rule["holding_days"] != policy["days"]
                    or rule["stop_loss_pct"] != 100 * policy["stop"]):
                item.update(reason="声明规则版本或退出参数变更，须重新核查")
                continue
            item.update(status="SELECTION_ONLY", weapon=weapon, rule=rule,
                        reason="原始日线规则及排名，统一资金和成交测试；不含实际市场路由或历史下单")
            rules[weapon] = rule
        elif key in _SLEEVES and row["evaluator_type"] == "v3_primary_sleeve_adapter":
            weapon = _SLEEVES[key]
            if (config["model_version"] != load_v3_config()["strategy_version"]
                    or version != config["model_version"] + ":" + key
                    or params["horizon_days"] != REGISTRY_POLICIES[weapon]["days"]):
                item.update(reason="V3 实现与注册版本不一致")
                continue
            item.update(variant=weapon, variant_status="RESEARCH_ONLY",
                        reason="原版缺完整市场路由及题材证据。研究变体调用原选股及预测资格，"
                               + ("仅量价" if key == "right_side_trend" else "只用申万一级行业，省略概念、新闻和事件项")
                               + "，每日前三，固定止损 5%，不复现动态仓位与退出")
            sleeves[weapon] = strategy
    for row in old:
        key = row["strategy_id"]
        manifest = json.loads(row["manifest_json"])
        inventory.append(dict(source="st_strategy_version_v2", key=key, version=row["version"],
            lifecycle=row["lifecycle_status"], created_at=str(row["created_at"]), version_hash=row["config_hash"],
            required_features=manifest.get("required_features"), status="BLOCKED",
            reason=_BLOCKED.get(key, _SCORE_GAP)))
    return inventory, rules, sleeves


def _panel(frame, days, stocks):
    d = pd.Categorical(frame.trade_date, categories=days).codes
    j = pd.Categorical(frame.stock_code, categories=stocks).codes
    if (d < 0).any() or (j < 0).any() or frame.duplicated(["stock_code", "trade_date"]).any():
        raise ValueError("registry daily evidence duplicates or unknown session")
    shape = len(days), len(stocks)
    panel = {}
    for key in ("open", "close", "high", "low", "pre_close", "amount", "volume"):
        data = np.full(shape, np.nan)
        data[d, j] = frame[key].to_numpy(float)
        panel[key] = data
    excluded = np.ones(shape, bool)
    excluded[d, j] = frame.excluded.astype(bool) | frame.suspended.astype(bool)
    exclude_risk_warnings(excluded, days, {c: idx for idx, c in enumerate(stocks)})
    c, p, op, h, low, a, v = (panel[k] for k in ("close", "pre_close", "open", "high", "low", "amount", "volume"))
    good = ((c > 0) & (p > 0) & (low > 0) & (op > 0) & (h >= np.maximum(c, op))
            & (low <= np.minimum(c, op)) & (a > 0) & (v > 0))
    panel["allowed"] = ~excluded & good
    panel["can_buy"] = np.array([can_buy(code) for code in stocks], dtype=bool)
    panel["good"] = good
    panel["change"] = np.divide(c, p, out=np.full(shape, np.nan), where=good) - 1
    return panel


def _daily_rules(panel, i, stocks, rules, coverage):
    """Wide form of strategy_price_backtest.technical_history on contiguous bars."""
    c, a, r = (panel[k][:i+1] for k in ("close", "amount", "change"))
    valid = panel["good"][i]
    changes = r[-1] * 100
    indices = np.flatnonzero(valid)
    if not len(indices):
        return {}
    mean = sum(map(float, changes[indices])) / len(indices)
    market = dict(market_breadth_pct=float((changes[indices] > 0).mean() * 100), market_change_pct=mean)
    # Market statistics use the exchange universe. Rank only the account's universe.
    indices = indices[panel["can_buy"][indices] & panel["allowed"][i, indices]]
    if not len(indices):
        return {}
    h, low = panel["high"][i], panel["low"][i]
    location = np.divide(c[-1]-low, h-low, out=np.full(len(stocks), .5), where=h > low)
    values = dict(close=c[-1], change_pct=changes, previous_change_pct=r[-2]*100,
                  relative_change_pct=changes-mean, pct_5=(c[-1]/c[-6]-1)*100,
                  pct_20=(c[-1]/c[-21]-1)*100, dist_ma20=(c[-1]/c[-20:].mean(axis=0)-1)*100,
                  amount_ratio_20=a[-1]/a[-20:].mean(axis=0), amount_ratio_5=a[-1]/a[-5:].mean(axis=0),
                  close_location_value=location.round(6), volatility_20=(r[-20:]*100).std(axis=0, ddof=1))
    # Keep incomplete histories in the denominator of the original 90% feature check.
    for field, n in (("pct_5", 6), ("pct_20", 21), ("dist_ma20", 20), ("amount_ratio_5", 5),
                     ("amount_ratio_20", 20), ("volatility_20", 20)):
        values[field][~panel["good"][i+1-n:i+1].all(axis=0)] = np.nan
    rows = [dict(stock_code=stocks[j], **{k: float(v[j]) for k, v in values.items()}) for j in indices]
    picks = {}
    for weapon, rule in rules.items():
        fields = {x["field"] for g in ("entry_all", "entry_any", "ranking") for x in rule[g]}
        complete = np.logical_and.reduce([np.isfinite(values[k]) for k in fields])
        if any(np.isfinite(values[k][indices]).mean() < .9 for k in fields):
            continue
        coverage[weapon] = int((complete & panel["allowed"][i] & panel["can_buy"]).sum())
        picks[weapon] = [(row["stock_code"], row["research_rule_score"]) for row in select_rule_rows(rule, rows, market)]
    return picks


def _sleeve_features(panel, i):
    # daily_feature_math.normalize_daily_bars up to an irrelevant common price
    # scale per stock. Missing sessions invalidate histories, never pad returns.
    window = slice(i-64, i+1)
    growth = 1 + panel["change"][window]
    adj = np.maximum(growth, .01).cumprod(axis=0)
    ratio = adj / panel["close"][window]
    hi, low = panel["high"][window]*ratio, panel["low"][window]*ratio
    amount = panel["amount"][window]
    day = adj[-1]
    ma5, ma20, ma60 = (adj[-n:].mean(axis=0) for n in (5, 20, 60))
    average = amount[-20:].mean(axis=0)
    eligible = (panel["good"][window].all(axis=0) & panel["allowed"][i]
                & (panel["close"][i] >= 2) & (average >= 50_000_000))
    latest = panel["change"][i]*100
    # The cross-sectional median includes stocks outside the candidate universe.
    returns20 = (growth[-20:].prod(axis=0)-1)*100
    market = float(np.nanmedian(returns20))
    tr = np.maximum.reduce([hi[-14:]-low[-14:], abs(hi[-14:]-adj[-15:-1]), abs(low[-14:]-adj[-15:-1])])
    return eligible, dict(
        price=panel["close"][i], latest_amount=amount[-1], average_amount_20d=average,
        return_2d_pct=(day/adj[-3]-1)*100, return_5d_pct=(day/adj[-6]-1)*100,
        return_20d_pct=returns20, return_60d_pct=(day/adj[-61]-1)*100,
        ma20_slope_5d_pct=(ma20/adj[-25:-5].mean(axis=0)-1)*100,
        distance_ma20_pct=(day/ma20-1)*100, distance_ma5_pct=(day/ma5-1)*100,
        close_above_ma20=day > ma20, ma20_above_ma60=ma20 > ma60,
        latest_change_pct=latest, previous_change_pct=panel["change"][i-1]*100,
        latest_relative_to_market_pct=latest-float(np.nanmedian(latest)),
        relative_strength_20d_pct=returns20-market, market_return_20d_pct=np.full(len(day), market),
        amount_ratio_5_20=amount[-5:].mean(axis=0)/average, amount_ratio_1_20=amount[-1]/average,
        drawdown_20d_pct=(day/adj[-20:].max(axis=0)-1)*100,
        breakout_20d_proximity=np.minimum(day/hi[-20:].max(axis=0), 1),
        rebound_from_low_pct=(day/low[-1]-1)*100, atr_14d_pct=tr.mean(axis=0)/day*100,
    )


def _industry_stats(panel, i, days, stocks, industry, eligible, features):
    from server.trading_v3.theme_features import calculate_theme_statistics

    idx = np.flatnonzero(eligible)
    codes = np.asarray(stocks)[idx]
    members = {stocks[j]: [(industry[j], industry[j], "industry")] for j in idx if industry[j]}
    scores = (.40*np.clip((features["relative_strength_20d_pct"]+5)/25, 0, 1)
              + .35*np.clip((features["amount_ratio_5_20"]-.8)/1.7, 0, 1)
              + .25*np.clip((features["return_5d_pct"]+3)/18, 0, 1))
    recent = pd.DataFrame(dict(stock_code=np.tile(codes, 6), trade_date=np.repeat(days[i-5:i+1], len(idx)),
        change_pct=panel["change"][i-5:i+1, idx].ravel()*100, amount=panel["amount"][i-5:i+1, idx].ravel()))
    stats = calculate_theme_statistics(recent, as_of=days[i], memberships=members,
        member_scores=dict(zip(codes, scores[idx])), theme_news_available=False)
    return members, stats


def _sleeve_picks(panel, i, days, stocks, industry, sleeves, coverage, native):
    from server.engine.native_signal_math import _v3_signal
    from server.trading_v3.sleeves import SLEEVE_BUILDERS
    from server.trading_v3.theme_features import attach_best_theme

    eligible, f = _sleeve_features(panel, i)
    if not eligible.any() or not np.isfinite(f["market_return_20d_pct"][0]):
        return {}
    # Cheap necessary conditions only. All final setup, score and qualification
    # decisions remain with the frozen sleeve and the existing shadow adapter.
    market = f["market_return_20d_pct"][0]
    aligned = f["close_above_ma20"] & f["ma20_above_ma60"]
    change = f["latest_change_pct"]
    masks = {
        "V3R_PRICE": (market >= 2) & aligned & (f["return_60d_pct"] >= 12)
                     & (f["return_20d_pct"] >= 2) & (f["distance_ma20_pct"] <= 8),
        "V3D_SW": (market >= 0) & aligned & (change >= -2) & (change <= 6.5),
        "V3I_SW": (change >= 1.5) & (change <= 5.5) & (f["amount_ratio_1_20"] >= 1.5),
        "V3O_SW": (change >= 1.2) & (f["return_20d_pct"] <= -8) & (f["drawdown_20d_pct"] <= -10),
    }
    members, stats = {}, {}
    if set(sleeves)-{"V3R_PRICE"} and (eligible & (industry != "")).any():
        members, stats = _industry_stats(panel, i, days, stocks, industry, eligible, f)
    eligible = eligible & panel["can_buy"]
    has_group = np.isin(industry, list(stats)) if stats else np.zeros(len(stocks), bool)
    # A sector-wide rejection cannot be rescued by per-stock leadership.
    # Avoid expanding all theme memberships on dates the sleeve disallows.
    masks["V3D_SW"] &= np.isin(industry, [
        label for label, s in stats.items() if 50 <= s["sector_breadth_pct"] <= 88
        and s["sector_relative_return_pct"] >= .5
        and (s["sector_breadth_acceleration_pct"] >= 1 or s["sector_amount_acceleration_pct"] >= 8)])
    masks["V3I_SW"] &= np.isin(industry, [
        label for label, s in stats.items() if 50 <= s["sector_breadth_pct"] <= 78
        and s["sector_breadth_acceleration_pct"] >= 10 and s["sector_relative_return_pct"] >= 3
        and s["sector_amount_acceleration_pct"] >= 25])
    clock = datetime.fromisoformat(days[i] + " 15:35:00")
    picks = {}
    for weapon, strategy in sleeves.items():
        key = strategy["strategy_key"]
        use_sector = weapon != "V3R_PRICE"
        valid = eligible & has_group if use_sector else eligible
        coverage[weapon] = int(valid.sum())
        base = {stocks[j]: dict(entry_eligible=1., latest_tradable=1., **{k: float(v[j]) for k,v in f.items()})
                for j in np.flatnonzero(valid & masks[weapon])}
        if use_sector:
            attach_best_theme(base, memberships=members, statistics=stats)
        selected = []
        for code, feature in base.items():
            raw = SLEEVE_BUILDERS[key](code, "", feature, clock, clock+timedelta(days=30))
            if raw.status != "SCORED":
                continue
            forecast = native.forecast(raw)
            candidate = _v3_signal(strategy, {**forecast.as_dict(), "forecast_status": forecast.status,
                                             "features_json": json.dumps(forecast.features)}, days[i])
            if candidate:
                selected.append((code, candidate["effective_score"]))
        picks[weapon] = sorted(selected, key=lambda pair: (-pair[1], pair[0]))[:3]
    return picks


def registry_signals(engine, frame, sessions, sectors, shares, start, last_signal, *, progress=None):
    from server.engine.causal_research import _apply, _asof_events
    from server.trading_v3.engine import TradingV3Engine

    inventory, rules, sleeves = _registry(engine)
    native = TradingV3Engine(calibrations={})
    days, stocks = list(sessions), sorted(frame.stock_code.unique())
    codes = {s: j for j, s in enumerate(stocks)}
    panel = _panel(frame, days, stocks)
    updates = _asof_events(sectors, days, codes)
    industry, stamp = np.full(len(stocks), "", object), [""] * len(stocks)
    signals, coverage = [], []
    for i, day in enumerate(days[:-1]):
        entry = days[i+1]
        if i == 0:
            _apply(updates, i, industry, stamp)
        _apply(updates, i+1, industry, stamp)
        if entry < start or day > last_signal:
            continue
        if progress:
            progress("registry " + day, i+1, len(days)-1)
        recent = (datetime.fromisoformat(day) - timedelta(days=7)).date().isoformat()
        labels = np.where((np.asarray(stamp) >= recent) & (np.asarray(stamp) <= day)
                          & (industry != "其他"), industry, "")
        row = dict(date=entry, **dict.fromkeys(REGISTRY_POLICIES, 0))
        coverage.append(row)
        if i < 20 or not panel["allowed"][i].any():
            continue
        with np.errstate(invalid="ignore", divide="ignore"):
            picks = _daily_rules(panel, i, stocks, rules, row)
            if i >= 64 and sleeves and panel["good"][i-19:i+1].all(axis=0).any():
                picks.update(_sleeve_picks(panel, i, days, stocks, labels, sleeves, row, native))
        for weapon, ranked in picks.items():
            for code, score in ranked:
                j = codes[code]
                if not panel["allowed"][i, j]:
                    continue
                signals.append(dict(date=entry, signal_date=day, code=code, weapon=weapon,
                                    score=float(score), industry=str(labels[j] or "")))
    return dict(signals=signals, coverage=coverage, inventory=inventory)
