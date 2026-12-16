"""Publish the scheduled daily facts, then add evidence-checked Codex commentary."""
from __future__ import annotations

import json
import logging
from datetime import date, datetime, time, timedelta
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from biz.market_context.external_market import NEW_YORK, US_CASH_INDICES, fetch_us_cash_close
from biz.review.market_decision import (
    ResearchError, _call_codex, _load_rules, _messages, source_digest_identity,
)
from biz.review.quant_digest import generate_quant_digest, persist_quant_digest, render_compact_review
from biz.review.research_contract import (
    build_packet, draft_json_schema, render_draft, render_dragon_tiger, render_watch_pool_table, validate_draft,
)
from biz.review.research_flow import (
    TZ, artifact_hash, assert_digest, collect_context, decode_digest, load_digest, next_session, read_records,
)
from server.ai_bridge.research import ResearchBridgeError


log = logging.getLogger(__name__)
FACTS_NOTE = "> 已发布量化事实。AI 解读暂未生成。"
INDEX_NAMES = {"000001": "上证指数", "399001": "深证成指", "399006": "创业板指", "000688": "科创50", "899050": "北证50"}
NOTICES_PER_STOCK = 2
EXTERNAL_MACRO_SYMBOLS = (
    "a50", "nasdaq_futures", "sp500_futures", "dow_futures",
    "hang_seng", "nikkei", "kospi", "taiwan", "usdcnh", "us10y", "vix",
)
EXTERNAL_SECTOR_MAP = {
    "us_semiconductor": "半导体/芯片", "taiwan_semiconductor": "半导体/代工",
    "kr_semiconductor": "存储/半导体", "jp_semiconductor": "半导体设备",
    "us_ai": "算力/AI应用", "us_software": "计算机/软件", "us_cybersecurity": "网络安全",
    "us_robotics": "机器人/自动化", "jp_robotics": "工业机器人",
    "us_clean_energy": "光伏/风电/新能源", "us_lithium": "锂电/储能",
    "kr_battery": "锂电池", "jp_battery": "锂电池",
    "us_auto": "汽车/智驾", "jp_auto": "汽车整车", "us_defense": "国防军工",
    "us_biotech": "医药生物/创新药", "us_consumer": "可选消费",
    "us_financial": "金融/券商", "us_agriculture": "农业/种业",
    "gold": "黄金/贵金属", "silver": "白银/有色金属", "copper": "铜/有色金属", "crude_oil": "油气/化工",
}
RISK_NOTICE_KEYWORDS = ("减持", "解禁", "问询", "立案", "警示", "处罚", "停牌", "退市", "预亏", "下修", "质押", "冻结", "诉讼", "亏损", "终止", "违约", "违规")
MATERIAL_NOTICE_KEYWORDS = ("业绩", "预增", "预亏", "快报", "重组", "并购", "收购", "定增", "回购", "增持", "减持", "中标", "合同", "停牌", "复牌", "立案", "问询", "处罚", "退市", "警示", "分红", "高送转")
ROUTINE_NOTICE_KEYWORDS = ("股东大会", "股东会", "董事会", "监事会", "募集资金", "闲置", "现金管理", "核查意见", "鉴证报告", "法律意见书", "独立董事", "章程", "管理办法", "制度", "保荐")


from biz.review.mainline_radar import (
    analyze_mainlines_and_emerging,
    render_mainline_radar_markdown,
)
from biz.review.tactical_review import (
    build_tactical_review,
    render_tactical_review_markdown,
)


def _update_report(
    engine,
    digest,
    *,
    review=None,
    briefing=None,
    expected_briefing=None,
    disclosure_facts=None,
    mainline_radar=None,
    tactical_review=None,
):
    """Attach to the exact facts used by the producer and preserve the other report."""
    with engine.begin() as conn:
        suffix = " FOR UPDATE" if conn.dialect.name == "mysql" else ""
        row = conn.execute(text(
            "SELECT * FROM st_quant_review_digest WHERE review_date=:d AND adjust_type=0" + suffix
        ), {"d": digest["review_date"]}).mappings().one()
        current = decode_digest(dict(row))
        assert_digest(current, digest["review_date"])
        if source_digest_identity(current) != source_digest_identity(digest):
            raise RuntimeError("DATA_BLOCKED stage=daily_report_write: review facts changed")
        factors = current["factor_validation_json"]
        compact = current["compact_review"]
        if disclosure_facts is not None:
            if factors.get("market_decision") or factors.get("early_briefing"):
                raise RuntimeError("DATA_BLOCKED stage=daily_report_write: successor research exists")
            compact = compact.removesuffix("\n\n" + FACTS_NOTE)
            previous_content = (factors.get("dragon_tiger_evidence") or {}).get("content")
            if previous_content:
                if not compact.endswith("\n\n" + previous_content):
                    raise RuntimeError("DATA_BLOCKED stage=daily_report_write: disclosure facts differ")
                compact = compact.removesuffix("\n\n" + previous_content)
            factors["dragon_tiger_evidence"] = disclosure_facts
            if disclosure_facts["content"]:
                compact += "\n\n" + disclosure_facts["content"]
            compact += "\n\n" + FACTS_NOTE
        if mainline_radar is not None:
            factors["mainline_radar"] = mainline_radar
        if tactical_review is not None:
            factors["tactical_review"] = tactical_review
        if briefing is not None:
            previous = factors.get("early_briefing") or {}
            if expected_briefing is not None and previous != expected_briefing:
                raise RuntimeError("DATA_BLOCKED stage=daily_report_write: briefing changed")
            if previous.get("generated_at", "") > briefing["generated_at"]:
                raise RuntimeError("DATA_BLOCKED stage=daily_report_write: newer briefing exists")
            factors["early_briefing"] = briefing
        if review is not None:
            if factors.get("market_decision"):
                return
            factors["market_decision"] = review
            compact = compact.removesuffix("\n\n" + FACTS_NOTE)
            compact += "\n\n## Codex 解读\n\n" + review["content"]
        conn.execute(text(
            "UPDATE st_quant_review_digest SET compact_review=:content, factor_validation_json=:f "
            "WHERE review_date=:d AND adjust_type=0"
        ), {"content": compact, "f": json.dumps(factors, ensure_ascii=False, default=str),
            "d": digest["review_date"]})


def _interpret(engine, digest, *, kind, target, context, now):
    """One existing bridge request followed by the normal evidence validation."""
    source = source_digest_identity(digest)
    packet = build_packet(
        digest, report_kind=kind, next_trade_date=target, context=context,
        previous_research=None, now=now, source_digest_sha256=source,
        allow_fact_baseline=True,
    )
    rules, _ = _load_rules()
    # The shared report schema and evidence requirements apply. The independent
    # cross-provider review procedure belongs to the separate research workflow.
    before, _, arbitration = rules.partition("## 自动审查与证据仲裁")
    _, remaining, after = arbitration.partition("## 机会推演与权限")
    if remaining:
        rules = before + remaining + after
    schema = draft_json_schema()
    instruction = "你是本报告的唯一解读模型。请用自然、凝练的资深交易搭档口吻写作，像面对面讲盘一样直接给出结论与应对，不要堆砌重复的免责套话（系统已在页底统一展示数据边界）。"
    instruction += "市场与情绪中须直接引用index_prices主要指数涨跌幅，并结合factor_style因子横截面差说明当日风格（如超跌高弹性反抽还是趋势股领涨）。"
    instruction += "结合sector_rotation（领涨与领跌/垫底阵营及排名相关系数）、market_decliners（逆势下跌活跃股）与events（盘中消息事件，若为空则如实说明），解释板块间的跷跷板联动关系以及为什么涨这些、跌那些。"
    instruction += "主线与个股观察中，结合technical_indicators的均线、return_20d_pct、return_60d_pct与drawdown_from_60d_high_pct区分超跌反抽（距60日高点深跌、套牢盘重）还是右侧突破（站上均线、套牢盘轻）。"
    instruction += "分析板块与个股强弱时，优先关联主线强势股的dragon_tiger_disclosure事实，比较价格反馈与榜内买卖方向的支持或背离；单日榜与多日累计榜不加总，席位名称不等于实际资金身份，没有披露不能当作资金为零。"
    instruction += "涨停或大涨股的次日验证与放弃条件，优先结合ma5、pre_close、low或板块相对强度设置，避免机械以跌破昨日涨停收盘价作为唯一放弃线而误杀良性分歧；个股、情景与分时段检查点避免原样复制同一长句。"
    if kind == "briefing":
        instruction += "先处理隔夜美股收盘与已核实的显著外盘风险，再评估A股延续条件。外盘涨跌不能写成A股已发生的走势。"
    messages = _messages(
        instruction,
        {"input": packet}, schema, rules,
    )
    rules_sha256 = artifact_hash({"rules": rules, "schema": schema, "workflow": "codex_daily_report"})
    reply = _call_codex(
        engine, messages, schema, timeout_seconds=150, stage="codex_daily_report",
        request_id=str(uuid4()), rules_sha256=rules_sha256,
    )
    draft = validate_draft(reply.raw_response, packet)
    return {
        "mode": "codex", "status": "COMPLETE", "report_kind": kind,
        "review_date": digest["review_date"], "next_trade_date": target,
        "generated_at": now.isoformat(), "source_digest_sha256": source,
        "content": render_draft(draft, packet, {}, include_disclosures=kind != "review"), "draft": draft, "raw_response": reply.raw_response,
        "input_packet": packet, "provider_receipt": reply.provider_receipt,
    }


def _optional_interpretation(engine, digest, *, kind, target, context, now):
    from biz.review.research_flow import prepare_research_facts
    try:
        verified = prepare_research_facts(digest, context)
        report = _interpret(engine, verified, kind=kind, target=target, context=context, now=now)
        report["base_digest_sha256"] = source_digest_identity(digest)
        return report
    except (ResearchError, ResearchBridgeError, SQLAlchemyError, ValueError) as exc:
        log.warning("Codex %s %s unavailable after facts publication: %s", kind, target, str(exc)[:300])
        return None


def _refresh_deduction_dashboard_cache(
    engine,
    target: str,
    *,
    digest: dict | None = None,
    context: dict | None = None,
) -> None:
    """Keep Option A interactive deduction dashboard pre-warmed whenever daily_review runs."""
    try:
        from biz.review.deduction_data import build_deduction_plan, collect_deduction_data
        from biz.review.deduction_store import save_html_artifact_cache
        from biz.review.deduction_studio import render_deduction_html

        data = collect_deduction_data(engine, target, digest=digest, context=context)
        plan = build_deduction_plan(data)
        save_html_artifact_cache(plan, render_deduction_html(plan))
    except Exception as exc:
        log.warning("Review %s deduction dashboard cache skipped: %s", target, str(exc)[:240])


_DAILY_POOL_SOURCES = ("daily_pool", "low_chase_coil_flow", "midcap_first_board_relay")


def refresh_tactical_review_if_digest_ready(engine, target: str, *, force: bool = False) -> dict:
    """Rebuild tactical_review on an already-ready digest after daily_pool publishes."""
    existing = load_digest(engine, target, required=False)
    if not existing or existing.get("publish_status") != "ready":
        return {"status": "skipped", "reason": "digest_not_ready", "review_date": target}
    factors = existing.get("factor_validation_json") or {}
    existing_tr = factors.get("tactical_review") if isinstance(factors, dict) else None
    if not force and isinstance(existing_tr, dict) and existing_tr.get("status") == "READY":
        src_status = (existing_tr.get("strategy_vetting") or {}).get("source_status") or {}
        if any(int((src_status.get(k) or {}).get("count") or 0) > 0 for k in _DAILY_POOL_SOURCES):
            return {"status": "skipped", "reason": "already_populated", "review_date": target}
    tactical_cand = build_tactical_review(
        engine,
        target,
        digest=existing,
        mainline_radar=factors.get("mainline_radar") if isinstance(factors, dict) else None,
    )
    if not isinstance(tactical_cand, dict) or tactical_cand.get("status") != "READY":
        return {"status": "skipped", "reason": "tactical_review_not_ready", "review_date": target}
    _update_report(engine, existing, tactical_review=tactical_cand)
    _refresh_deduction_dashboard_cache(engine, target)
    vet = tactical_cand.get("strategy_vetting") or {}
    return {
        "status": "updated",
        "review_date": target,
        "total_input_count": int(vet.get("total_input_count") or 0),
        "approved_count": len(vet.get("approved_executable") or []),
        "vetoed_count": len(vet.get("vetoed_by_review") or []),
    }


def publish_review(engine, target, *, force=False):
    existing = load_digest(engine, target, required=False)
    if existing and existing["publish_status"] == "ready" and not force:
        assert_digest(existing, target)
        if existing["factor_validation_json"].get("market_decision"):
            return existing
    else:
        result = generate_quant_digest(engine, target, persist=False)
        if result["publish_status"] == "ready":
            result["compact_review"] += "\n\n" + FACTS_NOTE
        if force:
            persist_quant_digest(engine, result, protect_successor_briefing=True)
        else:
            persist_quant_digest(engine, result)
        if result["publish_status"] != "ready":
            return result
        existing = load_digest(engine, target)
        assert_digest(existing, target)
        if existing["compact_review"] != result["compact_review"]:
            raise RuntimeError("FAILED stage=review_readback: published facts differ")

    now = datetime.now(TZ)
    target_next = next_session(engine, target)
    # The source data is already visible while optional research runs.
    try:
        context = collect_context(engine, target, now=now)
        packet = build_packet(existing, report_kind="review", next_trade_date=target_next,
                              context=context, previous_research=None, now=now,
                              source_digest_sha256=source_digest_identity(existing), allow_fact_baseline=True)
        facts = {key: fact for key, fact in packet["facts"].items()
                 if fact.get("metric") in {"stock_prices", "dragon_tiger_disclosure"}}
        disclosures = {"trade_date": target, "asof_at": now.isoformat(), "entities": packet["entities"],
                       "facts": facts, "sources": packet["sources"], "content": render_dragon_tiger(packet)}
        mainline_radar = None
        try:
            rot = existing.get("industry_rotation_json") or {}
            mainline_radar = analyze_mainlines_and_emerging(
                engine,
                target,
                ths_sectors=(context.get("theme_evidence") or {}).get("sectors") or [],
                leaders=rot.get("leaders") or [],
                laggards=rot.get("laggards") or [],
                existing_events=(context.get("events") or {}).get("rows") or [],
                external_market_rows=(context.get("external_market") or {}).get("rows") or [],
            )
        except Exception as exc:
            log.warning("Mainline radar unavailable for review %s: %s", target, str(exc)[:200])
        tactical_review = None
        try:
            tactical_cand = build_tactical_review(
                engine,
                target,
                digest=existing,
                context=context,
                mainline_radar=mainline_radar,
            )
            if isinstance(tactical_cand, dict) and tactical_cand.get("status") == "READY":
                tactical_review = tactical_cand
        except Exception as exc:
            log.warning("Tactical review unavailable for review %s: %s", target, str(exc)[:200])
        _update_report(
            engine,
            existing,
            disclosure_facts=disclosures,
            mainline_radar=mainline_radar,
            tactical_review=tactical_review,
        )
        existing = load_digest(engine, target)
        interpretation = _optional_interpretation(
            engine, existing, kind="review", target=target_next, context=context, now=now,
        )
    except (RuntimeError, ValueError, SQLAlchemyError) as exc:
        log.warning("Review %s facts published; Codex inputs unavailable: %s", target, str(exc)[:300])
        _refresh_deduction_dashboard_cache(engine, target)
        return existing
    if interpretation:
        _update_report(engine, existing, review=interpretation)
        refreshed = load_digest(engine, target)
        _refresh_deduction_dashboard_cache(engine, target, digest=refreshed, context=context)
        return refreshed
    _refresh_deduction_dashboard_cache(engine, target, digest=existing, context=context)
    return existing


def _fmt_amount_yi(value) -> str:
    if value is None:
        return ""
    val = float(value)
    return f"{val / 1e12:.2f}万亿" if abs(val) >= 1e12 else f"{val / 1e8:.1f}亿"


def _notice_risk_tag(title: str, column_name: str = "") -> str:
    text_blob = f"{title} {column_name}"
    hits = [kw for kw in RISK_NOTICE_KEYWORDS if kw in text_blob]
    return f"【风险:{'/'.join(hits[:2])}】" if hits else ""


def _is_material_notice(title: str, column_name: str = "") -> bool:
    text_blob = f"{title} {column_name}"
    if any(kw in text_blob for kw in RISK_NOTICE_KEYWORDS):
        return True
    if any(kw in text_blob for kw in ROUTINE_NOTICE_KEYWORDS):
        return False
    return any(kw in text_blob for kw in MATERIAL_NOTICE_KEYWORDS)


def _as_tz_datetime(value) -> datetime | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    dt = datetime.fromisoformat(raw)
    return dt.replace(tzinfo=TZ) if dt.tzinfo is None else dt.astimezone(TZ)


def _merge_us_close_from_external(us_close: dict, context: dict) -> dict:
    """Fill missing US cash indices from already-captured overnight external quotes."""
    existing = {row["symbol"]: row for row in (us_close.get("rows") or []) if row.get("symbol")}
    if len(existing) >= len(US_CASH_INDICES):
        return us_close
    for row in (context.get("external_market") or {}).get("rows") or []:
        symbol = row.get("symbol")
        if (symbol in US_CASH_INDICES and symbol not in existing
                and row.get("availability") == "available" and row.get("change_pct") is not None):
            mkt_dt = _as_tz_datetime(row.get("market_time"))
            cap_dt = _as_tz_datetime(row.get("captured_at"))
            existing[symbol] = {
                "symbol": symbol,
                "display_name": str(row.get("display_name") or symbol),
                "change_pct": float(row["change_pct"]),
                "price": float(row["price"]) if row.get("price") is not None else None,
                "previous_close": float(row["previous_close"]) if row.get("previous_close") is not None else None,
                "market_time": mkt_dt.isoformat() if mkt_dt else str(row.get("market_time") or ""),
                "captured_at": cap_dt.isoformat() if cap_dt else str(row.get("captured_at") or ""),
                "source": str(row.get("source") or "st_external_market_context"),
            }
    ordered = [existing[s] for s in US_CASH_INDICES if s in existing]
    return {**us_close, "rows": ordered}


def _collect_briefing_watchlist(engine, review_date: str, cutoff: datetime, *, theme_stocks: list | None = None) -> dict:
    """Read-only collection of holdings and overnight risk/material notices aligned with theme watch pool."""
    hint = "/*+ MAX_EXECUTION_TIME(10000) */ " if getattr(engine.dialect, "name", "") == "mysql" else ""
    result: dict = {
        "theme_stocks": list(theme_stocks or []),
        "holdings": [], "focus_notices": [], "material_notices": [],
    }
    try:
        result["holdings"] = read_records(text(
            f"SELECT {hint}stock_code, COALESCE(short_name, stock_code) AS short_name, shares, cost_price "
            "FROM st_user_portfolio WHERE is_holding=1 AND shares>0 ORDER BY sort_order ASC, id ASC LIMIT 30"
        ), engine)
    except Exception:
        pass

    start = datetime.combine(date.fromisoformat(review_date), time(15))
    cutoff_naive = cutoff.replace(tzinfo=None)
    focus_codes = list(dict.fromkeys(
        str(r.get("stock_code") or r.get("code") or "") for r in [
            *result["holdings"], *result["theme_stocks"],
        ] if r.get("stock_code") or r.get("code")
    ))
    if focus_codes:
        try:
            placeholders = ",".join(f":c{i}" for i in range(len(focus_codes)))
            params = {f"c{i}": code for i, code in enumerate(focus_codes)}
            params.update({"first_day": start.date(), "last_day": cutoff_naive.date(),
                           "start": start, "cutoff": cutoff_naive})
            result["focus_notices"] = read_records(text(
                f"SELECT {hint}n.stock_code, COALESCE(c.short_name, n.stock_code) AS short_name, "
                "n.title, n.column_name, n.source_time "
                "FROM si_notice_eastmoney n LEFT JOIN si_all_code c ON n.stock_code = c.stock_code "
                f"WHERE n.notice_date BETWEEN :first_day AND :last_day AND n.stock_code IN ({placeholders}) "
                "AND n.association_validated=1 AND n.source_time>:start AND n.source_time<=:cutoff "
                "AND n.received_at<=:cutoff AND n.title IS NOT NULL AND n.title<>'' "
                "ORDER BY n.source_time DESC LIMIT 20"
            ), engine, params=params)
        except Exception:
            pass
    try:
        raw_notices = read_records(text(
            f"SELECT {hint}n.stock_code, COALESCE(c.short_name, n.stock_code) AS short_name, "
            "n.title, n.column_name, n.source_time "
            "FROM si_notice_eastmoney n LEFT JOIN si_all_code c ON n.stock_code = c.stock_code "
            "WHERE n.notice_date BETWEEN :first_day AND :last_day "
            "AND n.association_validated=1 AND n.source_time>:start AND n.source_time<=:cutoff "
            "AND n.received_at<=:cutoff AND n.title IS NOT NULL AND n.title<>'' "
            "ORDER BY n.source_time DESC LIMIT 120"
        ), engine, params={"first_day": start.date(), "last_day": cutoff_naive.date(),
                           "start": start, "cutoff": cutoff_naive})
        filtered, per_stock, seen_titles = [], {}, set()
        for row in raw_notices:
            title = " ".join(str(row.get("title") or "").split())
            col = str(row.get("column_name") or "")
            code = str(row.get("stock_code") or "")
            if not title or (code, title) in seen_titles or not _is_material_notice(title, col):
                continue
            if per_stock.get(code, 0) >= NOTICES_PER_STOCK:
                continue
            seen_titles.add((code, title))
            per_stock[code] = per_stock.get(code, 0) + 1
            filtered.append({**row, "title": title})
            if len(filtered) >= 8:
                break
        result["material_notices"] = filtered
    except Exception:
        pass
    return result


def _briefing_header(digest, target, context) -> list[str]:
    us_rows = (context.get("us_market_close") or {}).get("rows") or []
    idx_codes = {str(r.get("index_code")) for r in (context.get("indices") or {}).get("rows") or []
                 if r.get("close") is not None and r.get("change_pct") is not None}
    gaps = []
    if len(us_rows) < len(US_CASH_INDICES):
        gaps.append("美股现货收盘未全核实")
    missing_idx = [INDEX_NAMES[c] for c in INDEX_NAMES if c not in idx_codes]
    if idx_codes and missing_idx:
        gaps.append(f"指数缺{'/'.join(missing_idx)}")
    health = "正常（核心数据齐全）" if not gaps else "⚠️ " + "；".join(gaps)
    cutoff_text = str(context.get("cutoff_at") or "").replace("T", " ")[:19]
    return [
        f"# A股盘前早报｜{target}", "",
        f"> 承接行情日：{digest['review_date']}｜隔夜资料截至：{cutoff_text}（北京时间）",
        f"> 数据状态：{health}",
    ]


def _briefing_yesterday_anchor(digest, context) -> list[str]:
    lines = [f"## 昨日盘面锚点（{digest['review_date']}）", ""]
    idx_parts = [
        f"{INDEX_NAMES[str(r.get('index_code'))]} {float(r['close']):.2f}（{float(r['change_pct']):+.2f}%）"
        for r in (context.get("indices") or {}).get("rows") or []
        if str(r.get("index_code")) in INDEX_NAMES and r.get("close") is not None and r.get("change_pct") is not None
    ]
    lines.append("- **主要指数**：" + ("｜".join(idx_parts) if idx_parts else "指数收盘行情暂不可用"))
    market = digest.get("market_structure_json") if isinstance(digest.get("market_structure_json"), dict) else {}
    if market and market.get("up_coverage") is not None:
        up = float(market["up_coverage"]) * 100
        med = market.get("return_median_pct")
        med_txt = f"{float(med):+.2f}%" if med is not None else "—"
        amt = _fmt_amount_yi(market.get("total_amount"))
        amt_chg = market.get("amount_change_pct")
        amt_txt = f"，成交 {amt}" + (f"（{'放量' if amt_chg > 0 else '缩量'}{abs(float(amt_chg)):.1f}%）" if amt_chg is not None else "") if amt else ""
        lines.append(f"- **广度与量能**：上涨占比 {up:.1f}%，个股收益中位数 {med_txt}{amt_txt}")
    rotation = digest.get("industry_rotation_json") if isinstance(digest.get("industry_rotation_json"), dict) else {}
    if rotation.get("status") == "available":
        leaders = "、".join(f"{x['industry_name']}({float(x['median_return_pct']):+.1f}%)" for x in (rotation.get("leaders") or [])[:4] if x.get("median_return_pct") is not None)
        laggards = "、".join(f"{x['industry_name']}({float(x['median_return_pct']):+.1f}%)" for x in (rotation.get("laggards") or [])[:3] if x.get("median_return_pct") is not None)
        corr = rotation.get("rank_correlation")
        state = rotation.get("rotation_state") or ""
        tail = f"（相关系数 {float(corr):.2f}，{state}）" if corr is not None else (f"（{state}）" if state else "")
        lines.append(f"- **行业轮动**：领涨 {leaders or '—'}｜垫底 {laggards or '—'}{tail}")
    factors = digest.get("factor_validation_json") if isinstance(digest.get("factor_validation_json"), dict) else {}
    if factors.get("status") == "available":
        parts = [f"{it['label']} {float(it['spread_pct_points']):+.2f}pp"
                 for it in (factors.get("factors") or []) if it.get("spread_pct_points") is not None]
        if parts:
            lines.append("- **风格因子（T-1冻结）**：" + "｜".join(parts))
    if not market:
        compact = render_compact_review(digest)
        if compact:
            lines.extend(["", compact])
    return lines


def _briefing_body(digest, target, context) -> list[str]:
    lines: list[str] = ["", "## 隔夜增量冲击（外盘与跨市场映射）", ""]
    us = context.get("us_market_close") or {}
    quotes = us.get("rows") or []
    if quotes:
        us_items = [
            f"{r['display_name']} " + (f"{float(r['price']):.2f}（{float(r['change_pct']):+.2f}%）" if r.get("price") is not None else f"{float(r['change_pct']):+.2f}%")
            for r in quotes
        ]
        lines.append(f"- **美股收盘（美东 {us.get('session_date') or '—'}）**：" + "｜".join(us_items))
    if len(quotes) < len(US_CASH_INDICES):
        lines.append("- 美股三大指数收盘行情尚未全部核实。")
    for row in us.get("headlines", []):
        title = " ".join(str(row.get("title") or "").split())[:180]
        lines.append(f"- 收盘快讯（{row['source']}） {title}")
    if sum(float(row["change_pct"]) <= -2 for row in quotes) >= 2 or any(
        row["symbol"] == "nasdaq" and float(row["change_pct"]) <= -3 for row in quotes
    ):
        lines.extend(["", "**⚠️ 外盘风险升高**：开盘先观察 A 股科技方向是否承压，以及上涨家数和前日强势股能否企稳，再评估延续。"])

    external = [row for row in (context.get("external_market") or {}).get("rows", [])
                if row.get("symbol") not in US_CASH_INDICES and row.get("availability") == "available"
                and row.get("change_pct") is not None]
    if external:
        by_sym = {row.get("symbol"): row for row in external}
        macro_rows = [by_sym[s] for s in EXTERNAL_MACRO_SYMBOLS if s in by_sym]
        other_rows = [r for r in external if r.get("symbol") not in EXTERNAL_MACRO_SYMBOLS and r.get("symbol") not in EXTERNAL_SECTOR_MAP]
        macro_show = [*macro_rows, *other_rows][:8]
        if macro_show:
            lines.append("- **期货 / 汇率 / 波动率**：" + "｜".join(
                f"{str(r.get('display_name') or r.get('symbol')).strip()} {float(r['change_pct']):+.2f}%"
                for r in macro_show
            ))
        movers = sorted(
            [r for r in external if r.get("symbol") in EXTERNAL_SECTOR_MAP and abs(float(r["change_pct"])) >= 2.0],
            key=lambda r: abs(float(r["change_pct"])), reverse=True,
        )[:6]
        if movers:
            lines.extend(["", "**隔夜行业与商品显著异动（|涨跌幅| ≥ 2%）**"])
            for r in movers:
                label = str(r.get("display_name") or r.get("symbol")).strip()
                mapped = EXTERNAL_SECTOR_MAP[r["symbol"]]
                lines.append(f"- {label} {float(r['change_pct']):+.2f}% → 映射关注：**{mapped}**")

    lines.extend(["", *_briefing_yesterday_anchor(digest, context)])

    mainline_radar = context.get("mainline_radar") or (digest.get("factor_validation_json") or {}).get("mainline_radar")
    if isinstance(mainline_radar, dict):
        lines.extend(["", render_mainline_radar_markdown(mainline_radar, mode="briefing")])

    watchlist = context.get("watchlist") or {}
    watch_pool_md = str(watchlist.get("watch_pool_table") or "").strip()
    if watch_pool_md:
        lines.extend(["", watch_pool_md])
    if watchlist:
        lines.extend(["", "## 持仓与主线观察池隔夜排雷（与复盘同源）", ""])
        theme_stocks = watchlist.get("theme_stocks") or []
        if theme_stocks and not watch_pool_md:
            lines.append("- **已纳入排雷的主线观察标的（" + str(len(theme_stocks)) + "只）**：" + "、".join(
                f"{r.get('stock_code') or r.get('code')} {r.get('short_name') or r.get('name') or ''}".strip()
                for r in theme_stocks[:12]
            ))
        holdings = watchlist.get("holdings") or []
        focus_notices = watchlist.get("focus_notices") or []
        if holdings:
            lines.append("- **当前持仓**：" + "、".join(f"{r['stock_code']} {r['short_name']}({int(r['shares'])}股)" for r in holdings[:10]))
        if focus_notices:
            for r in focus_notices[:8]:
                tag = _notice_risk_tag(str(r.get("title") or ""), str(r.get("column_name") or ""))
                title = " ".join(str(r.get("title") or "").split())[:140]
                lines.append(f"- {tag}{r['stock_code']} {r.get('short_name') or ''}：{title}")
        else:
            lines.append("- **隔夜公告核查**：当前持仓与上述主线观察标的在隔夜窗口无新增公告。")

    lines.extend(["", "## 隔夜新闻与全市场重大公告", ""])
    events = context["events"]
    if events["status"] == "OBSERVED":
        seen = set()
        for row in events["rows"]:
            title = " ".join(str(row.get("title") or "").split())
            if not title or title in seen:
                continue
            seen.add(title)
            stamp = str(row.get("publish_time") or "").replace("T", " ")[:16]
            lines.append(f"- {stamp} {title[:180]}")
            if len(seen) == 8:
                break
        if not seen:
            lines.append("- 隔夜新闻：现有记录未提供可展示的标题。")
    elif events["status"] == "EMPTY":
        lines.append("- 隔夜新闻：已采集来源在本窗口没有新增记录。")
    else:
        lines.append("- 隔夜新闻：暂不可用。")

    material = watchlist.get("material_notices") if watchlist else None
    if material is not None:
        if material:
            lines.extend(["", "**全市场重大公告精选（已过滤股东会/募投理财等例行公告）**"])
            for r in material:
                tag = _notice_risk_tag(r["title"], str(r.get("column_name") or ""))
                name = str(r.get("short_name") or "")
                title = r["title"]
                for prefix in (f"{name}:", f"{name}："):
                    if name and title.startswith(prefix):
                        title = title[len(prefix):].lstrip()
                        break
                lines.append(f"- {tag}{r['stock_code']} {name}：{title[:150]}")
        else:
            lines.append("- 全市场重大公告：本窗口未检出重大公告（已过滤例行事务公告）。")
    else:
        notices = context.get("notices") or {}
        if notices.get("status") == "OBSERVED":
            shown: dict[str, int] = {}
            for row in notices["rows"]:
                code = row["stock_code"]
                shown[code] = shown.get(code, 0) + 1
                if shown[code] <= NOTICES_PER_STOCK:
                    title = " ".join(str(row.get("title") or "").split())[:180]
                    lines.append(f"- {code} {title}")
            for code, count in shown.items():
                if count > NOTICES_PER_STOCK:
                    lines.append(f"- {code} 另有 {count - NOTICES_PER_STOCK} 条公告")
        elif notices.get("status") == "EMPTY":
            lines.append("- 公司公告：本窗口未读到带可核实发布时间的公告。")
        else:
            lines.append("- 公司公告：本窗口公告资料暂不可用。")
    return lines


def _briefing_facts(digest, target, context):
    lines = [*_briefing_header(digest, target, context), *_briefing_body(digest, target, context)]
    return "\n".join(lines) + "\n\n" + FACTS_NOTE


def _strip_draft_title(content: str) -> str:
    """Remove duplicate H1 and quote header when embedding Codex draft under the briefing header."""
    lines = content.splitlines()
    idx = 0
    while idx < len(lines) and (not lines[idx].strip() or lines[idx].startswith("# ") or lines[idx].startswith("> ")):
        idx += 1
    return "\n".join(lines[idx:]).strip() or content



def published_review_content(digest):
    """Return the scheduled review format after checking its stored source and body."""
    content = str(digest.get("compact_review") or "")
    research = digest["factor_validation_json"].get("market_decision") or {}
    facts_only = not research and content.endswith("\n\n" + FACTS_NOTE)
    if not facts_only and research.get("mode") != "codex":
        return None
    facts = render_compact_review(digest)
    fv = digest.get("factor_validation_json") or {}
    dte_content = str((fv.get("dragon_tiger_evidence") or {}).get("content") or "").strip()
    expected_facts = facts + ("\n\n" + dte_content if dte_content else "")
    radar = fv.get("mainline_radar")
    radar_md = ("\n\n" + render_mainline_radar_markdown(radar, mode="review")) if isinstance(radar, dict) else ""
    tactical = fv.get("tactical_review")
    tactical_text = (
        str(tactical.get("markdown") or "").strip() or render_tactical_review_markdown(tactical)
        if isinstance(tactical, dict) and tactical.get("status") == "READY"
        else ""
    )
    tactical_md = ("\n\n" + tactical_text) if tactical_text else ""
    if facts_only and content == expected_facts + "\n\n" + FACTS_NOTE:
        return content + radar_md + tactical_md
    if (research.get("status") != "COMPLETE" or research.get("report_kind") != "review"
            or research.get("review_date") != digest["review_date"]
            or research.get("base_digest_sha256") != source_digest_identity(digest)):
        raise RuntimeError("DATA_BLOCKED stage=review_publication: Codex source differs")
    packet = research["input_packet"]
    draft = validate_draft(research["raw_response"], packet)
    interpretation = render_draft(draft, packet, {})
    if interpretation != research["content"] or content != expected_facts + "\n\n## Codex 解读\n\n" + interpretation:
        raise RuntimeError("DATA_BLOCKED stage=review_publication: Codex content differs")
    return content + radar_md + tactical_md


def _briefing_us_close(engine, digest, target, opening, now):
    session = opening.astimezone(NEW_YORK).date()
    while session.weekday() >= 5:
        session -= timedelta(days=1)
    close = datetime.combine(session, time(16), NEW_YORK).astimezone(TZ)
    rows = []
    cutoff = min(now, opening)
    if cutoff >= close:
        prior = (digest["factor_validation_json"].get("early_briefing") or {}).get("us_market_close") or {}
        if prior.get("session_date") == session.isoformat() and all(
            (cap := _as_tz_datetime(row.get("captured_at"))) is not None and cap <= cutoff
            for row in prior.get("rows", [])
        ):
            rows = prior.get("rows") or []
        if now <= opening and len(rows) < len(US_CASH_INDICES):
            fresh = fetch_us_cash_close(session, cutoff=opening)
            by_symbol = {row["symbol"]: row for row in [*rows, *fresh]}
            rows = [by_symbol[symbol] for symbol in US_CASH_INDICES if symbol in by_symbol]
    cutoff = min(datetime.now(TZ), opening)
    headlines = []
    if cutoff >= close and len(rows) < len(US_CASH_INDICES):
        try:
            headlines = read_records(text(
                "SELECT /*+ MAX_EXECUTION_TIME(5000) */ source,title,publish_time,first_seen_at "
                "FROM st_news_flash WHERE publish_time BETWEEN :close AND :cutoff "
                "AND first_seen_at<=:cutoff AND (title LIKE '%纳指%收盘%' OR title LIKE '%美股%收盘%' "
                "OR title LIKE '%标普%收盘%' OR title LIKE '%道指%收盘%') "
                "ORDER BY publish_time DESC LIMIT 3"
            ), engine, params={"close": close.replace(tzinfo=None), "cutoff": cutoff.replace(tzinfo=None)})
            headlines = [{**row, "publish_time": str(row["publish_time"]),
                          "first_seen_at": str(row["first_seen_at"])} for row in headlines]
        except SQLAlchemyError as exc:
            log.warning("US market close news unavailable for %s: %s", target, type(exc).__name__)
    return {"session_date": session.isoformat(), "rows": rows, "headlines": headlines}, cutoff


def publish_briefing(engine, review_date, *, persist=True):
    digest = load_digest(engine, review_date)
    assert_digest(digest, review_date)
    target = next_session(engine, review_date)
    now = datetime.now(TZ)
    # A late recovery still uses information available before the opening.
    opening = datetime.combine(date.fromisoformat(target), time(9, 30), TZ)
    us_close, cutoff = _briefing_us_close(engine, digest, target, opening, now)
    context = collect_context(engine, review_date, now=cutoff, overnight=True, include_research=False)
    us_close = _merge_us_close_from_external(us_close, context)
    context["us_market_close"] = us_close
    try:
        rot = digest.get("industry_rotation_json") or {}
        context["mainline_radar"] = analyze_mainlines_and_emerging(
            engine,
            review_date,
            ths_sectors=(context.get("theme_evidence") or {}).get("sectors") or [],
            leaders=rot.get("leaders") or [],
            laggards=rot.get("laggards") or [],
            existing_events=(context.get("events") or {}).get("rows") or [],
            external_market_rows=(context.get("external_market") or {}).get("rows") or [],
        )
    except Exception as exc:
        log.warning("Mainline radar unavailable for briefing %s: %s", target, str(exc)[:200])
    review_packet = ((digest.get("factor_validation_json") or {}).get("market_decision") or {}).get("input_packet")
    theme_stocks = [
        {"stock_code": e.get("code"), "short_name": e.get("name")}
        for e in (review_packet.get("entities") or {}).values()
        if isinstance(e, dict) and e.get("kind") == "stock" and e.get("code")
    ] if isinstance(review_packet, dict) else []
    watchlist = _collect_briefing_watchlist(engine, review_date, cutoff, theme_stocks=theme_stocks)
    if isinstance(review_packet, dict):
        try:
            watchlist["watch_pool_table"] = render_watch_pool_table(review_packet)
        except Exception as exc:
            log.warning("Review watch pool table unavailable for briefing %s: %s", target, type(exc).__name__)
    context["watchlist"] = watchlist
    now = datetime.now(TZ)
    facts = {
        "mode": "facts", "status": "COMPLETE", "report_kind": "briefing",
        "review_date": review_date, "next_trade_date": target, "generated_at": now.isoformat(),
        "source_digest_sha256": source_digest_identity(digest),
        "us_market_close": us_close,
        "content": _briefing_facts(digest, target, context),
    }
    if persist:
        _update_report(engine, digest, briefing=facts)
    interpretation = _optional_interpretation(
        engine, digest, kind="briefing", target=target, context=context, now=now,
    )
    if interpretation:
        combined = "\n".join([
            *_briefing_header(digest, target, context),
            "", "## 盘前结论与分时段剧本（Codex 解读）", "",
            _strip_draft_title(interpretation["content"]),
            *_briefing_body(digest, target, context),
        ])
        facts_with_ai = {**facts, "mode": "codex", "interpretation": interpretation,
                         "content": combined}
        if persist:
            _update_report(engine, digest, briefing=facts_with_ai, expected_briefing=facts)
        return facts_with_ai
    return facts
