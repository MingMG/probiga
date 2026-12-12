# -*- coding: utf-8 -*-
"""Unified mainline tracker, emerging-theme predictor, overseas catalyst & rumor verifier.

Feeds consistent, evidence-backed mainline and emerging-theme analysis into:
- Premarket morning briefing (`biz/review/daily_reports.py`)
- Post-close evening review (`biz/review/daily_reports.py`)
- Daily deduction HTML/MP4 studio (`biz/review/deduction_data.py` & `deduction_studio.py`)

Strict evidence policy:
- Never fabricate prices, flows, or verified facts.
- Every catalyst carries an explicit verification tier:
  `AUTHORITATIVE` (国内官方/财经媒体), `OVERSEAS_MEDIA` (海外财经快讯),
  or `UNVERIFIED_RUMOR` (市场热议/未证实小作文).
- Every emerging-theme candidate includes objective evidence, confirmation
  criteria, and an explicit invalidation condition.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import json
import logging
import math
import re
from typing import Any, Mapping, Sequence
from urllib.request import Request, urlopen
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from biz.premarket.theme_forecast import THEME_FAMILIES
from server.common.knowledge_base import list_upcoming_calendar_events

logger = logging.getLogger(__name__)
TZ = ZoneInfo("Asia/Shanghai")

# Sina Finance free 24h global index futures & Asian benchmark endpoints (domestic-reachable).
GLOBAL_FUTURES_SYMBOLS: tuple[tuple[str, str], ...] = (
    ("hf_NQ", "纳斯达克100期货"),
    ("hf_ES", "标普500期货"),
    ("hf_YM", "道琼斯期货"),
    ("hf_NKD", "日经225期货"),
    ("hf_HSI", "恒生指数期货"),
    ("hf_CHA50CFD", "富时A50期货"),
    ("b_KOSPI", "韩国综合指数(韩指)"),
    ("b_TWSE", "台湾加权指数(台指)"),
)

WALLSTREETCN_GLOBAL_API = (
    "https://api-one-wscn.awtmt.com/apiv1/content/lives"
    "?channel=global-channel&client=pc&limit=20"
)
JIN10_FLASH_API = "https://flash-api.jin10.com/get_flash_list?channel=-8200&vip=1"
EASTMONEY_MACRO_ENDPOINTS: tuple[tuple[str, str, str], ...] = (
    ("pmi", "制造业PMI", "https://datacenter-web.eastmoney.com/api/data/v1/get?reportName=RPT_ECONOMY_PMI&columns=REPORT_DATE,MAKE_INDEX&pageSize=2&sortColumns=REPORT_DATE&sortTypes=-1"),
    ("cpi", "CPI同比(%)", "https://datacenter-web.eastmoney.com/api/data/v1/get?reportName=RPT_ECONOMY_CPI&columns=REPORT_DATE,NATIONAL_SAME&pageSize=2&sortColumns=REPORT_DATE&sortTypes=-1"),
    ("retail", "社零总额同比(%)", "https://datacenter-web.eastmoney.com/api/data/v1/get?reportName=RPT_ECONOMY_TOTAL_RETAIL&columns=REPORT_DATE,SAME_RATIO&pageSize=2&sortColumns=REPORT_DATE&sortTypes=-1"),
    ("fai", "固定资产投资累计同比(%)", "https://datacenter-web.eastmoney.com/api/data/v1/get?reportName=RPT_ECONOMY_ASSET_INVEST&columns=REPORT_DATE,BASE_ACCUMULATE&pageSize=2&sortColumns=REPORT_DATE&sortTypes=-1"),
    ("industry", "工业增加值同比(%)", "https://datacenter-web.eastmoney.com/api/data/v1/get?reportName=RPT_ECONOMY_INDUSTRIAL_GROWTH&columns=REPORT_DATE,SAME_RATIO&pageSize=2&sortColumns=REPORT_DATE&sortTypes=-1"),
)

# Public overseas financial & tech RSS feeds (bounded timeout, fail-open).
OVERSEAS_RSS_FEEDS: tuple[tuple[str, str], ...] = (
    ("CNBC Markets", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=20910258"),
    ("CNBC Tech", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=19854910"),
    ("MarketWatch", "https://feeds.content.dowjones.io/public/rss/mw_topstories"),
)

# Extra English/overseas keywords mapped to canonical THEME_FAMILIES keys.
OVERSEAS_FAMILY_KEYWORDS: dict[str, tuple[str, ...]] = {
    "huawei_chain": ("huawei", "harmonyos", "ascend", "hisilicon", "kirin", "smic", "seres", "华为", "鸿蒙", "昇腾", "海思"),
    "ai_compute": (
        "nvidia", "openai", "anthropic", "broadcom", "tsmc", "ai chip", "data center",
        "gpu", "hbm", "blackwell", "rubin", "oracle", "microsoft ai", "gemini", "optical", "cpo",
    ),
    "semiconductor": (
        "semiconductor", "chip", "asml", "foundry", "wafer", "memory", "dram", "nand",
        "export control", "chip ban", "micron", "amd", "intel", "sk hynix", "samsung",
    ),
    "robotics": ("humanoid", "optimus", "tesla bot", "robotics", "boston dynamics", "figure ai", "fanuc"),
    "consumer": (
        "china stimulus", "consumption", "retail sales", "consumer", "tariff", "domestic demand",
        "travel", "tourism", "subsidy", "trade-in", "baijiu", "duty free",
    ),
    "resources": ("gold", "silver", "copper", "oil", "opec", "mining", "rare earth", "lithium", "commodity", "fed rate", "fomc"),
    "battery_lithium": ("battery", "ev ", "electric vehicle", "catl", "lithium", "energy storage", "solid-state"),
    "power_grid": ("power grid", "nuclear", "solar", "wind power", "electricity", "utility", "transformer"),
    "biomedicine": ("fda", "biotech", "pharma", "drug approval", "glp-1", "clinical trial", "oncology"),
    "auto_chain": ("tesla", "autonomous", "fsd", "robotaxi", "ev sales", "byd", "lidar"),
    "defense_aerospace": ("spacex", "starlink", "satellite", "defense", "aerospace", "drone", "military", "geopolit"),
    "software_security": ("cybersecurity", "saas", "cloud software", "fintech", "crypto", "stablecoin"),
    "finance_property": ("fed ", "federal reserve", "rate cut", "treasury yield", "property", "real estate", "pboc", "rrr cut"),
}

# Keywords signaling unverified market chatter / 小作文.
RUMOR_KEYWORDS: tuple[str, ...] = (
    "小作文", "网传", "传闻", "市场传闻", "市场消息", "据悉", "据传", "知情人士",
    "爆料", "辟谣", "澄清", "未证实", "回应传闻", "坊间", "路边社", "rumor", "reportedly", "sources say",
)

# Keywords signaling forward-looking policy / conference / product catalysts.
CATALYST_KEYWORDS: tuple[str, ...] = (
    "发布会", "大会", "重磅", "政策", "会议", "政治局", "经济工作会议", "补贴", "以旧换新",
    "消费券", "降息", "降准", "订单", "中标", "涨价", "断供", "停产", "制裁", "关税",
    "突破", "量产", "首款", "获批", "规划", "launch", "conference", "tariff", "rate cut", "stimulus", "shortage",
)

VERIFICATION_LABELS = {
    "AUTHORITATIVE": "国内财经/公告",
    "OVERSEAS_MEDIA": "海外财经快讯",
    "UNVERIFIED_RUMOR": "未证实传闻/小作文",
}

_EXTERNAL_SYMBOL_TO_FAMILY = {
    "us_ai": "ai_compute",
    "us_semiconductor": "semiconductor",
    "taiwan_semiconductor": "semiconductor",
    "kr_semiconductor": "semiconductor",
    "jp_semiconductor": "semiconductor",
    "us_robotics": "robotics",
    "jp_robotics": "robotics",
    "us_lithium": "battery_lithium",
    "kr_battery": "battery_lithium",
    "jp_battery": "battery_lithium",
    "us_clean_energy": "power_grid",
    "us_biotech": "biomedicine",
    "us_auto": "auto_chain",
    "jp_auto": "auto_chain",
    "us_defense": "defense_aerospace",
    "us_software": "software_security",
    "us_cybersecurity": "software_security",
    "us_consumer": "consumer",
    "us_financial": "finance_property",
    "us_agriculture": "agriculture",
    "gold": "resources",
    "silver": "resources",
    "copper": "resources",
    "crude_oil": "resources",
}

_FAMILY_BY_KEY = {fam.key: fam for fam in THEME_FAMILIES}


def _num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError, OverflowError):
        return None


def match_theme_families(text_blob: str) -> list[str]:
    """Match text against canonical A-share theme families (Chinese + overseas English keywords)."""
    raw = str(text_blob or "").strip()
    if not raw:
        return []
    lower = raw.lower()
    matched: list[str] = []
    for fam in THEME_FAMILIES:
        cn_hit = any(kw.lower() in lower for kw in fam.keywords)
        en_hit = any(kw in lower for kw in OVERSEAS_FAMILY_KEYWORDS.get(fam.key, ()))
        if cn_hit or en_hit:
            matched.append(fam.key)
    return matched


def classify_catalyst_item(
    title: str,
    *,
    source: str = "",
    published_at: str = "",
    origin: str = "domestic",
) -> dict[str, Any]:
    """Classify one news/chatter item with verification tier, rumor flag, and theme family mapping."""
    clean_title = " ".join(str(title or "").split())
    lower = clean_title.lower()
    is_rumor = any(kw in lower for kw in RUMOR_KEYWORDS)
    has_catalyst = any(kw in lower for kw in CATALYST_KEYWORDS)
    families = match_theme_families(clean_title)

    if is_rumor:
        verification = "UNVERIFIED_RUMOR"
    elif origin == "overseas":
        verification = "OVERSEAS_MEDIA"
    else:
        verification = "AUTHORITATIVE"

    return {
        "title": clean_title[:160],
        "source": str(source or ("海外快讯" if origin == "overseas" else "国内资讯")).strip(),
        "published_at": str(published_at or "")[:19],
        "origin": origin,
        "verification": verification,
        "verification_label": VERIFICATION_LABELS[verification],
        "is_rumor": is_rumor,
        "has_catalyst": has_catalyst,
        "families": families,
    }


def fetch_overseas_rss_headlines(
    *,
    feeds: Sequence[tuple[str, str]] = OVERSEAS_RSS_FEEDS,
    timeout_seconds: float = 5.0,
    max_per_feed: int = 8,
) -> list[dict[str, Any]]:
    """Fetch bounded overseas financial/tech headlines via stdlib urllib + XML RSS (fail-open)."""
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for feed_name, url in feeds:
        try:
            req = Request(url, headers={"User-Agent": "ProBigA-MainlineRadar/1.0"})
            with urlopen(req, timeout=timeout_seconds) as resp:
                raw = resp.read(250_000)
            root = ET.fromstring(raw)
            count = 0
            for node in root.findall(".//item"):
                title = " ".join((node.findtext("title") or "").split())
                if len(title) < 10 or title in seen:
                    continue
                pub = (node.findtext("pubDate") or "").strip()[:25]
                item = classify_catalyst_item(title, source=feed_name, published_at=pub, origin="overseas")
                # Keep overseas items that map to an A-share theme or carry a clear macro/policy catalyst.
                if item["families"] or item["has_catalyst"]:
                    seen.add(title)
                    items.append(item)
                    count += 1
                    if count >= max_per_feed:
                        break
        except Exception as exc:
            logger.debug("Overseas RSS fetch skipped for %s: %s", feed_name, exc)
            continue
    return items


def fetch_wallstreetcn_global_flash(*, timeout_seconds: float = 5.0, limit: int = 15) -> list[dict[str, Any]]:
    """Fetch domestic-reachable WallstreetCN global live flash as overseas catalyst fallback."""
    items: list[dict[str, Any]] = []
    try:
        req = Request(WALLSTREETCN_GLOBAL_API, headers={"User-Agent": "Mozilla/5.0 ProBigA/1.0"})
        with urlopen(req, timeout=timeout_seconds) as resp:
            payload = json.loads(resp.read(300_000).decode("utf-8", errors="ignore"))
        raw_items = ((payload.get("data") or {}).get("items") or [])[:limit]
        for row in raw_items:
            text_val = str(row.get("content_text") or row.get("title") or "").strip()
            if len(text_val) < 10:
                continue
            ts = row.get("display_time")
            pub = datetime.fromtimestamp(float(ts), tz=TZ).strftime("%Y-%m-%d %H:%M") if ts else ""
            item = classify_catalyst_item(text_val[:160], source="华尔街见闻全球", published_at=pub, origin="overseas")
            if item["families"] or item["has_catalyst"] or item["is_rumor"]:
                items.append(item)
    except Exception as exc:
        logger.debug("WallstreetCN global flash skipped: %s", exc)
    return items


def fetch_global_index_futures(*, timeout_seconds: float = 5.0) -> dict[str, Any]:
    """Fetch 24h global equity index futures via Sina Finance for pre-open / midday gap forecasting."""
    symbols = ",".join(sym for sym, _ in GLOBAL_FUTURES_SYMBOLS)
    url = f"https://hq.sinajs.cn/list={symbols}"
    rows: list[dict[str, Any]] = []
    try:
        req = Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0 ProBigA/1.0",
                "Referer": "https://finance.sina.com.cn/",
            },
        )
        with urlopen(req, timeout=timeout_seconds) as resp:
            body = resp.read(120_000).decode("gbk", errors="ignore")
        name_map = dict(GLOBAL_FUTURES_SYMBOLS)
        for line in body.splitlines():
            m = re.match(r'^var hq_str_([^=]+)="([^"]*)";', line.strip())
            if not m:
                continue
            sym, csv_val = m.group(1), m.group(2)
            parts = csv_val.split(",")
            if sym.startswith("b_") and len(parts) >= 4:
                price = _num(parts[1])
                chg_pct = _num(parts[3])
                if price is None or chg_pct is None:
                    continue
                rows.append({"symbol": sym, "name": name_map.get(sym, sym), "price": round(price, 2), "change_pct": round(chg_pct, 2)})
                continue
            if len(parts) < 8:
                continue
            price = _num(parts[0])
            prev_close = _num(parts[7])
            if price is None or prev_close is None or prev_close <= 0:
                continue
            chg_pct = round(((price - prev_close) / prev_close) * 100.0, 2)
            rows.append(
                {
                    "symbol": sym,
                    "name": name_map.get(sym, sym),
                    "price": round(price, 2),
                    "change_pct": chg_pct,
                }
            )
    except Exception as exc:
        logger.debug("Global index futures fetch skipped: %s", exc)

    if not rows:
        return {"status": "UNAVAILABLE", "rows": [], "open_bias": "外盘期货实时报价暂不可用"}

    a50 = next((r["change_pct"] for r in rows if r["symbol"] == "hf_CHA50CFD"), None)
    nq = next((r["change_pct"] for r in rows if r["symbol"] == "hf_NQ"), None)
    avg_chg = sum(r["change_pct"] for r in rows) / len(rows)
    ref = a50 if a50 is not None else avg_chg
    if ref >= 0.6 or (nq is not None and nq >= 1.0):
        bias = "外盘期货偏强，预期 A 股/科技方向偏高开修复"
    elif ref <= -0.6 or (nq is not None and nq <= -1.0):
        bias = "外盘期货跳水承压，警惕 A 股低开或科技硬件情绪受抑"
    else:
        bias = "外盘期货窄幅震荡，开盘以平开结构分化为主"

    return {"status": "OK", "rows": rows, "open_bias": bias}


def summarize_external_content_with_gemini(
    content_text: str,
    *,
    source_name: str = "海外媒体/直播",
    detail_level: str = "brief",
    client: Any | None = None,
) -> dict[str, Any]:
    """Summarize overseas broadcast/article into a quick brief or deep read via Gemini API."""
    body = str(content_text or "").strip()
    if not body:
        raise ValueError("content_text cannot be blank")
    from server.common.gemini_api import generate_text

    mode_prompt = (
        "请用 3–5 条精炼中文要点提炼核心事实、涉及行业与潜在 A 股映射（150字内）。"
        if detail_level == "brief"
        else "请做深度精读：1) 核心观点与数据；2) 对应 A 股产业链映射；3) 哪些属于已确认事实、哪些属于未证实预期；4) 观察与证伪条件。"
    )
    res = generate_text(
        f"来源：{source_name}\n\n原文内容：\n{body[:12000]}\n\n{mode_prompt}",
        system_instruction="你是 A 股跨市场投研编辑，只忠实提炼原文，绝不编造数字或结论。",
        client=client,
    )
    return {"source_name": source_name, "detail_level": detail_level, "summary": res["text"], "model": res["model"]}


def fetch_jin10_flash(*, timeout_seconds: float = 5.0, limit: int = 12) -> list[dict[str, Any]]:
    """Fetch Jin10 real-time financial flash headlines (domestic-reachable, fail-open)."""
    items: list[dict[str, Any]] = []
    try:
        req = Request(
            JIN10_FLASH_API,
            headers={
                "User-Agent": "Mozilla/5.0 ProBigA/1.0",
                "x-app-id": "bVBF4FyRTn5NJF5n",
                "x-version": "1.0.0",
            },
        )
        with urlopen(req, timeout=timeout_seconds) as resp:
            payload = json.loads(resp.read(300_000).decode("utf-8", errors="ignore"))
        for row in (payload.get("data") or [])[:limit]:
            content = str(((row.get("data") or {}).get("content")) or "").strip()
            content = re.sub(r"<[^>]+>", "", content).strip()
            if len(content) < 8:
                continue
            pub = str(row.get("time") or "")[:19]
            items.append(classify_catalyst_item(content[:160], source="金十数据", published_at=pub, origin="domestic"))
    except Exception as exc:
        logger.debug("Jin10 flash skipped: %s", exc)
    return items


def fetch_multi_source_flash(engine: Engine | None, trade_date: str, *, fetch_live: bool = True, limit: int = 24) -> list[dict[str, Any]]:
    """Aggregate unified flash stream across 财联社(DB), 华尔街见闻全球, and 金十数据."""
    merged: list[dict[str, Any]] = []
    seen: set[str] = set()

    def _push(rows: Sequence[dict[str, Any]]) -> None:
        for r in rows:
            t = r.get("title") or ""
            if t and t not in seen:
                seen.add(t)
                merged.append(r)

    if engine is not None:
        _push(_fetch_recent_news_and_chatter(engine, trade_date, limit=15))
    if fetch_live:
        _push(fetch_wallstreetcn_global_flash(limit=10))
        _push(fetch_jin10_flash(limit=10))
    return merged[:limit]


def fetch_china_macro_snapshot(*, timeout_seconds: float = 5.0) -> dict[str, Any]:
    """Fetch latest China macro indicators (PMI/CPI/Retail/FAI/Industrial) from Eastmoney public API."""
    indicators: list[dict[str, Any]] = []
    for key, label, url in EASTMONEY_MACRO_ENDPOINTS:
        try:
            req = Request(url, headers={"User-Agent": "Mozilla/5.0 ProBigA/1.0"})
            with urlopen(req, timeout=timeout_seconds) as resp:
                payload = json.loads(resp.read(120_000).decode("utf-8", errors="ignore"))
            rows = ((payload.get("result") or {}).get("data")) or []
            if not rows:
                continue
            latest = rows[0]
            prev = rows[1] if len(rows) >= 2 else {}
            val_col = next((k for k in latest.keys() if k != "REPORT_DATE"), None)
            val = _num(latest.get(val_col)) if val_col else None
            prev_val = _num(prev.get(val_col)) if val_col else None
            indicators.append(
                {
                    "key": key,
                    "label": label,
                    "period": str(latest.get("REPORT_DATE") or "")[:10],
                    "value": round(val, 2) if val is not None else None,
                    "prev_value": round(prev_val, 2) if prev_val is not None else None,
                    "delta": round(val - prev_val, 2) if (val is not None and prev_val is not None) else None,
                }
            )
        except Exception:
            continue
    return {
        "status": "OK" if indicators else "UNAVAILABLE",
        "indicators": indicators,
    }


def build_retail_sentiment_brief(
    engine: Engine | None,
    trade_date: str,
    *,
    radar: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build retail attention & social chatter brief from hot-rank fused stocks, concepts & rumors."""
    hot_stocks: list[dict[str, Any]] = []
    hot_concepts: list[dict[str, Any]] = []
    if engine is not None:
        try:
            with engine.connect() as conn:
                s_rows = conn.execute(
                    text(
                        "SELECT /*+ MAX_EXECUTION_TIME(4000) */ fused_rank, stock_code, short_name, change_pct, industry_name "
                        "FROM st_hot_rank_fused WHERE snapshot_date <= :d ORDER BY snapshot_date DESC, fused_rank ASC LIMIT 10"
                    ),
                    {"d": trade_date},
                ).mappings().all()
                hot_stocks = [dict(r) for r in s_rows]
                c_rows = conn.execute(
                    text(
                        "SELECT /*+ MAX_EXECUTION_TIME(4000) */ `rank`, concept_name, change_pct "
                        "FROM st_hot_concept_ths_daily WHERE snapshot_date <= :d AND plate_type = 1 "
                        "ORDER BY snapshot_date DESC, `rank` ASC LIMIT 6"
                    ),
                    {"d": trade_date},
                ).mappings().all()
                hot_concepts = [dict(r) for r in c_rows]
        except Exception:
            pass

    rumors = list((radar or {}).get("rumor_watch") or [])[:4]
    pos_hot = sum(1 for s in hot_stocks if (_num(s.get("change_pct")) or 0) > 0)
    mood = (
        f"散户最关注前 {len(hot_stocks)} 股中 {pos_hot} 只收红"
        if hot_stocks
        else "散户热股榜数据待同步"
    )
    return {
        "mood_summary": mood,
        "hot_stocks": hot_stocks[:8],
        "hot_concepts": hot_concepts[:6],
        "rumor_count": len(rumors),
        "top_rumors": rumors,
    }


def _fetch_recent_concept_history(engine: Engine, trade_date: str, *, days: int = 10) -> tuple[list[str], list[dict[str, Any]]]:
    """Read last N trading days of THS hot concepts (read-only, bounded)."""
    try:
        with engine.connect() as conn:
            date_rows = conn.execute(
                text(
                    "SELECT /*+ MAX_EXECUTION_TIME(5000) */ DISTINCT snapshot_date "
                    "FROM st_hot_concept_ths_daily WHERE snapshot_date <= :d AND plate_type = 1 "
                    "ORDER BY snapshot_date DESC LIMIT :lim"
                ),
                {"d": trade_date, "lim": max(2, min(int(days), 15))},
            ).scalars().all()
            dates = sorted(str(d)[:10] for d in date_rows if d)
            if not dates:
                return [], []
            rows = conn.execute(
                text(
                    "SELECT /*+ MAX_EXECUTION_TIME(5000) */ snapshot_date, `rank`, concept_name, change_pct "
                    "FROM st_hot_concept_ths_daily "
                    "WHERE snapshot_date >= :d0 AND snapshot_date <= :d1 AND plate_type = 1 AND `rank` <= 20 "
                    "ORDER BY snapshot_date ASC, `rank` ASC"
                ),
                {"d0": dates[0], "d1": dates[-1]},
            ).mappings().all()
            return dates, [dict(r) for r in rows]
    except Exception as exc:
        logger.debug("Recent concept history unavailable: %s", exc)
        return [], []


def _fetch_recent_news_and_chatter(engine: Engine, trade_date: str, *, limit: int = 80) -> list[dict[str, Any]]:
    """Read recent domestic news/announcements from existing tables if available (fail-open)."""
    rows: list[dict[str, Any]] = []
    queries = (
        (
            "domestic",
            "SELECT /*+ MAX_EXECUTION_TIME(4000) */ title, source, publish_time "
            "FROM st_news_flash WHERE DATE(publish_time) <= :d ORDER BY publish_time DESC LIMIT :lim",
        ),
        (
            "domestic",
            "SELECT /*+ MAX_EXECUTION_TIME(4000) */ notice_title AS title, '公告' AS source, notice_date AS publish_time "
            "FROM st_notice_em WHERE notice_date <= :d ORDER BY notice_date DESC LIMIT :lim",
        ),
    )
    for origin, sql in queries:
        try:
            with engine.connect() as conn:
                fetched = conn.execute(text(sql), {"d": trade_date, "lim": limit}).mappings().all()
            for r in fetched:
                title = str(r.get("title") or "").strip()
                if len(title) >= 6:
                    rows.append(
                        classify_catalyst_item(
                            title,
                            source=str(r.get("source") or "国内快讯"),
                            published_at=str(r.get("publish_time") or ""),
                            origin=origin,
                        )
                    )
        except Exception:
            continue
    return rows


def analyze_mainlines_and_emerging(
    engine: Engine | None,
    trade_date: str,
    *,
    ths_sectors: Sequence[Mapping[str, Any]] | None = None,
    leaders: Sequence[Mapping[str, Any]] | None = None,
    laggards: Sequence[Mapping[str, Any]] | None = None,
    existing_events: Sequence[Mapping[str, Any]] | None = None,
    external_market_rows: Sequence[Mapping[str, Any]] | None = None,
    concept_history_override: tuple[list[str], list[dict[str, Any]]] | None = None,
    overseas_headlines_override: Sequence[Mapping[str, Any]] | None = None,
    fetch_live_overseas: bool = True,
) -> dict[str, Any]:
    """Compute current multi-day mainlines, emerging candidates, overseas catalysts, and rumor checks."""
    if concept_history_override is not None:
        dates, history_rows = concept_history_override
    elif engine is not None:
        dates, history_rows = _fetch_recent_concept_history(engine, trade_date, days=10)
    else:
        dates, history_rows = [], []

    # 1. Gather catalysts from domestic DB events + overseas RSS + unverified rumors (小作文).
    catalysts: list[dict[str, Any]] = []
    seen_titles: set[str] = set()

    def _add_cat(item: dict[str, Any]) -> None:
        key = item.get("title") or ""
        if not key or key in seen_titles:
            return
        seen_titles.add(key)
        catalysts.append(item)

    for ev in existing_events or []:
        title = str(ev.get("title") or "").strip()
        if len(title) >= 6:
            src = str(ev.get("source") or "国内资讯")
            origin = "overseas" if any(k in src.lower() for k in ("reuters", "cnbc", "bloomberg", "marketwatch", "wsj", "海外", "外媒")) else "domestic"
            _add_cat(classify_catalyst_item(title, source=src, published_at=str(ev.get("publish_time") or ""), origin=origin))

    if engine is not None and len(catalysts) < 20:
        for item in _fetch_recent_news_and_chatter(engine, trade_date, limit=60):
            _add_cat(item)

    if overseas_headlines_override is not None:
        for raw in overseas_headlines_override:
            _add_cat(
                classify_catalyst_item(
                    str(raw.get("title") or ""),
                    source=str(raw.get("source") or "海外财经快讯"),
                    published_at=str(raw.get("published_at") or raw.get("publish_time") or ""),
                    origin="overseas",
                )
            )
    elif fetch_live_overseas:
        for item in fetch_wallstreetcn_global_flash():
            _add_cat(item)
        for item in fetch_overseas_rss_headlines():
            _add_cat(item)

    upcoming_calendar = list_upcoming_calendar_events(as_of_date=trade_date, horizon_days=14)
    for ev in upcoming_calendar:
        ev_text = f"{ev.get('title', '')} {' '.join(ev.get('themes') or [])}"
        item = classify_catalyst_item(
            f"[未来{ev['days_until']}天·{ev['event_date']}] {ev.get('title', '')}",
            source=f"前瞻日历({ev.get('region', '国内')})",
            published_at=str(ev.get("event_date") or ""),
            origin="overseas" if str(ev.get("region") or "") in {"海外", "美国", "全球"} else "domestic",
        )
        if not item["families"] and ev.get("themes"):
            item["families"] = match_theme_families(ev_text)
        _add_cat(item)

    catalysts_by_family: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for item in catalysts:
        for fam_key in item["families"]:
            catalysts_by_family[fam_key].append(item)

    # 2. Map external market sector/commodity movers (|chg| >= 1.5%) to theme families.
    external_movers_by_family: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in external_market_rows or []:
        sym = str(row.get("symbol") or "")
        chg = _num(row.get("change_pct"))
        fam_key = _EXTERNAL_SYMBOL_TO_FAMILY.get(sym)
        if fam_key and chg is not None and abs(chg) >= 1.5:
            external_movers_by_family[fam_key].append(
                {
                    "symbol": sym,
                    "name": str(row.get("display_name") or sym),
                    "change_pct": round(chg, 2),
                }
            )

    # 3. Aggregate multi-day concept persistence by theme family (and standalone hot concepts).
    recent_5 = set(dates[-5:]) if dates else {trade_date}
    latest_day = dates[-1] if dates else trade_date
    prior_days = set(dates[:-2]) if len(dates) >= 3 else set()

    fam_days_10: dict[str, set[str]] = defaultdict(set)
    fam_days_5: dict[str, set[str]] = defaultdict(set)
    fam_days_prior: dict[str, set[str]] = defaultdict(set)
    fam_today_chg: dict[str, list[float]] = defaultdict(list)
    fam_top_concepts: dict[str, list[str]] = defaultdict(list)
    fam_cum_5d: dict[str, list[float]] = defaultdict(list)

    for row in history_rows:
        d_str = str(row.get("snapshot_date") or "")[:10]
        cname = str(row.get("concept_name") or "").strip()
        chg = _num(row.get("change_pct"))
        if not cname:
            continue
        fams = match_theme_families(cname)
        for fk in fams:
            fam_days_10[fk].add(d_str)
            if d_str in recent_5:
                fam_days_5[fk].add(d_str)
            if d_str in prior_days:
                fam_days_prior[fk].add(d_str)
            if d_str == latest_day:
                if chg is not None:
                    fam_today_chg[fk].append(chg)
                if cname not in fam_top_concepts[fk] and len(fam_top_concepts[fk]) < 4:
                    fam_top_concepts[fk].append(cname)

    # Supplement today's picture from ths_sectors & SW industry leaders/laggards.
    for sec in ths_sectors or []:
        sname = str(sec.get("name") or "").strip()
        chg = _num(sec.get("change_pct"))
        c5 = _num(sec.get("cum_5d_pct") if sec.get("cum_5d_pct") is not None else sec.get("cumulative_return_5d_pct"))
        for fk in match_theme_families(sname):
            fam_days_10[fk].add(latest_day)
            fam_days_5[fk].add(latest_day)
            if chg is not None:
                fam_today_chg[fk].append(chg)
            if c5 is not None:
                fam_cum_5d[fk].append(c5)
            if sname and sname not in fam_top_concepts[fk] and len(fam_top_concepts[fk]) < 4:
                fam_top_concepts[fk].append(sname)

    for grp in (leaders or []):
        iname = str(grp.get("industry_name") or "").strip()
        chg = _num(grp.get("median_return_pct"))
        for fk in match_theme_families(iname):
            if chg is not None:
                fam_today_chg[fk].append(chg)
            if iname and iname not in fam_top_concepts[fk] and len(fam_top_concepts[fk]) < 4:
                fam_top_concepts[fk].append(iname)

    # 4. Score Current Mainlines (persistence >= 3 of last 10 days or >= 2 of last 5 days with positive momentum).
    current_mainlines: list[dict[str, Any]] = []
    emerging_candidates: list[dict[str, Any]] = []

    for fam in THEME_FAMILIES:
        fk = fam.key
        d10 = len(fam_days_10.get(fk, ()))
        d5 = len(fam_days_5.get(fk, ()))
        d_prior = len(fam_days_prior.get(fk, ()))
        today_vals = fam_today_chg.get(fk, [])
        today_avg = round(sum(today_vals) / len(today_vals), 2) if today_vals else None
        cum5_vals = fam_cum_5d.get(fk, [])
        cum5_avg = round(sum(cum5_vals) / len(cum5_vals), 2) if cum5_vals else None

        fam_cats = catalysts_by_family.get(fk, [])
        overseas_cats = [c for c in fam_cats if c["verification"] == "OVERSEAS_MEDIA"]
        rumor_cats = [c for c in fam_cats if c["verification"] == "UNVERIFIED_RUMOR"]
        auth_cats = [c for c in fam_cats if c["verification"] == "AUTHORITATIVE"]
        ext_movers = external_movers_by_family.get(fk, [])
        pos_ext = [m for m in ext_movers if m["change_pct"] >= 1.5]

        # Current mainline criteria: sustained multi-day presence
        if d5 >= 3 or (d10 >= 4 and (today_avg or 0) > -1.0):
            if (today_avg or 0) >= 1.5 and d5 >= 3:
                stage = "持续主升"
            elif (today_avg or 0) <= -1.0:
                stage = "高位分歧/退潮观察"
            elif d5 >= 3:
                stage = "主线震荡轮动"
            else:
                stage = "趋势延续"
            score = d5 * 14.0 + d10 * 5.0 + ((today_avg or 0) * 3.0) + len(auth_cats) * 3.0 + len(overseas_cats) * 2.5
            current_mainlines.append(
                {
                    "family_key": fk,
                    "name": fam.name,
                    "stage": stage,
                    "score": round(score, 1),
                    "days_in_5d": d5,
                    "days_in_10d": d10,
                    "today_avg_pct": today_avg,
                    "cum_5d_pct": cum5_avg,
                    "concepts": fam_top_concepts.get(fk, [])[:4],
                    "catalyst_count": len(fam_cats),
                    "overseas_count": len(overseas_cats),
                    "rumor_count": len(rumor_cats),
                    "top_catalysts": fam_cats[:2],
                    "evidence": (
                        f"近5日上榜 {d5} 天（近10日 {d10} 天）"
                        + (f"，今日均值 {today_avg:+.2f}%" if today_avg is not None else "")
                        + (f"，核心方向：{'/'.join(fam_top_concepts.get(fk, [])[:3])}" if fam_top_concepts.get(fk) else "")
                    ),
                }
            )
            continue

        # Emerging candidate criteria: NOT yet a crowded multi-day mainline, but has forward signals!
        signal_reasons: list[str] = []
        em_score = 0.0
        tape_positive = today_avg is not None and today_avg >= 0.8

        if tape_positive and d_prior <= 1:
            signal_reasons.append(f"低位首次冒头（今日 {today_avg:+.2f}%，前期未拥挤）")
            em_score += 22.0 + min(today_avg or 0, 5.0) * 3.0
        elif tape_positive and (cum5_avg is not None and cum5_avg <= 2.0):
            signal_reasons.append(f"低位蓄势反抽（今日 {today_avg:+.2f}%，5日累计仅 {cum5_avg:+.2f}%）")
            em_score += 18.0

        if pos_ext:
            top_m = max(pos_ext, key=lambda x: x["change_pct"])
            signal_reasons.append(f"外盘共振（{top_m['name']} {top_m['change_pct']:+.2f}%）")
            em_score += 14.0 + min(top_m["change_pct"], 6.0) * 2.0

        if auth_cats:
            signal_reasons.append(f"国内政策/资讯催化 {len(auth_cats)} 条")
            em_score += 12.0 + min(len(auth_cats), 3) * 4.0

        if overseas_cats:
            signal_reasons.append(f"海外快讯催化 {len(overseas_cats)} 条")
            em_score += 11.0 + min(len(overseas_cats), 3) * 3.5

        if rumor_cats:
            if tape_positive:
                signal_reasons.append(f"小作文发酵且盘面已有正向异动（{len(rumor_cats)} 条未证实传闻）")
                em_score += 10.0
            else:
                signal_reasons.append(f"存在未证实传闻/小作文 {len(rumor_cats)} 条（盘面尚未共振，谨防证伪）")
                em_score += 4.5

        if em_score >= 12.0 and signal_reasons:
            if rumor_cats and not auth_cats and not overseas_cats:
                em_stage = "传闻发酵待验证"
            elif tape_positive and (auth_cats or overseas_cats or pos_ext):
                em_stage = "潜在新主线启动"
            elif tape_positive:
                em_stage = "高低切低位试盘"
            else:
                em_stage = "催化酝酿观察"

            emerging_candidates.append(
                {
                    "family_key": fk,
                    "name": fam.name,
                    "stage": em_stage,
                    "score": round(em_score, 1),
                    "today_avg_pct": today_avg,
                    "cum_5d_pct": cum5_avg,
                    "concepts": fam_top_concepts.get(fk, [])[:3],
                    "evidence": "；".join(signal_reasons[:3]),
                    "top_catalysts": fam_cats[:2],
                    "has_unverified_rumor": bool(rumor_cats),
                    "confirm_condition": "次日板块继续放量收阳，且出现 ≥2 只连板或大成交核心股带队确认梯队。",
                    "invalidation_condition": (
                        "次日高开低走翻绿、跌破启动日低点"
                        + ("，或相关传闻遭官方/公司澄清证伪。" if rumor_cats else "，或无后续资金承接。")
                    ),
                }
            )

    current_mainlines.sort(key=lambda x: x["score"], reverse=True)
    emerging_candidates.sort(key=lambda x: x["score"], reverse=True)

    # 5. Rumor / 小作文 dedicated watch list (explicitly separated & tagged unverified).
    rumor_watch: list[dict[str, Any]] = []
    for item in catalysts:
        if not item["is_rumor"]:
            continue
        fam_names = [_FAMILY_BY_KEY[fk].name for fk in item["families"] if fk in _FAMILY_BY_KEY]
        tape_hit = any((sum(fam_today_chg[fk]) / len(fam_today_chg[fk])) >= 0.8 for fk in item["families"] if fam_today_chg.get(fk))
        rumor_watch.append(
            {
                "title": item["title"],
                "source": item["source"],
                "published_at": item["published_at"],
                "verification_label": item["verification_label"],
                "mapped_themes": fam_names or ["未归类题材"],
                "tape_resonance": "盘面已有正向异动（仍须防澄清）" if tape_hit else "纯传闻发酵，盘面尚未放量验证",
                "invalidation": "若公司/监管澄清或次日冲高回落缩量，立刻视为证伪退出。",
            }
        )
        if len(rumor_watch) >= 5:
            break

    overseas_highlights = [c for c in catalysts if c["verification"] == "OVERSEAS_MEDIA"][:5]

    return {
        "schema_version": "probiga.mainline-radar.v1",
        "trade_date": trade_date,
        "lookback_days": len(dates),
        "current_mainlines": current_mainlines[:3],
        "emerging_candidates": emerging_candidates[:3],
        "overseas_highlights": overseas_highlights,
        "upcoming_calendar": upcoming_calendar[:6],
        "rumor_watch": rumor_watch,
    }


def render_mainline_radar_markdown(radar: Mapping[str, Any], *, mode: str = "review") -> str:
    """Render current mainlines, emerging candidates, overseas catalysts & rumor checks as Markdown."""
    heading = "## 当前主线追踪与潜在新主线预判" if mode == "review" else "## 今日主线延续与可能走出的潜在新主线"
    lines: list[str] = [heading, ""]

    mainlines = radar.get("current_mainlines") or []
    lines.append("### 1. 当前主线（近5–10日持续性判定）")
    if mainlines:
        for idx, m in enumerate(mainlines[:3], start=1):
            lines.append(
                f"- **{idx}. {m['name']}（{m['stage']}）**：{m['evidence']}"
            )
            for cat in (m.get("top_catalysts") or [])[:1]:
                lines.append(f"  - 催化线索〔{cat['verification_label']}｜{cat['source']}〕：{cat['title']}")
    else:
        lines.append("- 近5–10日暂无单一板块形成绝对持续主线，当前以快速轮动为主，重点看下方潜在启动方向。")

    emerging = radar.get("emerging_candidates") or []
    lines.extend(["", "### 2. 可能走出的潜在新主线（潜伏/试盘候选）"])
    if emerging:
        for idx, e in enumerate(emerging[:3], start=1):
            lines.append(f"- **{idx}. {e['name']}〔{e['stage']}〕**：{e['evidence']}")
            for cat in (e.get("top_catalysts") or [])[:1]:
                lines.append(f"  - 驱动线索〔{cat['verification_label']}｜{cat['source']}〕：{cat['title']}")
            lines.append(f"  - 确认条件：{e['confirm_condition']}｜失效条件：{e['invalidation_condition']}")
    else:
        lines.append("- 当前尚无满足「低位放量/高低切 + 明确催化」共振的新主线候选，继续观察开盘资金流向。")

    overseas = radar.get("overseas_highlights") or []
    if overseas:
        lines.extend(["", "### 3. 海外财经与科技催化映射"])
        for ov in overseas[:4]:
            mapped = "、".join(_FAMILY_BY_KEY[fk].name for fk in (ov.get("families") or []) if fk in _FAMILY_BY_KEY) or "宏观/跨市场"
            lines.append(f"- 〔{ov['verification_label']}｜{ov['source']}〕{ov['title']} → 映射：**{mapped}**")

    rumors = radar.get("rumor_watch") or []
    if rumors:
        lines.extend(["", "### 4. 市场热议与小作文核验（未证实，仅供盘面验证）"])
        for rm in rumors[:4]:
            themes = "、".join(rm.get("mapped_themes") or [])
            lines.append(
                f"- 〔{rm['verification_label']}〕{rm['title']} → 对应：**{themes}**｜{rm['tape_resonance']}｜{rm['invalidation']}"
            )

    calendar = radar.get("upcoming_calendar") or []
    if calendar:
        lines.extend(["", "### 5. 未来 14 天前瞻催化日历"])
        for ev in calendar[:5]:
            lines.append(f"- **{ev['event_date']}（{ev['days_until']}天后）**〔{ev.get('region', '国内')}〕{ev['title']}")

    return "\n".join(lines)
