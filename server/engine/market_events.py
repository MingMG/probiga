# -*- coding: utf-8 -*-
"""Unified Structured Market Event Stream (P4).

Transforms raw ``st_news_flash`` and ``si_notice_eastmoney`` items into
deduplicated structured events tied to the unified Market Truth mainlines:
  - priority: P0_CRITICAL / P1_HIGH / P2_NORMAL
  - matched_mainlines + matched_stocks (up to 5)
  - direction: BULLISH / BEARISH / NEUTRAL_MIXED
  - digestion: FRESH (<3% 3d) / PARTIALLY_PRICED (3%~8%) / PRICED_IN (>8%)
  - market_reaction: sector change, leader reaction, and end-to-end latency
"""
from __future__ import annotations

from datetime import datetime, timedelta
import hashlib
import json
import re
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Engine

from server.engine.market_truth import _kv_read, _kv_write

SCHEMA = "probiga.market-event-stream.v1"
EVENT_STREAM_KEY = "_market_event_stream"
MAX_EVENTS = 160
SHANGHAI = ZoneInfo("Asia/Shanghai")

_P0_KEYWORDS = (
    "央行", "降准", "降息", "政治局", "国务院", "证监会", "金融监管总局", "印花税",
    "重大资产重组", "停牌", "退市风险", "立案调查", "违规担保", "关税", "制裁",
    "美联储", "非农", "战争", "冲突升级", "突发", "重磅", "平准基金", "国常会",
)
_P1_KEYWORDS = (
    "发改委", "工信部", "商务部", "财政部", "能源局", "人工智能", "算力", "芯片",
    "半导体", "机器人", "低空经济", "商业航天", "固态电池", "创新药", "业绩预增",
    "业绩预亏", "大额订单", "中标", "涨价", "产能", "回购", "增持", "减持", "并购",
)
_BULLISH_WORDS = (
    "降准", "降息", "利好", "超预期", "大增", "预增", "扭亏", "突破", "获批",
    "中标", "大额订单", "回购", "增持", "扶持", "补贴", "提速", "新高", "涨价",
)
_BEARISH_WORDS = (
    "立案", "退市", "预亏", "下滑", "减持", "违规", "警示函", "制裁", "加征关税",
    "停产", "违约", "暴跌", "收紧", "核查", "风险提示", "终止重组", "下修",
)
# Anti-Trap Item 8: Global macro / US tech / commodity / geopolitics keywords & A-share sector mapping
_GLOBAL_KEYWORDS = (
    "美联储", "美债", "美元", "人民币汇率", "离岸人民币", "非农", "美国CPI", "FOMC", "欧央行", "日本央行",
    "关税", "制裁", "出口管制", "实体清单", "地缘", "冲突", "战争", "OPEC",
    "美股", "纳斯达克", "纳指", "标普", "道指", "中概", "A50", "英伟达", "NVIDIA", "特斯拉", "OpenAI",
    "苹果", "微软", "谷歌", "台积电", "三星", "原油", "黄金", "白银", "伦铜", "LME", "COMEX",
)
_GLOBAL_SECTOR_RULES: tuple[tuple[tuple[str, ...], list[str]], ...] = (
    (("英伟达", "NVIDIA", "OpenAI", "台积电", "三星", "半导体", "算力", "AI"), ["AI算力", "光模块", "半导体"]),
    (("黄金", "白银", "原油", "OPEC", "铜", "伦铜", "大宗"), ["黄金", "油气资源", "有色金属"]),
    (("特斯拉", "机器人", "发那科", "自动驾驶"), ["人形机器人", "智能驾驶"]),
    (("关税", "制裁", "出口管制", "实体清单"), ["国产替代", "自主可控", "信创/稀土"]),
    (("美联储", "降息", "加息", "美债", "汇率", "美元", "非农", "纳指", "A50", "中概"), ["外资风格/高股息与成长切换"]),
)
_EXTERNAL_SYMBOL_A_SHARE_MAP: dict[str, tuple[str, list[str]]] = {
    "us_semiconductor": ("美股半导体ETF", ["半导体", "AI算力", "光模块"]),
    "us_ai": ("美股人工智能ETF", ["AI算力", "光模块", "软件应用"]),
    "taiwan_semiconductor": ("台积电", ["半导体", "先进封装"]),
    "us_robotics": ("美股机器人ETF", ["人形机器人", "自动化"]),
    "us_auto": ("美股汽车ETF", ["新能源车", "智能驾驶"]),
    "gold": ("黄金", ["黄金", "贵金属"]),
    "silver": ("白银", ["贵金属", "有色金属"]),
    "crude_oil": ("原油", ["油气开采", "化工"]),
    "copper": ("铜", ["有色金属", "工业金属"]),
    "nasdaq": ("纳斯达克", ["科技成长风格"]),
    "a50": ("富时A50期货", ["A股大盘权重与开盘情绪"]),
    "hang_seng": ("恒生指数", ["港股联动与外资风险偏好"]),
    "usdcnh": ("美元兑人民币", ["汇率敏感/外资流向"]),
    "us10y": ("美债10Y收益率", ["成长股估值与高股息风格"]),
    "vix": ("VIX恐慌指数", ["全球风险偏好/防核警报"]),
}


def map_global_text_to_a_share(text_blob: str) -> tuple[bool, list[str]]:
    """Detect whether a news/event is global-macro/overseas and map it to A-share sectors."""
    is_global = any(k in text_blob for k in _GLOBAL_KEYWORDS)
    if not is_global:
        return False, []
    sectors: list[str] = []
    for kws, mapped in _GLOBAL_SECTOR_RULES:
        if any(k in text_blob for k in kws):
            for s in mapped:
                if s not in sectors:
                    sectors.append(s)
    return True, sectors[:4]


def build_global_macro_panorama(
    engine: Engine,
    *,
    cutoff_at: str | None = None,
) -> dict[str, Any]:
    """Item 8: Read st_external_market_context (strictly <= cutoff_at) & map overseas moves to A-share sectors."""
    key_syms = tuple(_EXTERNAL_SYMBOL_A_SHARE_MAP.keys())
    ph = ",".join(f":es{i}" for i in range(len(key_syms)))
    params: dict[str, Any] = {f"es{i}": s for i, s in enumerate(key_syms)}
    cut_sql = ""
    if cutoff_at:
        cut_sql = "AND captured_at <= :cut"
        params["cut"] = str(cutoff_at)[:19]

    latest_by_sym: dict[str, dict[str, Any]] = {}
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"""
                    SELECT symbol, display_name, price, change_pct, market_time, captured_at
                      FROM st_external_market_context
                     WHERE symbol IN ({ph})
                       AND availability = 'available'
                       {cut_sql}
                     ORDER BY captured_at DESC
                     LIMIT 200
                    """
                ),
                params,
            ).mappings().all()
        for r in rows:
            sym = str(r["symbol"] or "")
            if sym and sym not in latest_by_sym and r.get("change_pct") is not None:
                latest_by_sym[sym] = {
                    "symbol": sym,
                    "name": str(r.get("display_name") or _EXTERNAL_SYMBOL_A_SHARE_MAP[sym][0]),
                    "price": round(float(r.get("price") or 0.0), 4),
                    "change_pct": round(float(r["change_pct"]), 2),
                    "market_time": str(r.get("market_time") or "")[:19],
                    "a_share_sectors": list(_EXTERNAL_SYMBOL_A_SHARE_MAP[sym][1]),
                }
    except Exception:
        pass

    signals: list[dict[str, Any]] = []
    bullish_sectors: list[str] = []
    bearish_sectors: list[str] = []
    for sym, info in latest_by_sym.items():
        chg = float(info["change_pct"])
        if sym == "vix":
            if chg >= 8.0:
                signals.append({**info, "direction": "BEARISH", "summary": f"VIX恐慌飙升 {chg:+.2f}% → 压制全球风险偏好"})
            continue
        if abs(chg) >= 1.2:
            direction = "BULLISH" if chg > 0 else "BEARISH"
            if sym in {"usdcnh", "us10y"}:
                direction = "BEARISH" if chg > 0 else "BULLISH"
            sec_txt = "/".join(info["a_share_sectors"][:2])
            signals.append({
                **info,
                "direction": direction,
                "summary": f"{info['name']} {chg:+.2f}% → 映射A股【{sec_txt}】({'利好' if direction == 'BULLISH' else '承压'})",
            })
            for s in info["a_share_sectors"]:
                if direction == "BULLISH" and s not in bullish_sectors:
                    bullish_sectors.append(s)
                elif direction == "BEARISH" and s not in bearish_sectors:
                    bearish_sectors.append(s)

    signals.sort(key=lambda x: abs(float(x.get("change_pct") or 0.0)), reverse=True)
    return {
        "status": "READY" if latest_by_sym else "UNAVAILABLE",
        "cutoff_at": str(cutoff_at or ""),
        "tracked_count": len(latest_by_sym),
        "key_quotes": list(latest_by_sym.values())[:10],
        "signals": signals[:6],
        "bullish_a_share_sectors": bullish_sectors[:6],
        "bearish_a_share_sectors": bearish_sectors[:6],
    }


def _now_shanghai() -> datetime:
    return datetime.now(SHANGHAI).replace(tzinfo=None, microsecond=0)


def classify_event_item(
    *,
    title: str,
    content: str = "",
    source: str = "news_flash",
    published_at: str = "",
    mainlines: Sequence[Mapping[str, Any]] = (),
    holding_codes: Mapping[str, str] | None = None,
    raw_stocks: Sequence[str] = (),
) -> dict[str, Any]:
    """Deterministically classify one news/notice item with all 5 required fields."""
    text_blob = f"{title} {content}".strip()
    holding_codes = holding_codes or {}

    # 1. Match active mainlines & stocks
    matched_mainlines: list[dict[str, Any]] = []
    matched_stocks: list[dict[str, str]] = []
    seen_stock_codes: set[str] = set()

    for ml in mainlines:
        ml_name = str(ml.get("name") or "")
        if not ml_name:
            continue
        tokens = [t for t in re.split(r"[、/，,\s]+", ml_name) if len(t) >= 2]
        if ml_name in text_blob or any(tok in text_blob for tok in tokens):
            matched_mainlines.append(
                {
                    "concept_code": str(ml.get("concept_code") or ml_name),
                    "name": ml_name,
                    "stage": str(ml.get("stage") or ""),
                    "change_pct": ml.get("change_pct"),
                    "cum_3d_pct": ml.get("cum_3d_pct"),
                }
            )
            for s in list(ml.get("leaders") or [])[:2] + list(ml.get("mid_caps") or [])[:1]:
                sc = str(s.get("stock_code") or "")
                if sc and sc not in seen_stock_codes and len(matched_stocks) < 5:
                    seen_stock_codes.add(sc)
                    matched_stocks.append({"stock_code": sc, "stock_name": str(s.get("stock_name") or sc)})

    # Explicit stock codes from item or holding match
    for code in raw_stocks:
        sc = str(code or "").strip()[:6]
        if len(sc) == 6 and sc.isdigit() and sc not in seen_stock_codes and len(matched_stocks) < 5:
            seen_stock_codes.add(sc)
            matched_stocks.append({"stock_code": sc, "stock_name": holding_codes.get(sc, sc)})

    hits_holding = any(
        (code in text_blob or (name and len(name) >= 2 and name in text_blob) or code in seen_stock_codes)
        for code, name in holding_codes.items()
    )
    if hits_holding:
        for code, name in holding_codes.items():
            if (code in text_blob or (name and len(name) >= 2 and name in text_blob)) and code not in seen_stock_codes and len(matched_stocks) < 5:
                seen_stock_codes.add(code)
                matched_stocks.append({"stock_code": code, "stock_name": name or code})

    # 2. Direction (BULLISH / BEARISH / NEUTRAL_MIXED)
    bull_hits = sum(1 for w in _BULLISH_WORDS if w in text_blob)
    bear_hits = sum(1 for w in _BEARISH_WORDS if w in text_blob)
    if bull_hits > 0 and bear_hits == 0:
        direction = "BULLISH"
    elif bear_hits > 0 and bull_hits == 0:
        direction = "BEARISH"
    elif bull_hits >= bear_hits + 2:
        direction = "BULLISH"
    elif bear_hits >= bull_hits + 2:
        direction = "BEARISH"
    else:
        direction = "NEUTRAL_MIXED"

    # 3. Priority (P0_CRITICAL / P1_HIGH / P2_NORMAL)
    # Match P0 keywords strictly on title to avoid boilerplate body matches; ignore routine ETF premium suspensions.
    title_clean = str(title or "").strip()
    is_routine_etf_halt = ("ETF" in title_clean.upper()) and ("停牌" in title_clean)
    p0_hit = (not is_routine_etf_halt) and any(k in title_clean for k in _P0_KEYWORDS)
    p1_hit = any(k in title_clean for k in _P1_KEYWORDS)
    if p0_hit or (hits_holding and (source == "notice" or bear_hits > 0)):
        priority = "P0_CRITICAL"
    elif p1_hit or matched_mainlines or hits_holding:
        priority = "P1_HIGH"
    else:
        priority = "P2_NORMAL"

    # 4. Digestion level based on matched mainline 3-day cumulative gain
    if matched_mainlines:
        max_3d = max(float(m.get("cum_3d_pct") or 0.0) for m in matched_mainlines)
        if max_3d > 8.0:
            digestion = "PRICED_IN"
            digestion_label = f"已透支/充分消化(板块3日{max_3d:+.1f}%)"
        elif max_3d >= 3.0:
            digestion = "PARTIALLY_PRICED"
            digestion_label = f"部分兑现(板块3日{max_3d:+.1f}%)"
        else:
            digestion = "FRESH"
            digestion_label = f"未充分消化(板块3日{max_3d:+.1f}%)"
    else:
        digestion = "FRESH"
        digestion_label = "新增催化（待市场定价）"

    # 5. Market reaction linkage & latency
    reaction_parts: list[str] = []
    for ml in matched_mainlines[:2]:
        chg = ml.get("change_pct")
        if chg is not None:
            reaction_parts.append(f"{ml['name']} {float(chg):+.2f}%")
    if matched_mainlines:
        # Attach leader move if available from parent mainline
        ml0 = next((m for m in mainlines if str(m.get("name")) == matched_mainlines[0]["name"]), None)
        if ml0 and ml0.get("leaders"):
            ld = ml0["leaders"][0]
            reaction_parts.append(f"龙头{ld.get('stock_name')} {float(ld.get('change_pct') or 0):+.2f}%")

    latency_sec: int | None = None
    if published_at:
        try:
            pub_dt = datetime.fromisoformat(str(published_at).replace("Z", "")[:19])
            latency_sec = max(0, int((_now_shanghai() - pub_dt).total_seconds()))
        except ValueError:
            pass

    is_global, global_sectors = map_global_text_to_a_share(text_blob)
    event_id = hashlib.sha256(f"{source}:{published_at[:16]}:{title[:80]}".encode("utf-8")).hexdigest()[:16]
    return {
        "event_id": event_id,
        "source": source,
        "region": "GLOBAL" if is_global else "DOMESTIC",
        "global_a_share_mapping": global_sectors,
        "published_at": str(published_at)[:19],
        "title": title[:160],
        "priority": priority,
        "direction": direction,
        "direction_label": {"BULLISH": "利好", "BEARISH": "利空", "NEUTRAL_MIXED": "中性/分化"}[direction],
        "digestion": digestion,
        "digestion_label": digestion_label,
        "hits_holding": hits_holding,
        "matched_mainlines": [m["name"] for m in matched_mainlines],
        "matched_stocks": matched_stocks,
        "market_reaction": (
            " · ".join(reaction_parts)
            if reaction_parts
            else (f"海外映射→{'/'.join(global_sectors)}" if global_sectors else "暂无显著板块联动")
        ),
        "latency_seconds": latency_sec,
    }


def _load_holding_map(engine: Engine) -> dict[str, str]:
    holdings: dict[str, str] = {}
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    "SELECT stock_code, COALESCE(short_name, stock_code) "
                    "FROM sm_stock_snapshot WHERE is_holding = 1 LIMIT 80"
                )
            ).fetchall()
        for code, name in rows:
            holdings[str(code)] = str(name or code)
    except Exception:
        pass
    return holdings


def build_and_persist_event_stream(
    engine: Engine,
    market_truth: Mapping[str, Any],
    *,
    hours: int = 24,
    persist: bool = True,
) -> dict[str, Any]:
    """Scan recent news flashes + holding notices into structured P0/P1 events."""
    now_dt = _now_shanghai()
    cutoff = (now_dt - timedelta(hours=max(1, int(hours)))).strftime("%Y-%m-%d %H:%M:%S")
    mainlines = list(market_truth.get("mainlines") or [])
    holdings = _load_holding_map(engine)
    raw_items: list[dict[str, Any]] = []

    with engine.connect() as conn:
        try:
            n_rows = conn.execute(
                text(
                    """
                    SELECT title, LEFT(COALESCE(content, ''), 300), publish_time, COALESCE(stocks, '')
                      FROM st_news_flash
                     WHERE publish_time >= :cut
                     ORDER BY publish_time DESC
                     LIMIT 400
                    """
                ),
                {"cut": cutoff},
            ).fetchall()
            for title, content, pub, stocks in n_rows:
                codes = re.findall(r"\b\d{6}\b", str(stocks or ""))
                raw_items.append(
                    {
                        "source": "news_flash",
                        "title": str(title or "").strip(),
                        "content": str(content or "").strip(),
                        "published_at": str(pub or "")[:19],
                        "raw_stocks": codes,
                    }
                )
        except Exception:
            pass

        if holdings:
            h_codes = sorted(holdings)[:40]
            ph = ",".join(f":h{i}" for i in range(len(h_codes)))
            notice_cut = (now_dt - timedelta(hours=max(48, int(hours)))).strftime("%Y-%m-%d")
            try:
                e_rows = conn.execute(
                    text(
                        f"""
                        SELECT stock_code, title, notice_date
                          FROM si_notice_eastmoney
                         WHERE stock_code IN ({ph})
                           AND notice_date >= :ncut
                         ORDER BY notice_date DESC
                         LIMIT 80
                        """
                    ),
                    {"ncut": notice_cut, **{f"h{i}": c for i, c in enumerate(h_codes)}},
                ).fetchall()
                for sc, title, nd in e_rows:
                    raw_items.append(
                        {
                            "source": "notice",
                            "title": f"[{holdings.get(str(sc), str(sc))}] {str(title or '').strip()}",
                            "content": "",
                            "published_at": f"{str(nd)[:10]} 00:00:00",
                            "raw_stocks": [str(sc)],
                        }
                    )
            except Exception:
                pass

    classified: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for item in raw_items:
        if not item["title"]:
            continue
        ev = classify_event_item(
            title=item["title"],
            content=item["content"],
            source=item["source"],
            published_at=item["published_at"],
            mainlines=mainlines,
            holding_codes=holdings,
            raw_stocks=item["raw_stocks"],
        )
        if ev["priority"] == "P2_NORMAL" or ev["event_id"] in seen_ids:
            continue
        seen_ids.add(ev["event_id"])
        classified.append(ev)

    # Sort: P0 first, holding hits first, newest first
    prio_rank = {"P0_CRITICAL": 0, "P1_HIGH": 1, "P2_NORMAL": 2}
    classified.sort(
        key=lambda x: (prio_rank.get(x["priority"], 9), 0 if x["hits_holding"] else 1, x["published_at"]),
    )
    # Keep newest within same priority
    p0 = sorted([e for e in classified if e["priority"] == "P0_CRITICAL"], key=lambda x: x["published_at"], reverse=True)
    p1 = sorted([e for e in classified if e["priority"] == "P1_HIGH"], key=lambda x: x["published_at"], reverse=True)
    ordered = (p0[:40] + p1[:80])[:MAX_EVENTS]
    domestic_events = [e for e in ordered if e.get("region") != "GLOBAL"][:30]
    global_events = [e for e in ordered if e.get("region") == "GLOBAL"][:30]
    global_panorama = build_global_macro_panorama(engine)

    doc = {
        "schema": SCHEMA,
        "trade_date": str(market_truth.get("trade_date") or ""),
        "updated_at": now_dt.strftime("%Y-%m-%d %H:%M:%S"),
        "p0_count": len(p0),
        "p1_count": len(p1),
        "domestic_count": len(domestic_events),
        "global_count": len(global_events),
        "events": ordered,
        "domestic_events": domestic_events,
        "global_events": global_events,
        "global_macro_panorama": global_panorama,
    }
    if persist:
        _kv_write(engine, EVENT_STREAM_KEY, doc, updated_by="market_events")
    return doc


def apply_intraday_sector_resonance(
    engine: Engine,
    events: Sequence[Mapping[str, Any]],
    *,
    mainlines: Sequence[Mapping[str, Any]] = (),
    window_minutes: int = 10,
    min_window_gain_pct: float = 0.5,
) -> list[dict[str, Any]]:
    """Item 8: Verify whether each intraday P0/P1 event actually triggered real sector price/capital resonance.

    Checks recent 3-10m concept minute impulse (``sm_concept_east_minute``) and latest concept flow
    (``sm_concept_capital_flow_east`` / ``sm_concept_east_current``), attaching top leading stock and
    sector net inflow so WeCom intraday push drops unresonated news noise.
    """
    out = [dict(e) for e in events]
    if not out:
        return out

    ml_by_name = {str(m.get("name") or ""): dict(m) for m in mainlines if m.get("name")}
    target_names: set[str] = set()
    for ev in out:
        for nm in (ev.get("matched_mainlines") or []):
            target_names.add(str(nm))

    # Query latest sector short-window impulse + net flow (fail-safe on minimal SQLite DB)
    sec_stats: dict[str, dict[str, Any]] = {}
    if target_names:
        now_dt = _now_shanghai()
        win_start = (now_dt - timedelta(minutes=max(3, int(window_minutes)))).strftime("%Y-%m-%d %H:%M:%S")
        with engine.connect() as conn:
            code_to_name: dict[str, str] = {}
            for nm in target_names:
                ml = ml_by_name.get(nm) or {}
                cc = str(ml.get("concept_code") or "")
                if cc:
                    code_to_name[cc] = nm
            try:
                flow_rows = conn.execute(
                    text(
                        "SELECT index_code, index_name, change_pct, main_net_inflow, stock_code, stock_name "
                        "FROM sm_concept_capital_flow_east WHERE days_type = 1 ORDER BY snapshot_at DESC LIMIT 400"
                    )
                ).fetchall()
                for ic, inm, chg, net, lsc, lsn in flow_rows:
                    nm_key = str(inm or "")
                    if nm_key not in target_names and str(ic or "") not in code_to_name:
                        continue
                    resolved = nm_key if nm_key in target_names else code_to_name[str(ic)]
                    if resolved not in sec_stats:
                        sec_stats[resolved] = {
                            "concept_code": str(ic or ""),
                            "change_pct": float(chg or 0.0),
                            "net_inflow_yi": round(float(net or 0.0) / 1e8, 2),
                            "leader_code": str(lsc or ""),
                            "leader_name": str(lsn or ""),
                            "window_gain_pct": None,
                        }
            except Exception:
                pass

            c_codes = [v["concept_code"] for v in sec_stats.values() if v.get("concept_code")] or list(code_to_name.keys())
            if c_codes:
                ph = ",".join(f":mc{i}" for i in range(len(c_codes)))
                try:
                    m_rows = conn.execute(
                        text(
                            f"SELECT index_code, trade_time, price, change_pct "
                            f"FROM sm_concept_east_minute "
                            f"WHERE index_code IN ({ph}) AND trade_time >= :ws "
                            f"ORDER BY index_code, trade_time ASC"
                        ),
                        {"ws": win_start, **{f"mc{i}": c for i, c in enumerate(c_codes)}},
                    ).fetchall()
                    by_ic: dict[str, list[tuple[float, float]]] = {}
                    for ic, _, px, chg in m_rows:
                        by_ic.setdefault(str(ic), []).append((float(px or 0.0), float(chg or 0.0)))
                    for nm_key, st in sec_stats.items():
                        pts = by_ic.get(st.get("concept_code") or "")
                        if pts and len(pts) >= 2 and pts[0][0] > 0:
                            st["window_gain_pct"] = round((pts[-1][0] / pts[0][0] - 1.0) * 100.0, 2)
                            st["change_pct"] = round(pts[-1][1], 2)
                except Exception:
                    pass

    for ev in out:
        best_res: dict[str, Any] | None = None
        best_nm = ""
        for nm in (ev.get("matched_mainlines") or []):
            st = sec_stats.get(str(nm))
            if not st:
                ml = ml_by_name.get(str(nm))
                if ml:
                    ld0 = (ml.get("leaders") or [{}])[0]
                    st = {
                        "change_pct": float(ml.get("change_pct") or 0.0),
                        "net_inflow_yi": float(ml.get("net_inflow_yi") or 0.0),
                        "leader_code": str(ld0.get("stock_code") or ""),
                        "leader_name": str(ld0.get("stock_name") or ""),
                        "window_gain_pct": None,
                    }
            if st:
                if best_res is None or float(st.get("change_pct") or 0.0) > float(best_res.get("change_pct") or 0.0):
                    best_res = st
                    best_nm = str(nm)

        if best_res is not None:
            w_gain = best_res.get("window_gain_pct")
            day_chg = float(best_res.get("change_pct") or 0.0)
            net_yi = float(best_res.get("net_inflow_yi") or 0.0)
            resonated = bool(
                (w_gain is not None and w_gain >= min_window_gain_pct and net_yi >= 0.0)
                or (day_chg >= 0.8 and net_yi > 0.0)
            )
            ld_txt = f"龙头 {best_res['leader_name']}({best_res['leader_code']})" if best_res.get("leader_name") else ""
            w_txt = f"短窗 {w_gain:+.2f}% / " if w_gain is not None else ""
            ev["capital_resonated"] = resonated
            ev["resonance_sector"] = best_nm
            ev["resonance_net_inflow_yi"] = net_yi
            ev["resonance_leader"] = ld_txt
            ev["resonance_note"] = (
                f"资金真认了：{best_nm} {w_txt}日涨 {day_chg:+.2f}% · 净流入 {net_yi:+.2f}亿"
                + (f" · {ld_txt}" if ld_txt else "")
                if resonated
                else f"资金未共振({best_nm} {w_txt}日涨 {day_chg:+.2f}% / 净流入 {net_yi:+.2f}亿)，过滤不推"
            )
        else:
            ev["capital_resonated"] = False
            ev["resonance_note"] = "未匹配到板块资金共振，过滤噪声"
    return out


def load_event_stream(engine: Engine) -> dict[str, Any]:
    doc = _kv_read(engine, EVENT_STREAM_KEY)
    if doc and isinstance(doc.get("events"), list):
        return doc
    return {"schema": SCHEMA, "trade_date": "", "updated_at": "", "p0_count": 0, "p1_count": 0, "events": []}
