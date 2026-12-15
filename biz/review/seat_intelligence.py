"""Public LHB seat reference tags and strictly PIT 90-day next-session stats.

Reference aliases describe widely used public market nicknames for brokerage
branches; they never assert verified beneficial ownership. Historical stats use
only single-day disclosures whose next trading session has already closed on or
before ``as_of_date`` (zero look-ahead).
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
import math
from typing import Any

from sqlalchemy import bindparam, text

from server.common.batch_db import routed_read_engine

_QUERY_MS = 6000
_MIN_NET_BUY_CNY = 5_000_000.0
_MIN_STAT_SAMPLES = 3
_MAX_SAMPLES_PER_SEAT = 50
_STATS_CACHE: dict[tuple[str, str], dict[str, Any]] = {}

# Ordered rules: (all_substrings_required, alias, style, category)
_SEAT_RULES: tuple[tuple[tuple[str, ...], str, str, str], ...] = (
    (("沪股通专用",), "北向通道（沪股通）", "外资与陆股通波段/量化混合通道，偏好大容量流动性核心", "northbound"),
    (("深股通专用",), "北向通道（深股通）", "外资与陆股通波段/量化混合通道，偏好大容量成长核心", "northbound"),
    (("机构专用",), "机构席位", "公募/专户/险资等机构通道，偏重产业趋势与基本面弹性", "institution"),
    (("东方财富", "拉萨"), "拉萨天团（散户/高频）", "散户与中小高频集中通道，买榜齐聚往往代表筹码分散接力", "retail_lhasa"),
    (("东方财富", "山南"), "东财藏系（散户/高频）", "散户与中小高频活跃通道，短线换手极快", "retail_lhasa"),
    (("江苏路",), "章盟主（市场参考）", "老牌顶级趋势游资常用参考席位，偏好大容量主线中军与权重", "hot_money"),
    (("西安西大街",), "方新侠（市场参考）", "顶级主线游资常用参考席位，偏好百亿级大容量主线核心、大开大合", "hot_money"),
    (("西安太华路",), "方新侠/西安系（市场参考）", "西安系大资金参考席位，偏好强趋势主线与容量票锁仓", "hot_money"),
    (("西安朱雀大街",), "朱雀大街/西安系（市场参考）", "主线情绪与趋势共振席位，进攻犀利", "hot_money"),
    (("南京太平南路",), "作手新一（市场参考）", "新生代一线游资常用参考席位，偏好高辨识度人气龙头接力", "hot_money"),
    (("宁波桑田路",), "宁波桑田路（市场参考）", "一线连板游资常用参考席位，擅长情绪周期前排高标接力", "hot_money"),
    (("大连黄河路",), "陈小群（市场参考）", "高人气游资常用参考席位，聚焦市场核心主线龙头主升段", "hot_money"),
    (("北京中关村大街",), "呼家楼/中关村系（市场参考）", "大手笔主线进攻型席位，常重仓参与核心题材高潮与发酵", "hot_money"),
    (("北京建外大街",), "呼家楼系（市场参考）", "大资金主线抱团参考席位，偏好高流动性龙头与中军", "hot_money"),
    (("北京东城分公司",), "北京东城（市场参考）", "大资金主线合力席位，常与机构/头部游资同向进攻", "hot_money"),
    (("福州六一中路",), "六一中路（市场参考）", "人气情绪游资参考席位，偏好主线高辨识度前排与弱转强", "hot_money"),
    (("宜昌沿江大道",), "消闲派（市场参考）", "快节奏打板游资参考席位，擅长首板/二板挖掘，次日兑现果断", "hot_money"),
    (("成都北一环",), "成都系（市场参考）", "事件驱动与首板套利代表席位，次日冲高兑现极快", "hot_money"),
    (("成都天府大道",), "成都系（市场参考）", "短线事件驱动与低位首板挖掘，偏快进快出", "hot_money"),
    (("佛山绿景路",), "佛山系（市场参考）", "大资金独食打板/反包套利，次日多以冲高兑现为主", "hot_money"),
    (("杭州延安路",), "章盟主/杭州系（市场参考）", "江浙大资金参考席位，偏好趋势主升与容量核心", "hot_money"),
    (("绍兴解放北路",), "赵老哥（市场参考）", "老牌一线游资参考席位，偏好主线板块龙头接力", "hot_money"),
    (("上海溧阳路",), "溧阳路/孙哥（市场参考）", "老牌活跃游资席位，偏好人气题材前排博弈", "hot_money"),
    (("杭州上塘路",), "上塘路（市场参考）", "短线强封打板席位，次日溢价波动大、兑现快（防砸盘）", "hot_money"),
    (("杭州五星路",), "西湖国贸（市场参考）", "杭州活跃游资参考席位，偏好主线高弹性品种", "hot_money"),
    (("无锡清扬路",), "清扬路（市场参考）", "短线首板与题材挖掘活跃席位，偏一日游套利", "hot_money"),
    (("深圳益田路",), "益田路（市场参考）", "深圳老牌游资聚集席位，偏好高弹性题材龙头", "hot_money"),
    (("深圳彩田路",), "彩田路（市场参考）", "深圳活跃游资席位，擅长短线题材接力", "hot_money"),
    (("宁波和源路",), "宁波和源路（市场参考）", "宁波活跃游资席位，偏好主线前排趋势与连板", "hot_money"),
    (("浙江互联网分公司",), "浙江互联网席位", "江浙大散与活跃游资混合席位，交易活跃、跟随主线弹性", "broker_active"),
    (("高盛(中国)",), "外资券商（高盛上海）", "QFII与外资高频量化常驻席位，偏好高流动性标的波段与做T", "qfii_quant"),
    (("瑞银证券",), "外资券商（瑞银上海）", "QFII与外资量化常驻席位，日内与隔日量化换手活跃", "qfii_quant"),
    (("摩根大通",), "外资券商（摩根大通）", "QFII与外资量化常驻席位，偏重流动性与量化套利", "qfii_quant"),
    (("华鑫证券", "上海"), "华鑫量化/高频通道", "知名量化与短线高频通道，进出极快、次日分歧易兑现", "hq_quant"),
    (("华鑫证券",), "华鑫活跃/量化通道", "短线量化与活跃资金常用通道，换手快、偏短平快套利", "hq_quant"),
    (("中国国际金融", "上海分公司"), "中金上海（量化/机构衍生品）", "头部券商量化与机构衍生品大本营，常驻大容量核心票", "hq_quant"),
    (("证券股份有限公司总部",), "券商总部（自营/量化）", "头部券商总部自营、衍生品与量化集中席位，偏容量套利与做T", "hq_quant"),
    (("中信证券", "上海分公司"), "中信上海分公司（量化/大资金）", "头部大资金与量化混合席位，常参与百亿容量票博弈", "hq_quant"),
    (("中信证券", "北京总部"), "中信北京总部（大资金/机构）", "京系大资金与机构/量化混合席位，偏好主线大容量标的", "broker_active"),
)

_SKIP_STAT_NAMES = {"机构专用", "机构", "自然人", "中小投资者", "其他自然人"}


def classify_seat(operate_name: str | None) -> dict[str, str]:
    """Return market-reference tag and trading style for a public LHB branch name."""
    name = str(operate_name or "").strip()
    if not name:
        return {"alias": "", "style": "", "category": "unknown", "basis": "market_reference_not_verified_identity"}
    if name == "机构":
        return {"alias": "机构席位", "style": "机构汇总披露，偏重基本面与趋势配置", "category": "institution",
                "basis": "public_channel"}
    if name in {"自然人", "中小投资者", "其他自然人"}:
        return {"alias": "自然人/散户汇总", "style": "交易所投资者分类汇总，非单一营业部", "category": "retail_summary",
                "basis": "public_channel"}
    for keywords, alias, style, category in _SEAT_RULES:
        if all(kw in name for kw in keywords):
            basis = "public_channel" if category in {"northbound", "institution", "retail_lhasa"} else "market_reference_not_verified_identity"
            return {"alias": alias, "style": style, "category": category, "basis": basis}
    return {"alias": "活跃券商营业部", "style": "市场活跃营业部席位", "category": "broker_active",
            "basis": "public_channel"}


def _day(value: Any) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return date.fromisoformat(str(value)[:10]).isoformat()


def _num(value: Any) -> float | None:
    try:
        v = float(value)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _temperament_label(avg_open: float, avg_close: float, win_rate: float) -> str:
    if avg_open >= 1.2 and avg_close >= avg_open - 0.8 and win_rate >= 0.55:
        return "高溢价且承接稳（偏格局/锁仓）"
    if avg_open >= 1.0 and (avg_close < 0 or avg_open - avg_close >= 2.0):
        return "高开兑现快（偏一日游/防砸盘）"
    if avg_close >= 0.8 and win_rate >= 0.55:
        return "次日正反馈偏强"
    if avg_close <= -0.8 and win_rate < 0.45:
        return "次日承接偏弱（防追高）"
    return "次日表现中性分化"


def compute_seat_90d_stats(
    engine,
    operate_names: list[str],
    *,
    as_of_date: str,
    lookback_days: int = 90,
) -> dict[str, dict[str, Any]]:
    """Compute strictly PIT 90-day net-buy next-day open premium and close win rate.

    Only single-day disclosures on ``event_date`` whose next trading session
    ``next_date <= as_of_date`` are included, guaranteeing zero look-ahead.
    """
    target = _day(as_of_date)
    clean_names = [n for n in dict.fromkeys(str(x or "").strip() for x in operate_names) if n and n not in _SKIP_STAT_NAMES]
    if not clean_names or engine is None:
        return {}

    result: dict[str, dict[str, Any]] = {}
    uncached: list[str] = []
    for name in clean_names:
        cached = _STATS_CACHE.get((target, name))
        if cached is not None:
            result[name] = cached
        else:
            uncached.append(name)
    if not uncached:
        return result

    start_day = (date.fromisoformat(target) - timedelta(days=lookback_days + 5)).isoformat()
    cal_sql = text(
        f"SELECT /*+ MAX_EXECUTION_TIME({_QUERY_MS}) */ trade_date FROM si_trade_calendar "
        "WHERE trade_status=1 AND trade_date>=:s AND trade_date<=:t ORDER BY trade_date ASC LIMIT 90"
    )
    with routed_read_engine(cal_sql, engine).connect() as conn:
        cal_days = [_day(r[0]) for r in conn.execute(cal_sql, {"s": start_day, "t": target}).fetchall()]
    if len(cal_days) < 2 or cal_days[-1] > target:
        return result
    # Map each event_date -> next_trade_date strictly <= target
    next_day_map = {cal_days[i]: cal_days[i + 1] for i in range(len(cal_days) - 1) if cal_days[i + 1] <= target}
    if not next_day_map:
        return result
    min_event_day = min(next_day_map)
    max_event_day = max(next_day_map)

    seat_sql = text(
        f"SELECT /*+ MAX_EXECUTION_TIME({_QUERY_MS}) */ trade_date, stock_code, operate_name, a_net_amount, reason "
        "FROM st_a_list_info "
        "WHERE trade_date>=:s AND trade_date<=:e AND operate_name IN :names AND a_net_amount>=:min_net "
        "ORDER BY trade_date DESC LIMIT 5000"
    ).bindparams(bindparam("names", expanding=True))
    with routed_read_engine(seat_sql, engine).connect() as conn:
        seat_rows = [dict(r) for r in conn.execute(
            seat_sql, {"s": min_event_day, "e": max_event_day, "names": uncached, "min_net": _MIN_NET_BUY_CNY}
        ).mappings().all()]

    events_by_seat: dict[str, dict[tuple[str, str], float]] = {name: {} for name in uncached}
    needed_next_pairs: set[tuple[str, str]] = set()
    for row in seat_rows:
        reason = str(row.get("reason") or "")
        if "连续" in reason or "累计" in reason:
            continue
        ev_day = _day(row["trade_date"])
        nxt_day = next_day_map.get(ev_day)
        code = str(row.get("stock_code") or "").strip()
        op_name = str(row.get("operate_name") or "").strip()
        net = _num(row.get("a_net_amount"))
        if not nxt_day or len(code) != 6 or not code.isdigit() or op_name not in events_by_seat or net is None:
            continue
        seat_events = events_by_seat[op_name]
        if (code, ev_day) not in seat_events and len(seat_events) >= _MAX_SAMPLES_PER_SEAT:
            continue
        prev = seat_events.get((code, ev_day))
        if prev is None or net > prev:
            seat_events[(code, ev_day)] = net
            needed_next_pairs.add((code, nxt_day))

    kline_map: dict[tuple[str, str], tuple[float, float]] = {}
    if needed_next_pairs:
        codes_by_date: dict[str, set[str]] = {}
        for c_val, d_val in needed_next_pairs:
            codes_by_date.setdefault(d_val, set()).add(c_val)
        unique_codes = sorted({c_val for c_val, _ in needed_next_pairs})
        unique_dates = sorted(codes_by_date)
        probe_sql = text("SELECT 1 FROM sm_stock_kline LIMIT 1")
        with routed_read_engine(probe_sql, engine).connect() as kconn:
            for idx in range(0, len(unique_codes), 50):
                code_chunk = unique_codes[idx:idx + 50]
                code_set = set(code_chunk)
                chunk_dates = [d_val for d_val in unique_dates if codes_by_date[d_val] & code_set]
                if not chunk_dates:
                    continue
                k_sql = text(
                    f"SELECT /*+ MAX_EXECUTION_TIME({_QUERY_MS}) */ stock_code, trade_date, open, close, pre_close "
                    "FROM sm_stock_kline FORCE INDEX (uk_sm_stock_kline_business) "
                    "WHERE stock_code IN :codes AND k_type=1 AND adjust_type=0 AND trade_date IN :dates"
                ).bindparams(
                    bindparam("codes", expanding=True),
                    bindparam("dates", expanding=True),
                )
                for kr in kconn.execute(k_sql, {"codes": code_chunk, "dates": chunk_dates}).mappings():
                    key = (str(kr["stock_code"]), _day(kr["trade_date"]))
                    if key not in needed_next_pairs:
                        continue
                    o, c_val, p = _num(kr.get("open")), _num(kr.get("close")), _num(kr.get("pre_close"))
                    if o and c_val and p and p > 0:
                        kline_map[key] = (
                            (o / p - 1.0) * 100.0,
                            (c_val / p - 1.0) * 100.0,
                        )

    for name in uncached:
        ev_map = events_by_seat.get(name) or {}
        open_rets: list[float] = []
        close_rets: list[float] = []
        nets: list[float] = []
        for (code, ev_day), net in ev_map.items():
            nxt_day = next_day_map.get(ev_day)
            pair = kline_map.get((code, nxt_day)) if nxt_day else None
            if pair is None:
                continue
            open_rets.append(pair[0])
            close_rets.append(pair[1])
            nets.append(net)
        n = len(close_rets)
        if n >= _MIN_STAT_SAMPLES:
            avg_open = round(sum(open_rets) / n, 2)
            avg_close = round(sum(close_rets) / n, 2)
            win_rate = round(sum(1 for r in close_rets if r > 0) / n, 4)
            stat = {
                "status": "OBSERVED",
                "window_days": lookback_days,
                "as_of_date": target,
                "sample_count": n,
                "avg_net_buy_yi": round(sum(nets) / n / 1e8, 2),
                "avg_next_open_pct": avg_open,
                "avg_next_close_pct": avg_close,
                "next_close_win_rate": win_rate,
                "temperament": _temperament_label(avg_open, avg_close, win_rate),
            }
        else:
            stat = {"status": "INSUFFICIENT", "window_days": lookback_days, "as_of_date": target, "sample_count": n}
        if len(_STATS_CACHE) >= 512:
            _STATS_CACHE.pop(next(iter(_STATS_CACHE)))
        _STATS_CACHE[(target, name)] = stat
        result[name] = stat
    return result


def enrich_seat_rows(engine, rows: list[dict], *, trade_date: str) -> list[dict]:
    """Attach reference tags/styles and 90d historical next-day stats to seat rows."""
    names = [str(r.get("operate_name") or r.get("name") or "") for r in rows]
    stats_map = {}
    try:
        stats_map = compute_seat_90d_stats(engine, names, as_of_date=trade_date)
    except Exception:
        stats_map = {}
    enriched = []
    for row in rows:
        name = str(row.get("operate_name") or row.get("name") or "")
        meta = classify_seat(name)
        st = stats_map.get(name) or {}
        item = {
            **row,
            "seat_alias": meta["alias"],
            "seat_style": meta["style"],
            "seat_category": meta["category"],
            "seat_tag_basis": meta["basis"],
        }
        if st.get("status") == "OBSERVED":
            item["stats_90d"] = st
        enriched.append(item)
    return enriched
