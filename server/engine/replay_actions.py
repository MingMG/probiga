"""Settlement evidence for historical ledgers only. Never feed these rows to selection.

The dividend feed supplies the record date and ex-date, but omits the payment
date. Bind issuer payment notices to their exact archived events instead of
assuming that an ex-date implies a cash flow. Rates are gross RMB per share.
"""
from collections import Counter
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
import hashlib
import json

from sqlalchemy import bindparam, text


@dataclass(frozen=True)
class _Notice:
    code: str
    period: str
    record_date: str
    ex_date: str
    pay_date: str
    gross: str
    article: str
    url: str
    reference_adjustment: str | None = None


# The last amount, where different, is the exchange price adjustment. An
# ordinary investor receives the declared cash rate, not the diluted rate.
_PAYMENTS = {
    "24b49b0a0485375eefbd66e4a2a8feedcd8da976c28dc6180f7159d3cf0b4adc": _Notice(
        "002823", "2025-12-31", "2026-05-15", "2026-05-18", "2026-05-18", "0.244276",
        "AN202605111822166270",
        "https://disc.static.szse.cn/download/disc/disk03/finalpage/2026-05-12/c27810b8-6812-49f0-b53f-71934a21520e.PDF#page=2",
        "0.2436283"),
    "449c7c4572d327ae2370ca20f1bcaf8d25d214920b8b9d9a3b6ed7a9c231b56b": _Notice(
        "601636", "2025-12-31", "2026-06-09", "2026-06-10", "2026-06-10", "0.11",
        "AN202606021823163681",
        "https://money.finance.sina.com.cn/corp/view/vCB_AllBulletinDetail.php?id=12369398&stockid=601636"),
    "64f94f04487a370bf03ab47cab510b8871fb21b1d766b06929cea1ffea70deb8": _Notice(
        "300219", "2025-12-31", "2026-06-17", "2026-06-18", "2026-06-18", "0.10",
        "AN202606111823457878", "https://cfi.cn/p20260611001359.html"),
    "9627f89f015e943a761e3f3a6bc17c82a8f5f77c81e2e85209dac8b0469c206e": _Notice(
        "601198", "2025-12-31", "2026-07-27", "2026-07-28", "2026-07-28", "0.09",
        "AN202607191827109093", "https://stock.stockstar.com/notice/SN2026071900004343.shtml"),
    "b14e179297140fc536fae4ca76d63ccdbd9848ade67dc6cc8e3e223d9d1ed6ae": _Notice(
        "600674", "2025-12-31", "2026-07-30", "2026-07-31", "2026-07-31", "0.50",
        "AN202607231827287879", "https://static.cninfo.com.cn/finalpage/2026-07-24/1225438315.PDF#page=1"),
    "9af9558a51cbcbe886a81c5fd448277b505a158e9fa99f562a045b6f347c264b": _Notice(
        "000429", "2025-12-31", "2026-08-07", "2026-08-10", "2026-08-10", "0.604",
        "AN202607301827490827", "https://static.cninfo.com.cn/finalpage/2026-07-31/1225448017.PDF"),
    "2b7cbfabda13e26257c5c1f184ce827728f47858911bc42454c8d0d2f1aef772": _Notice(
        "601318", "2026-06-30", "2026-09-09", "2026-09-10", "2026-09-10", "0.98",
        "AN202609021828924181",
        "https://www1.hkexnews.hk/listedco/listconews/sehk/2026/0902/2026090201633_c.pdf#page=2"),
}


def _verified(row, notice, proof):
    source = row["source_payload_json"]
    if not source or not notice or not row["first_received_at"] or not row["received_at"]:
        return None
    digest = hashlib.sha256(source.encode("utf-8")).hexdigest()
    if digest != row["data_version"] or digest != row["source_hash"]:
        return None
    try:
        event = json.loads(source, parse_float=Decimal)
        gross = Decimal(str(event["PRETAX_BONUS_RMB"])) / 10
        if (not gross.is_finite() or gross != Decimal(proof.gross) or gross <= 0
                or any(event[k] not in (None, 0) for k in ("BONUS_RATIO", "IT_RATIO", "BONUS_IT_RATIO"))):
            return None
    except (KeyError, TypeError, InvalidOperation, ValueError):
        return None
    code = proof.code
    symbol = code + (".SH" if code.startswith("6") else ".SZ")
    disclosed = str(notice["display_time"])
    if not (
        row["stock_code"] == event.get("SECURITY_CODE") == notice["stock_code"] == code
        and event.get("SECUCODE") == symbol
        and str(row["report_period"]) == str(event.get("REPORT_DATE"))[:10] == proof.period
        and str(row["ex_dividend_date"]) == str(event.get("EX_DIVIDEND_DATE"))[:10] == proof.ex_date == proof.pay_date
        and str(event.get("EQUITY_RECORD_DATE"))[:10] == proof.record_date < proof.ex_date
        and row["assign_progress"] == event.get("ASSIGN_PROGRESS") == "实施分配"
        and row["dividend_plan"] == event.get("IMPL_PLAN_PROFILE")
        and row["dividend_plan"] and not any(word in row["dividend_plan"] for word in ("送", "转", "股配"))
        and row["data_source"] == "eastmoney_stock_dividend" and row["quality_status"] == "COMPLETE"
        and notice["art_code"] == proof.article and "权益分派实施公告" in notice["title"]
        and str(event.get("NOTICE_DATE"))[:10] == str(notice["notice_date"]) <= proof.record_date
        and disclosed[:10].startswith("20") and disclosed[:10] <= proof.record_date
        and notice["received_at"] and notice["association_validated"] == 1
        and notice["quality_status"] == "SOURCE_IDENTITY_VALIDATED" and notice["permission_status"] == "PUBLIC"
    ):
        return None
    return dict(code=code, event_id=row["event_id"], ex_date=proof.ex_date, record_date=proof.record_date,
                pay_date=proof.pay_date, gross_per_share=float(gross),
                reference_adjustment=float(proof.reference_adjustment or proof.gross),
                source=row["data_source"], source_hash=digest, source_batch=row["batch_id"],
                revision_first_received_at=str(row["first_received_at"]), received_at=str(row["received_at"]),
                notice_id=proof.article, notice_url=proof.url, notice_title=notice["title"],
                disclosed_at=disclosed, notice_received_at=str(notice["received_at"]),
                scope="RETROSPECTIVE_SETTLEMENT_ONLY")


def load_actions(engine, start, end):
    """Return only verified single-event, cash-only payments in the inclusive interval."""
    if date.fromisoformat(start) > date.fromisoformat(end):
        raise ValueError("invalid corporate action date range")
    relevant = {k:v for k,v in _PAYMENTS.items() if start <= v.ex_date <= end}
    if not relevant:
        return []
    codes = sorted({v.code for v in relevant.values()})
    with engine.connect() as conn:
        # Fetch all events for those instruments so same-day conflicts cannot
        # disappear through a premature filter by article or payment amount.
        rows = conn.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(4000) */ d.stock_code,d.ex_dividend_date,d.event_id,
                d.report_period,d.dividend_plan,d.assign_progress,d.data_source,d.quality_status,
                d.source_payload_json,d.received_at,d.batch_id,d.data_version,r.source_hash,r.first_received_at
            FROM sm_dividend d LEFT JOIN sm_dividend_source_revision r
                ON r.event_id=d.event_id AND r.source_hash=d.data_version
            WHERE d.stock_code IN :codes AND d.ex_dividend_date BETWEEN :start AND :end
            ORDER BY d.ex_dividend_date,d.stock_code
        """).bindparams(bindparam("codes", expanding=True)), dict(codes=codes, start=start, end=end)).mappings().all()
        notices = conn.execute(text("""
            SELECT /*+ MAX_EXECUTION_TIME(4000) */ stock_code,art_code,title,notice_date,display_time,
                association_validated,quality_status,permission_status,received_at
            FROM si_notice_eastmoney WHERE stock_code IN :codes AND art_code IN :ids
                AND data_source='eastmoney_notice' AND notice_date <= :end
        """).bindparams(bindparam("codes", expanding=True), bindparam("ids", expanding=True)),
            dict(codes=codes, ids=[v.article for v in relevant.values()], end=end)).mappings().all()
    counts = Counter((r["stock_code"], r["ex_dividend_date"]) for r in rows)
    events = Counter(r["event_id"] for r in rows)
    articles = Counter(n["art_code"] for n in notices)
    indexed = {n["art_code"]: n for n in notices if articles[n["art_code"]] == 1}
    result = []
    for row in rows:
        proof = relevant.get(row["event_id"])
        if not proof or events[row["event_id"]] != 1 or counts[row["stock_code"], row["ex_dividend_date"]] != 1:
            continue
        action = _verified(row, indexed.get(proof.article), proof)
        if action:
            result.append(action)
    return result
