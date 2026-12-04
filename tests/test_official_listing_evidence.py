from hashlib import sha256
import json
import subprocess
import sys
import time

import pytest

from server.common import official_listing_evidence as source


def disclosure(code="001381", day="2026年11月3日"):
    return ("首次公开发行股票并在主板上市之上市公告书提示性公告\n"
            f"经深圳证券交易所审核同意，本公司发行的人民币普通股股票将于 {day} 在深圳证券交易所主板上市。\n"
            f"股票代码：{code}")


def evidence():
    text = disclosure()
    return dict(schema=source.SCHEMA, stock_code="001381", listing_date="2026-11-03",
                source_url="https://static.cninfo.com.cn/finalpage/2026-11-02/1225646928.PDF",
                source_text=text, source_text_sha256=sha256(text.encode()).hexdigest(),
                official_document_sha256="a" * 64, publication_date="2026-11-02")


def issuance_evidence():
    # The 301661 issue notice puts the payment obligation on p4 and security
    # identity on p9. Its subscription-result notice does not print the code.
    body = ("首次公开发行股票并在创业板上市发行公告\n发行人股票简称为“猎奇智能”，股票代码为“301661”。"
            "确保其资 金账户在2026 年11 月 30 日（T+2 日）日终有足额的新股认购资金。")
    return dict(schema=source.ISSUANCE_SCHEMA, stock_code="301661", not_listed_through="2026-11-30",
                source_url="https://static.cninfo.com.cn/finalpage/2026-11-25/1225685486.PDF",
                source_text=body, source_text_sha256=sha256(body.encode()).hexdigest(), official_document_sha256="e"*64,
                publication_date="2026-11-25", announcement_id="1225685486", captured_at="2026-11-27T17:00:00+08:00")


def test_issue_period_covers_lottery_day_and_payment_day_without_inventing_listing_date():
    item = issuance_evidence()
    for day in ("2026-11-27", "2026-11-30"):
        result = source.validate_official_listing_evidence(item, stock_code="301661", target_date=day)
        assert result == item and "listing_date" not in result
    for day in ("2026-11-24", "2026-12-01"):
        with pytest.raises(ValueError):
            source.validate_official_listing_evidence(item, stock_code="301661", target_date=day)


def test_issue_schedule_covers_t3_allocation_and_t4_result_notice_before_listing():
    body = (
        issuance_evidence()["source_text"]
        + "\nT+3 日 2026 年 12 月 1 日（周二）保荐人（主承销商）根据网上网下资金到账情况确定最终配售结果和包销金额\n"
        + "T+4 日 2026 年 12 月 2 日（周三）刊登《发行结果公告》、《招股说明书》募集资金划付发行人账户"
    )
    item = {
        **issuance_evidence(),
        "not_listed_through": "2026-12-02",
        "source_text": body,
        "source_text_sha256": sha256(body.encode()).hexdigest(),
    }
    for day in ("2026-12-01", "2026-12-02"):
        result = source.validate_official_listing_evidence(item, stock_code="301661", target_date=day)
        assert result == item and "listing_date" not in result
    with pytest.raises(ValueError):
        source.validate_official_listing_evidence(item, stock_code="301661", target_date="2026-12-03")
    conflicting = {
        **item,
        "source_text": body + "\nT+4 日 2026 年 12 月 3 日（周四）刊登《发行结果公告》",
    }
    conflicting["source_text_sha256"] = sha256(conflicting["source_text"].encode()).hexdigest()
    with pytest.raises(ValueError):
        source.validate_official_listing_evidence(conflicting, stock_code="301661", target_date="2026-12-01")


@pytest.mark.parametrize("field,replacement", [
    ("not_listed_through", "2026-12-15"), ("announcement_id", "901"), ("listing_date", "2026-12-02"),
    ("source_text", "首次公开发行股票并在创业板上市网上申购情况及中签率公告。公司简称猎奇智能。"
                    "确保其资金账户在2026年11月30日（T+2日）日终有足额的新股认购资金。"),
    ("source_text", "首次公开发行股票并在创业板上市发行公告，股票代码为“301661”。公告日2026年11月30日。"),
    ("captured_at", "2026-11-27T17:00:00"), ("captured_at", "2026-11-24T14:00:00+08:00"),
])
def test_issue_date_bound_rejects_unproven_identity_scope_and_dates(field, replacement):
    item = {**issuance_evidence(), field: replacement}
    item["source_text_sha256"] = sha256(item["source_text"].encode()).hexdigest()
    with pytest.raises(ValueError):
        source.validate_official_listing_evidence(item, stock_code="301661", target_date="2026-11-27")


@pytest.mark.parametrize(("code", "name", "org", "title", "body", "through"), [
    ("301661", "猎奇智能", "9900063694", "首次公开发行股票并在创业板上市发行公告",
     issuance_evidence()["source_text"], "2026-11-30"),
    ("688845", "傲拓科技", "gfbj0834876", "傲拓科技首次公开发行股票并在科创板上市发行公告",
     "傲拓科技首次公开发行股票并在科创板上市发行公告，股票代码为“688845”。"
     "获配后在2026年11月25日（T+2日）缴纳认购资金。", "2026-11-25"),
    ("920319", "天广实", "nssc1000840", "向不特定合格投资者公开发行股票并在北京证券交易所上市发行公告",
     "向不特定合格投资者公开发行股票并在北京证券交易所上市发行公告，证券代码为“920319”。"
     "本次发行网下、网上申购时间为2026年11月25日（T日）的9:15-11:30。", "2026-11-25"),
])
def test_exact_issue_disclosure_discovery_on_each_market(monkeypatch, code, name, org, title, body, through):
    row = dict(secCode=code, secName=name, orgId=org, announcementTime=1795536000000, announcementTitle=title,
               announcementId="1225685486", adjunctUrl="finalpage/2026-11-25/1225685486.PDF")

    def fetch(_session, method, url, **kw):
        if url.endswith("_stock.json"):
            return json.dumps({"stockList": [dict(code=code, category="A股", orgId=org)]}).encode()
        if method == "POST":
            assert kw["data"]["stock"] == f"{code},{org}"
            return json.dumps({"announcements": [row], "hasMore": False}).encode()
        return b"%PDF-fixture"

    monkeypatch.setattr(source, "_fetch", fetch)
    monkeypatch.setattr(source, "_issuance_document_text", lambda data: body)
    same_market_unknown = code[:-1] + "0"
    result = source._load_in_process([code, same_market_unknown], target_date="2026-11-25", include_issuance=True)
    assert set(result) == {code}
    assert result[code]["not_listed_through"] == through and "listing_date" not in result[code]


def test_live_failure_prelisting_date_survives_pdf_whitespace():
    assert source.listing_date_from_text(disclosure(day="2026 年 11 月 3\n日"), stock_code="001381") == "2026-11-03"
    assert source.listing_date_from_text(disclosure()+"\n3、首次公开发行后总股本：468,980,000股", stock_code="001381") == "2026-11-03"
    assert source.validate_official_listing_evidence(evidence(), stock_code="001381", target_date="2026-11-02") == evidence()


@pytest.mark.parametrize("text", [
    disclosure("001382"),
    "首次公开发行上市公告书 股票代码：001381。公告日2026年11月3日。尚未确定上市日期。",
    disclosure().replace("股票将于", "股票预计将于"),
    disclosure() + "上市时间：2026年11月4日",
])
def test_only_identity_bound_confirmed_listing_statement_proves_date(text):
    with pytest.raises(ValueError):
        source.listing_date_from_text(text, stock_code="001381")


@pytest.mark.parametrize("field,value", [
    ("listing_date", "2026-11-04"),
    ("source_url", "https://static.cninfo.com.cn.attacker.test/finalpage/2026-11-02/1225646928.PDF"),
    ("source_url", "https://static.cninfo.com.cn/finalpage/2026-11-03/1225646928.PDF"),
    ("source_text_sha256", "b" * 64),
    ("official_document_sha256", ""),
])
def test_historical_replay_rejects_tampering_and_future_disclosures(field, value):
    item = evidence()
    item[field] = value
    with pytest.raises(ValueError):
        source.validate_official_listing_evidence(item, stock_code="001381", target_date="2026-11-02")


def test_listing_day_is_not_exempt():
    with pytest.raises(ValueError):
        source.validate_official_listing_evidence(evidence(), stock_code="001381", target_date="2026-11-03")


def test_official_inventory_plus_document_produces_verified_evidence(monkeypatch):
    catalog = {"stockList": [{"code":"001381", "category":"A股", "orgId":"9900063630"}]}
    item = {"secCode":"001381", "orgId":"9900063630", "announcementTitle":"首次公开发行股票并在主板上市之上市公告书提示性公告",
            "announcementTime":1793548800000, "adjunctUrl":"finalpage/2026-11-02/1225646928.PDF"}
    def fetch(session, method, url, **kwargs):
        if url.endswith("sz_stock.json"):
            return json.dumps(catalog).encode()
        if url.endswith("query"):
            return json.dumps({"announcements":[item], "hasMore":False}).encode()
        return b"%PDF-fixture"
    monkeypatch.setattr(source, "_fetch", fetch)
    monkeypatch.setattr(source, "extract_document_text", lambda raw: disclosure())
    result = source._load_in_process(["001381"], target_date="2026-11-02")
    assert result["001381"]["listing_date"] == "2026-11-03"
    item["orgId"] = "other_issuer"
    assert source._load_in_process(["001381"], target_date="2026-11-02") == {}


def test_bse_issuer_listing_uses_consolidated_cninfo_directory_and_exact_title(monkeypatch):
    title = "向不特定合格投资者公开发行股票并在北京证券交易所上市提示性公告"
    body = title + "\n公司股票将于2026年11月6日在北京证券交易所上市。证券代码：920085"

    def fetch(_session, method, url, **kwargs):
        if url.endswith("szse_stock.json"):
            return json.dumps({"stockList":[{"code":"920085", "category":"A股", "orgId":"9900063630"}]}).encode()
        if url.endswith("query"):
            assert method == "POST" and kwargs["data"]["column"] == "szse"
            assert kwargs["data"]["stock"] == "920085,9900063630"
            assert "searchkey" not in kwargs["data"]
            return json.dumps({"announcements":[{"secCode":"920085", "orgId":"9900063630", "announcementTitle":title,
                                                   "adjunctUrl":"finalpage/2026-11-04/1225658087.PDF"}], "hasMore":False}).encode()
        assert url == "https://static.cninfo.com.cn/finalpage/2026-11-04/1225658087.PDF"
        return b"%PDF-fixture"

    monkeypatch.setattr(source, "_fetch", fetch)
    monkeypatch.setattr(source, "extract_document_text", lambda raw: body)
    found = source._load_in_process(["920085"], target_date="2026-11-05")
    assert found["920085"]["listing_date"] == "2026-11-06"


def test_unknown_issuer_and_unbounded_requests_are_terminal(monkeypatch):
    monkeypatch.setattr(source, "_fetch", lambda *a, **k: b'{"stockList": []}')
    with pytest.raises(source.OfficialListingEvidenceError, match="issuer_directory"):
        source._load_in_process(["001381"], target_date="2026-11-02")
    with pytest.raises(ValueError):
        source.load_official_listing_evidence(["001381"], target_date="2026-11-02", deadline_seconds=0)


def test_shanghai_uses_bulk_disclosures_without_nonexistent_static_directory(monkeypatch):
    body = disclosure("600001").replace("深圳", "上海")
    def fetch(session, method, url, **kwargs):
        assert not url.endswith("_stock.json")
        if url.endswith("query"):
            return json.dumps({"hasMore":False,"announcements":[{
                "secCode":"600001", "orgId":"990000001", "announcementTime":1793548800000,
                "announcementTitle":"首次公开发行股票并在主板上市之上市公告书提示性公告",
                "adjunctUrl":"finalpage/2026-11-02/1225646928.PDF"}]}).encode()
        return b"%PDF-fixture"
    monkeypatch.setattr(source, "_fetch", fetch)
    monkeypatch.setattr(source, "extract_document_text", lambda raw: body)
    result = source._load_in_process(["600001"], target_date="2026-11-02")
    assert result["600001"]["listing_date"] == "2026-11-03"


def test_streamed_response_size_and_total_deadline_are_bounded(monkeypatch):
    class Response:
        status_code = 200
        def __enter__(self): return self
        def __exit__(self, *args): return False
        def raise_for_status(self): pass
        def iter_content(self, *args): yield b"oversized"
    class Session:
        def request(self, *args, **kwargs): return Response()
    with pytest.raises(source.OfficialListingEvidenceError, match="response_size_limit"):
        source._fetch(Session(), "GET", "https://www.cninfo.com.cn/", deadline=source.time.monotonic()+5,
                      stage="official_document", cap=1)
    with pytest.raises(source.OfficialListingEvidenceError, match="total_deadline_exceeded"):
        source._fetch(Session(), "GET", "https://www.cninfo.com.cn/", deadline=0, stage="official_document", cap=1)


def test_worker_is_terminated_when_network_or_parser_never_returns(monkeypatch):
    run = subprocess.run
    def stuck_worker(command, **kwargs):
        return run([sys.executable, "-c", "import time; time.sleep(30)"], **kwargs)
    monkeypatch.setattr(source.subprocess, "run", stuck_worker)
    started = time.monotonic()
    with pytest.raises(source.OfficialListingEvidenceError, match="total_deadline_exceeded"):
        source.load_official_listing_evidence(["001381"], target_date="2026-11-02", deadline_seconds=0.2)
    assert time.monotonic()-started < 3


def _post_issuance_evidence(not_listed_through="2026-12-03", captured_at="2026-12-04T11:30:00+08:00"):
    body = (
        issuance_evidence()["source_text"]
        + "\nT+4 日 2026 年 12 月 2 日（周三）刊登《发行结果公告》、《招股说明书》募集资金划付发行人账户"
    )
    items = [
        {"announcement_id": "1225685486", "publication_date": "2026-11-25",
         "title": "首次公开发行股票并在创业板上市发行公告"},
        {"announcement_id": "1225700535", "publication_date": "2026-12-02",
         "title": "首次公开发行股票并在创业板上市发行结果公告"},
    ]
    return {
        **issuance_evidence(),
        "not_listed_through": not_listed_through,
        "source_text": body,
        "source_text_sha256": sha256(body.encode()).hexdigest(),
        "captured_at": captured_at,
        "listing_notice_absence": {
            "org_id": "9900063694",
            "column": "szse",
            "window_start": "2026-11-25",
            "window_end": not_listed_through,
            "announcements": items,
            "announcements_sha256": source._absence_digest(items),
        },
    }


def test_post_issuance_listing_notice_absence_proves_unlisted_after_t4_and_fails_closed():
    item = _post_issuance_evidence()
    validated = source.validate_official_listing_evidence(item, stock_code="301661", target_date="2026-12-03")
    assert validated == item
    # Does not extend past window_end into the next trading session.
    with pytest.raises(ValueError):
        source.validate_official_listing_evidence(item, stock_code="301661", target_date="2026-12-04")
    # Reject capture prior to 15:00 close on window_end.
    early = _post_issuance_evidence(captured_at="2026-12-03T14:59:59+08:00")
    with pytest.raises(ValueError, match="before target session close"):
        source.validate_official_listing_evidence(early, stock_code="301661", target_date="2026-12-03")
    # Reject if inventory contains a listing disclosure.
    listed = _post_issuance_evidence()
    listed_items = listed["listing_notice_absence"]["announcements"] + [
        {"announcement_id": "1225709999", "publication_date": "2026-12-02",
         "title": "首次公开发行股票并在创业板上市之上市公告书提示性公告"}
    ]
    listed["listing_notice_absence"]["announcements"] = listed_items
    listed["listing_notice_absence"]["announcements_sha256"] = source._absence_digest(listed_items)
    with pytest.raises(ValueError, match="listing disclosure present"):
        source.validate_official_listing_evidence(listed, stock_code="301661", target_date="2026-12-03")
    # Reject missing anchor or tampered digest.
    tampered = _post_issuance_evidence()
    tampered["listing_notice_absence"]["announcements_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="anchor or seal"):
        source.validate_official_listing_evidence(tampered, stock_code="301661", target_date="2026-12-03")
    # Reject window beyond 30-day post-issuance cap.
    too_far = _post_issuance_evidence(not_listed_through="2027-01-15", captured_at="2027-01-16T10:00:00+08:00")
    with pytest.raises(ValueError, match="bounds differ"):
        source.validate_official_listing_evidence(too_far, stock_code="301661", target_date="2027-01-15")


def test_post_issuance_discovery_seals_absence_and_rejects_listed_issuer(monkeypatch):
    issue_row = dict(
        secCode="301661", secName="猎奇智能", orgId="9900063694", announcementTime=1795536000000,
        announcementTitle="首次公开发行股票并在创业板上市发行公告",
        announcementId="1225685486", adjunctUrl="finalpage/2026-11-25/1225685486.PDF",
    )
    result_row = dict(
        secCode="301661", secName="猎奇智能", orgId="9900063694", announcementTime=1796140800000,
        announcementTitle="首次公开发行股票并在创业板上市发行结果公告",
        announcementId="1225700535", adjunctUrl="finalpage/2026-12-02/1225700535.PDF",
    )
    body = _post_issuance_evidence()["source_text"]
    extra_inventory = []

    def fetch(_session, method, url, **kw):
        if url.endswith("_stock.json"):
            return json.dumps({"stockList": [dict(code="301661", category="A股", orgId="9900063694")]}).encode()
        if method == "POST":
            key = kw["data"].get("searchkey")
            if key == "上市公告书":
                return json.dumps({"announcements": [], "hasMore": False}).encode()
            if key == "上市发行公告":
                return json.dumps({"announcements": [issue_row], "hasMore": False}).encode()
            return json.dumps({"announcements": [issue_row, result_row] + extra_inventory, "hasMore": False}).encode()
        return b"%PDF-fixture"

    monkeypatch.setattr(source, "_fetch", fetch)
    monkeypatch.setattr(source, "_issuance_document_text", lambda _data: body)
    found = source._load_in_process(["301661"], target_date="2026-12-03", include_issuance=True)
    assert set(found) == {"301661"}
    assert found["301661"]["not_listed_through"] == "2026-12-03"
    assert len(found["301661"]["listing_notice_absence"]["announcements"]) == 2

    extra_inventory.append(dict(
        secCode="301661", secName="猎奇智能", orgId="9900063694", announcementTime=1796144400000,
        announcementTitle="首次公开发行股票并在创业板上市之上市公告书提示性公告",
        announcementId="1225709999", adjunctUrl="finalpage/2026-12-02/1225709999.PDF",
    ))
    assert source._load_in_process(["301661"], target_date="2026-12-03", include_issuance=True) == {}
