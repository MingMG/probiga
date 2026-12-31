"""Offline provider contracts: no real sockets, credentials or databases."""

from copy import deepcopy
from datetime import datetime, timedelta
from email.utils import format_datetime
from zoneinfo import ZoneInfo

import pytest
import requests

from acquisition.providers import CninfoProvider, EastmoneyProvider
from acquisition.providers import eastmoney as em
from acquisition.datasets import get_spec
from acquisition.normalize import normalize_batch

TZ = ZoneInfo("Asia/Shanghai")
NOW = datetime(2026, 9, 5, 18, 0, tzinfo=TZ)


class Clock:
    def __init__(self):
        self.now = NOW
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += timedelta(seconds=seconds)


class Response:
    def __init__(self, payload=None, status=200, headers=None):
        self.payload = payload
        self.status_code = status
        self.headers = headers or {}
        self.closed = False

    def json(self, **kwargs):
        if isinstance(self.payload, Exception):
            raise self.payload
        return deepcopy(self.payload)

    def close(self):
        self.closed = True


class Client:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        assert self.responses, "Unexpected extra network attempt"
        result = self.responses.pop(0)
        if isinstance(result, Exception):
            raise result
        return result() if callable(result) else result


def request(dataset="finance", codes=None, day="2026-09-04", budget=300):
    return {"request_id": "batch-001", "dataset": dataset, "source": "eastmoney",
            "codes": codes or ["000001.SZ"], "start_date": day, "end_date": day,
            "period": "1d", "adjustment": "none", "requested_at": NOW.isoformat(),
            "deadline_at": (NOW + timedelta(seconds=budget)).isoformat()}


def fetch(req, *responses, clock=None):
    timer = clock or Clock()
    client = Client(*responses)
    result = EastmoneyProvider(client, timer, timer.sleep).fetch_batch(req["dataset"], req)
    return result, client, timer


def page(rows, *, pages=1, count=None):
    return Response({"success": True, "code": 0,
                     "result": {"pages": pages, "count": len(rows) if count is None else count, "data": rows}})


def finance_row(**overrides):
    return {"SECURITY_CODE": "000001", "SECUCODE": "000001.SZ",
            "REPORT_DATE": "2026-06-30 00:00:00", "REPORT_TYPE": "中报",
            "NOTICE_DATE": "2026-08-20 00:00:00", "UPDATE_DATE": "2026-09-04 12:34:56",
            "TOTALOPERATEREVE": "100001.2300", "EPSJB": "1.03", **overrides}


def notice(art="AN001", **overrides):
    return {"art_code": art, "title": "半年报", "notice_date": "2026-09-04 00:00:00",
            "codes": [{"stock_code": "000001"}, {"stock_code": "000002"}],
            "columns": [{"column_name": "定期报告"}], "display_time": "2026-09-04 19:02:03", **overrides}


def test_notice_accepts_native_colon_millisecond_display_time():
    result, _, _ = fetch(request("notices"), notice_page([
        notice(display_time="2026-09-04 19:02:03:816")]))
    row = result["outcomes"]["000001.SZ"]["rows"][0]
    assert row["display_time"] == "2026-09-04T19:02:03.816000+08:00"
    assert row["source_time"] == row["display_time"]


def notice_page(rows, *, total=None, number=1):
    return Response({"success": 1, "data": {"page_index": number, "page_size": em.PAGE_SIZE,
        "total_hits": len(rows) if total is None else total, "list": rows}})


def alist_row(**overrides):
    return {"SECURITY_CODE": "000001", "SECUCODE": "000001.SZ",
            "TRADE_DATE": "2026-09-04 00:00:00", "TRADE_ID": "106",
            "EXPLANATION": "连续三个交易日偏离值累计达到20%", "OPERATEDEPT_CODE": "D001",
            "OPERATEDEPT_NAME": "证券营业部", "BUY": "20.12", "SELL": "10.11", "NET": "10.01", **overrides}


def finance_responses(*update_pages):
    return (page([]), *update_pages)


def test_finance_preserves_identity_dates_and_raw_precision_once():
    req = request()
    original = deepcopy(req)
    raw = finance_row()
    result, client, _ = fetch(req, *finance_responses(page([raw])))
    row = result["outcomes"]["000001.SZ"]["rows"][0]
    assert row["report_date"] == "2026-06-30"
    assert row["notice_date"] == raw["NOTICE_DATE"]
    assert row["source_update_date"] == raw["UPDATE_DATE"]
    assert row["total_rev"] == "100001.2300"
    assert row["raw"] == raw and "source_time" not in row
    assert req == original and result["request"] == original
    assert len(client.calls) == 2
    assert client.calls[0][1]["params"]["type"] == "RPT_F10_FINANCE_MAINFINADATA"
    assert client.calls[0][1]["timeout"] == (5.0, 30.0)
    assert client.calls[0][1]["allow_redirects"] is False


def test_native_json_decimal_token_is_not_rounded_through_binary_float():
    response = requests.Response()
    response.status_code = 200
    response._content = (
        b'{"success":true,"code":0,"result":{"pages":1,"count":1,"data":['
        b'{"SECURITY_CODE":"000001","SECUCODE":"000001.SZ",'
        b'"REPORT_DATE":"2026-06-30","REPORT_TYPE":"half-year",'
        b'"NOTICE_DATE":"2026-08-20","UPDATE_DATE":"2026-09-04 12:00:00",'
        b'"TOTALOPERATEREVE":123456789012345.678901}]}}'
    )
    result, _, _ = fetch(request(), *finance_responses(response))
    row = result["outcomes"]["000001.SZ"]["rows"][0]
    assert row["total_rev"] == "123456789012345.678901"
    assert row["raw"]["TOTALOPERATEREVE"] == "123456789012345.678901"


@pytest.mark.parametrize("change,code", [
    ({"SECURITY_CODE": "000002"}, "SECURITY_MISMATCH"),
    ({"SECUCODE": "000002.SZ"}, "SECURITY_MISMATCH"),
    ({"REPORT_DATE": "2026-02-31"}, "INVALID_DATE"),
    ({"UPDATE_DATE": "yesterday"}, "INVALID_DATE"),
    ({"REPORT_TYPE": None}, "INVALID_RESPONSE"),
])
def test_finance_rejects_wrong_issuer_or_date(change, code):
    result, _, _ = fetch(request(), *finance_responses(page([finance_row(**change)])))
    assert result["outcomes"]["000001.SZ"]["error_code"] == code


def test_finance_complete_date_discovery_proves_no_change_for_an_issuer():
    result, _, _ = fetch(request(), page([]), page([]))
    assert result["outcomes"]["000001.SZ"] == {"status": "no_data", "rows": [], "reason": "empty_event_set"}
    assert normalize_batch(get_spec("finance"), result).units[0].status == "no_data"


def test_finance_maps_eastmoney_nq_suffix_to_project_bj_symbol():
    raw = finance_row(SECURITY_CODE="832010", SECUCODE="832010.NQ")
    result, _, _ = fetch(request(codes=["832010.BJ"]), *finance_responses(page([raw])))
    assert result["outcomes"]["832010.BJ"]["rows"][0]["symbol"] == "832010.BJ"


def test_finance_eps_diluted_and_nonrecurring_metrics_are_not_swapped():
    result, _, _ = fetch(request(), *finance_responses(page([finance_row(EPSXS="1.01", EPSKCJB="0.92")])))
    row = result["outcomes"]["000001.SZ"]["rows"][0]
    assert row["diluted_eps"] == "1.01" and row["non_gaap_eps"] == "0.92"


def test_finance_reads_every_page_and_checks_total(monkeypatch):
    monkeypatch.setattr(em, "PAGE_SIZE", 1)
    result, client, _ = fetch(request(), *finance_responses(
        page([finance_row()], pages=2, count=2),
        page([finance_row(REPORT_DATE="2026-03-31", REPORT_TYPE="一季报")], pages=2, count=2)))
    assert len(result["outcomes"]["000001.SZ"]["rows"]) == 2
    assert [call[1]["params"]["p"] for call in client.calls] == [1, 1, 2]


@pytest.mark.parametrize("second,error", [
    (lambda: page([], pages=2, count=2), "PAGINATION_INCOMPLETE"),
    (lambda: page([finance_row()], pages=2, count=2), "PAGINATION_DUPLICATE"),
    (lambda: page([finance_row(REPORT_DATE="2026-03-31")], pages=2, count=3), "PAGINATION_CHANGED"),
])
def test_partial_or_changed_report_never_returns_data(second, error):
    result, _, _ = fetch(request(), *finance_responses(page([finance_row()], pages=2, count=2), second()))
    assert result["outcomes"]["000001.SZ"] == {"status": "error", "rows": [],
        "error_code": error, "reason": result["outcomes"]["000001.SZ"]["reason"]}


def test_page_limit_is_error_not_success(monkeypatch):
    monkeypatch.setattr(em, "MAX_PAGES", 1)
    result, client, _ = fetch(request(), *finance_responses(page([finance_row()], pages=2, count=2)))
    assert result["outcomes"]["000001.SZ"]["error_code"] == "PAGINATION_LIMIT"
    assert len(client.calls) == 2


def test_http_provider_does_not_offer_capital_flow_fallback():
    result, client, _ = fetch(request("capital_flow_daily"))
    assert result["outcomes"]["000001.SZ"]["error_code"] == "INVALID_REQUEST"
    assert client.calls == []


def test_billboard_detail_keeps_both_sides_reasons_and_trade_identity():
    result, client, _ = fetch(request("alist_detail"), page([alist_row()]), page([alist_row()]))
    rows = result["outcomes"]["000001.SZ"]["rows"]
    assert [row["report_side"] for row in rows] == ["BUY", "SELL"]
    assert all(row["reason"] == alist_row()["EXPLANATION"] and row["trade_id"] == "106" for row in rows)
    assert all("rank" not in row for row in rows)
    assert client.calls[1][1]["params"]["reportName"].endswith("SELL")
    assert client.calls[0][1]["params"]["filter"] == "(TRADE_DATE='2026-09-04')"


def test_billboard_special_seats_with_same_zero_code_remain_distinct():
    first = alist_row(OPERATEDEPT_CODE="0", OPERATEDEPT_NAME="机构专用")
    second = alist_row(OPERATEDEPT_CODE="0", OPERATEDEPT_NAME="机构专用",
                       BUY="30.12", SELL="11.11", NET="19.01")
    result, _, _ = fetch(request("alist_detail"), page([first, second]), page([]))
    rows = result["outcomes"]["000001.SZ"]["rows"]
    assert [row["a_buy_amount"] for row in rows] == ["20.12", "30.12"]


def test_billboard_date_result_is_fetched_once_then_partitioned_from_cache():
    timer = Clock()
    rows = [alist_row(), alist_row(SECURITY_CODE="000002", SECUCODE="000002.SZ", TRADE_ID="107")]
    client = Client(page(rows))
    provider = EastmoneyProvider(client, timer, timer.sleep)
    first = provider.fetch_batch("alist_daily", request("alist_daily"))
    second_request = request("alist_daily", codes=["000002.SZ"])
    second_request["request_id"] = "batch-002"
    second = provider.fetch_batch("alist_daily", second_request)
    assert first["outcomes"]["000001.SZ"]["status"] == "data"
    assert second["outcomes"]["000002.SZ"]["status"] == "data"
    assert len(client.calls) == 1


def test_billboard_second_side_failure_discards_partial_first_side():
    result, _, _ = fetch(request("alist_detail"), page([alist_row()]), Response(ValueError()))
    outcome = result["outcomes"]["000001.SZ"]
    assert outcome["status"] == "error" and outcome["rows"] == []


def test_event_source_explicit_empty_response_is_legal():
    result, _, _ = fetch(request("alist_daily"), Response({"success": False, "code": 9201,
        "message": "返回数据为空", "result": None}))
    assert result["outcomes"]["000001.SZ"] == {"status": "no_data", "rows": [], "reason": "empty_event_set"}


def test_event_network_empty_is_not_legal_empty():
    result, client, _ = fetch(request("alist_daily"), Response(ValueError("empty body")))
    assert result["outcomes"]["000001.SZ"]["error_code"] == "INVALID_JSON"
    assert len(client.calls) == 1


def test_notices_require_all_pages_and_preserve_issuer_associations(monkeypatch):
    monkeypatch.setattr(em, "PAGE_SIZE", 1)
    result, client, _ = fetch(request("notices"), notice_page([notice("AN001")], total=2),
        notice_page([notice("AN002")], total=2, number=2))
    rows = result["outcomes"]["000001.SZ"]["rows"]
    assert len(rows) == 2 and rows[0]["source_security_codes"] == ["000001", "000002"]
    assert rows[0]["source_time"] == "2026-09-04T19:02:03+08:00"
    assert client.calls[1][1]["params"]["page_index"] == 2


@pytest.mark.parametrize("overrides,code", [
    ({"notice_date": "2026-09-03"}, "SOURCE_DATE_MISMATCH"),
    ({"display_time": "2026-09-06 00:00:00"}, "INVALID_SOURCE_TIME"),
    ({"art_code": ""}, "DUPLICATE_IDENTITY"),
])
def test_notice_identity_and_publication_date_failures(overrides, code):
    result, _, _ = fetch(request("notices"), notice_page([notice(**overrides)]))
    assert result["outcomes"]["000001.SZ"]["error_code"] == code


def test_global_notice_without_requested_association_is_legal_no_data():
    result, _, _ = fetch(request("notices"), notice_page([notice(codes=[{"stock_code": "000002"}])]))
    assert result["outcomes"]["000001.SZ"]["status"] == "no_data"


def test_no_native_notice_time_is_not_replaced_with_receive_time():
    result, _, _ = fetch(request("notices"), notice_page([notice(display_time=None)]))
    assert "source_time" not in result["outcomes"]["000001.SZ"]["rows"][0]


def test_notice_date_only_is_not_fabricated_into_midnight_timestamp():
    result, _, _ = fetch(request("notices"), notice_page([notice(display_time="2026-09-04")]))
    row = result["outcomes"]["000001.SZ"]["rows"][0]
    assert row["display_time"] == "2026-09-04" and "source_time" not in row


def test_non_listed_notice_association_is_ignored_without_poisoning_the_date():
    result, _, _ = fetch(request("notices"), notice_page([
        notice(codes=[{"stock_code": "A25209"}])]))
    assert result["outcomes"]["000001.SZ"]["status"] == "no_data"


def test_excluded_notice_rows_must_still_prove_date_and_distinct_article_count():
    excluded = notice(codes=[{"stock_code": "A25209"}])
    for rows, reason in (([dict(excluded, notice_date="2026-09-03")], "SOURCE_DATE_MISMATCH"),
                         ([excluded, excluded], "DUPLICATE_IDENTITY")):
        result, _, _ = fetch(request("notices"), notice_page(rows))
        assert result["outcomes"]["000001.SZ"]["error_code"] == reason


@pytest.mark.parametrize("codes", [[], [{}], [{"stock_code": 600000}], [{"stock_code": "000001"}, {}]])
def test_unresolved_notice_association_preserves_original_partition(codes):
    from sqlalchemy import create_engine, text
    from acquisition.store import Store

    raw, _, _ = fetch(request("notices"), notice_page([notice(codes=codes)]))
    spec = get_spec("notices")
    batch = normalize_batch(spec, raw)
    engine = create_engine("sqlite://")
    store = Store(engine)
    store.prepare_progress_schema()
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE si_notice_eastmoney (stock_code TEXT, notice_date DATE, art_code TEXT)"))
        conn.execute(text("CREATE INDEX by_day ON si_notice_eastmoney(stock_code, notice_date)"))
        conn.execute(text("INSERT INTO si_notice_eastmoney VALUES ('000001','2026-09-04','OLD')"))
    store.begin_request([batch.units[0].unit], batch.request_id, NOW)
    assert store.commit(spec, batch)["error"] == 1
    with engine.connect() as conn:
        assert conn.execute(text("SELECT art_code FROM si_notice_eastmoney")).scalar_one() == "OLD"
    assert store.states(spec.name)[0]["next_retry_at"] is not None
    engine.dispose()


def test_notice_empty_and_incomplete_are_distinguished():
    complete, _, _ = fetch(request("notices"), notice_page([]))
    incomplete, _, _ = fetch(request("notices"), notice_page([], total=1))
    assert complete["outcomes"]["000001.SZ"]["status"] == "no_data"
    assert incomplete["outcomes"]["000001.SZ"]["error_code"] == "PAGINATION_INCOMPLETE"


def test_transport_retries_only_three_times_then_stops_source_batch():
    result, client, clock = fetch(request(codes=["000001.SZ", "000002.SZ"]),
        requests.Timeout(), requests.ConnectionError(), requests.Timeout())
    assert len(client.calls) == 3 and clock.sleeps == [2, 10]
    assert all(item["error_code"] == "SOURCE_UNAVAILABLE" for item in result["outcomes"].values())


@pytest.mark.parametrize("retry_after", ["17", format_datetime(NOW + timedelta(seconds=17))])
def test_retry_after_is_respected(retry_after):
    result, client, clock = fetch(request(), Response(status=429, headers={"Retry-After": retry_after}),
                                  page([]), page([finance_row()]))
    assert result["outcomes"]["000001.SZ"]["status"] == "data"
    assert clock.sleeps == [17] and len(client.calls) == 3


def test_retry_after_beyond_whole_deadline_does_not_sleep_or_retry():
    result, client, clock = fetch(request(budget=10), Response(status=429, headers={"Retry-After": "60"}))
    assert result["outcomes"]["000001.SZ"]["error_code"] == "DEADLINE_EXCEEDED"
    assert len(client.calls) == 1 and clock.sleeps == []


def test_late_response_is_rejected_and_no_next_page_is_requested():
    clock = Clock()
    def late_page():
        clock.now += timedelta(seconds=11)
        return page([finance_row()], pages=2, count=2)
    result, client, _ = fetch(request(budget=10), late_page, clock=clock)
    assert result["outcomes"]["000001.SZ"]["error_code"] == "DEADLINE_EXCEEDED"
    assert len(client.calls) == 1


def test_access_denied_is_not_retried_for_every_security():
    result, client, _ = fetch(request(codes=["000001.SZ", "000002.SZ"]), Response(status=403))
    assert len(client.calls) == 1
    assert {v["error_code"] for v in result["outcomes"].values()} == {"SOURCE_ACCESS_DENIED"}


@pytest.mark.parametrize("change", [
    {"start_date": "2026-9-4"}, {"end_date": "2026-09-06"},
    {"period": "1m"}, {"adjustment": "front"}, {"source": "other"},
    {"requested_at": "2026-09-05T18:00:00"},
])
def test_invalid_request_does_not_open_network(change):
    req = request()
    req.update(change)
    result, client, _ = fetch(req)
    assert result["outcomes"]["000001.SZ"]["status"] == "error" and not client.calls


def test_cninfo_does_not_invent_dates_or_contact_an_unverified_endpoint():
    client = Client()
    result = CninfoProvider(client, Clock()).fetch_batch("finance", request())
    assert not client.calls
    assert result["outcomes"]["000001.SZ"]["error_code"] == "UNSUPPORTED_DISCLOSURE_PROTOCOL"
