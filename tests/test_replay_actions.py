"""Frozen issuer facts with synthetic database rows. No live cash movements."""
from contextlib import nullcontext
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
import json
from types import SimpleNamespace

import pytest

from server.engine import replay_actions as actions
from server.engine.causal_replay import cash_dividend


def _rows(code="002823", article=None):
    event, proof = next((k,v) for k,v in actions._PAYMENTS.items()
                        if v.code == code and (article is None or v.article == article))
    plan = "10派" + str(Decimal(proof.gross)*10) + "元"
    payload = dict(SECURITY_CODE=code, SECUCODE=code+(".SH" if code.startswith("6") else ".SZ"),
                   REPORT_DATE=proof.period, NOTICE_DATE=proof.record_date, EQUITY_RECORD_DATE=proof.record_date,
                   EX_DIVIDEND_DATE=proof.ex_date, ASSIGN_PROGRESS="实施分配", IMPL_PLAN_PROFILE=plan,
                   PRETAX_BONUS_RMB=str(Decimal(proof.gross)*10), BONUS_RATIO=None, BONUS_IT_RATIO=None, IT_RATIO=None)
    row = dict(stock_code=code, event_id=event, ex_dividend_date=proof.ex_date, report_period=proof.period,
               dividend_plan=plan, assign_progress="实施分配", data_source="eastmoney_stock_dividend",
               quality_status="COMPLETE", received_at="2026-12-31", first_received_at="2026-12-01", batch_id="batch")
    _sign(row, payload)
    notice = dict(stock_code=code, art_code=proof.article, title="权益分派实施公告",
                  notice_date=proof.record_date, display_time=proof.record_date+" 17:00:00",
                  association_validated=1, quality_status="SOURCE_IDENTITY_VALIDATED",
                  permission_status="PUBLIC", received_at="2026-12-28")
    return row, notice, proof


def _sign(row, payload):
    row["source_payload_json"] = json.dumps(payload)
    row["source_hash"] = row["data_version"] = sha256(row["source_payload_json"].encode()).hexdigest()


def _mock(rows, notices):
    source = iter([rows, notices])
    def execute(stmt, args):
        assert str(stmt).lstrip().startswith("SELECT /*+ MAX_EXECUTION_TIME(4000)")
        return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: next(source)))
    return SimpleNamespace(connect=lambda: nullcontext(SimpleNamespace(execute=execute)))


@pytest.mark.parametrize("code,gross,adjustment", [
    ("002823", .244276, .2436283),
    ("301092", .26, .2591728),
    ("603068", .01, .01),
])
def test_exact_payment_scope_separate_exchange_price_and_gross_cash(code, gross, adjustment):
    row, notice, proof = _rows(code)
    result = actions.load_actions(_mock([row], [notice]), proof.pay_date, proof.pay_date)
    json.dumps(result, allow_nan=False)
    assert len(result) == 1
    assert result[0]["gross_per_share"] == gross
    assert result[0]["reference_adjustment"] == adjustment
    assert result[0]["scope"] == "RETROSPECTIVE_SETTLEMENT_ONLY"
    assert result[0]["notice_url"] == proof.url
    assert actions.load_actions(None, "2025-01-01", "2025-12-16") == []


@pytest.mark.parametrize("field,value", [
    ("BONUS_IT_RATIO", 1), ("IT_RATIO", 2), ("BONUS_RATIO", 1),
    ("SECURITY_CODE", "601318"), ("PRETAX_BONUS_RMB", .244276),
    ("EX_DIVIDEND_DATE", "2026-05-19"), ("EQUITY_RECORD_DATE", "2026-05-14"),
    ("ASSIGN_PROGRESS", "预案"), ("NOTICE_DATE", "2026-05-21"),
])
def test_changed_payload_never_creates_cash_even_if_hash_valid(field, value):
    row, notice, proof = _rows()
    _sign(row, {**json.loads(row["source_payload_json"]), field:value})
    assert actions._verified(row, notice, proof) is None


@pytest.mark.parametrize("code,record,day,article,close,reference,gross,adjustment", [
    ("600887", "2025-12-16", "2025-12-17", "AN202512081796416438", 28.95, 28.47, .48, .48),
    ("300057", "2026-05-25", "2026-05-26", "AN202605191822453301", 8.81, 8.80, .01, .01),
    ("300088", "2026-06-02", "2026-06-03", "AN202605261822885645", 7.23, 7.18, .05, .0495845),
    ("603687", "2026-06-18", "2026-06-22", "AN202606111823460717", 19.45, 19.41, .04244, .04),
    ("600562", "2026-07-08", "2026-07-09", "AN202607021826661687", 21.13, 20.98, .152, .152),
    ("600739", "2026-08-12", "2026-08-13", "AN202608061827717250", 10.89, 10.74, .15, .15),
    ("600763", "2026-11-24", "2026-11-25", "AN202611181831830202", 34.47, 34.02, .45, .45),
    ("601009", "2026-11-24", "2026-11-25", "AN202611171831790734", 13.50, 13.17, .33122, .33122),
    ("002119", "2026-05-07", "2026-05-08", "AN202604271821612459", 22.38, 22.34, .04, .04),
    ("301081", "2026-06-05", "2026-06-08", "AN202606011823132833", 18.19, 18.14, .05, .05),
    ("601998", "2026-06-09", "2026-06-10", "AN202606021823164068", 7.65, 7.46, .193, .193),
    ("002057", "2026-06-22", "2026-06-23", "AN202606111823456541", 13.40, 13.34, .058, .058),
    ("300488", "2026-06-29", "2026-06-30", "AN202606231823778595", 45.66, 45.46, .20, .1968622),
    ("300041", "2026-06-29", "2026-06-30", "AN202606231823771919", 14.84, 14.69, .15, .15),
    ("601988", "2026-07-09", "2026-07-10", "AN202607051826728109", 5.83, 5.71, .1169, .1169),
    ("603099", "2026-07-09", "2026-07-10", "AN202607021826665486", 34.11, 33.97, .145, .145),
    ("601375", "2026-08-13", "2026-08-14", "AN202608051827670048", 4.15, 4.13, .022, .022),
    ("301381", "2026-09-09", "2026-09-10", "AN202609021828931291", 22.88, 22.63, .25, .25),
    ("600233", "2026-09-15", "2026-09-16", "AN202609091829172494", 17.17, 17.05, .12, .12),
    ("600926", "2026-09-24", "2026-09-28", "AN202609181829616200", 17.23, 16.77, .46, .46),
    ("000739", "2026-09-30", "2026-10-08", "AN202609231829814037", 27.74, 27.61, .139, .1348349),
    ("002142", "2026-11-04", "2026-11-05", "AN202610291831173654", 33.88, 33.48, .40, .40),
    ("601328", "2026-12-10", "2026-12-11", "AN202612061832423474", 8.74, 8.57, .168, .168),
    ("601658", "2026-12-10", "2026-12-11", "AN202612031832346201", 5.74, 5.61, .133, .133),
    ("600177", "2026-03-26", "2026-03-27", "AN202603201820672386", 7.78, 7.70, 0.08, 0.0779),
    ("600398", "2026-05-08", "2026-05-11", "AN202604291821765172", 6.61, 6.20, 0.41, 0.41),
    ("600845", "2026-05-14", "2026-05-15", "AN202605071822035375", 23.72, 23.49, 0.23, 0.23),
    ("300739", "2026-06-05", "2026-06-08", "AN202606011823132817", 29.46, 29.39, 0.07, 0.07),
    ("601166", "2026-06-11", "2026-06-12", "AN202606071823340949", 18.79, 18.29, 0.501, 0.501),
    ("601916", "2026-06-25", "2026-06-26", "AN202606181823669690", 2.99, 2.86, 0.131, 0.131),
    ("601108", "2026-07-03", "2026-07-06", "AN202606261824982614", 9.12, 9.07, 0.05, 0.05),
    ("000750", "2026-07-09", "2026-07-10", "AN202607031826704941", 3.77, 3.74, 0.03, 0.03),
    ("601156", "2026-07-15", "2026-07-16", "AN202607071826774102", 16.51, 15.83, 0.677, 0.677),
    ("601186", "2026-07-27", "2026-07-28", "AN202607191827109091", 6.49, 6.19, 0.30, 0.30),
    ("601555", "2026-08-06", "2026-08-07", "AN202607311827531090", 8.22, 8.00, 0.22, 0.22),
    ("600177", "2026-09-17", "2026-09-18", "AN202609111829275880", 8.30, 8.10, 0.20, 0.20),
    ("600312", "2026-10-14", "2026-10-15", "AN202610081830212364", 20.13, 19.89, 0.242, 0.242),
    ("601128", "2026-11-12", "2026-11-13", "AN202611081831532375", 6.41, 6.28, 0.13, 0.13),
])
def test_frozen_ex_date_close_gap_matches_issuer_cash(code, record, day, article, close, reference,
                                                      gross, adjustment):
    row, notice, proof = _rows(code, article)
    notice.update(art_code=article, title=proof.title or notice["title"])
    event, = actions.load_actions(_mock([row], [notice]), day, day)
    assert event["record_date"] == record
    assert event["pay_date"] == event["ex_date"] == day
    assert event["reference_adjustment"] == adjustment
    bar = dict(pre_close=reference, dividend=event)
    credit = cash_dividend(bar, close, 1300, day)
    assert credit["gross_per_share"] == gross
    assert credit["net"] == round(gross * 1300 * .8, 2)
    assert cash_dividend(bar, close, 1300, record) is None
    # At a half-cent tie (34.11 - .145 -> 33.97), +.01 lands on the
    # opposite inclusive boundary. Check both prices outside the tolerance.
    if Decimal(str(close)) - Decimal(str(reference)) - Decimal(str(adjustment)) == Decimal("-.005"):
        assert cash_dividend(bar, round(close - .01, 2), 1300, day) is None
        assert cash_dividend(bar, round(close + .02, 2), 1300, day) is None
    else:
        assert cash_dividend(bar, close + .01, 1300, day) is None


@pytest.mark.parametrize("code", [
    "600941", "002275", "000920", "601398", "300057", "300088",
    "002119", "301081", "601998", "002057", "300488", "601988", "601375",
    "301381", "600233", "600926", "000739", "002142", "601328", "601658",
    "300041", "603099",
])
def test_payment_requires_issuer_specific_implementation_notice(code):
    row, notice, proof = _rows(code)
    notice["title"] = proof.title
    assert actions._verified(row, notice, proof)["notice_id"] == proof.article
    for wrong in ("分红预案", "权益分派实施公告", None, proof.title + "更正"):
        assert actions._verified(row, {**notice, "title": wrong}, proof) is None


def test_unknown_payment_day_notice_or_duplicate_evidence_rejected():
    row, notice, proof = _rows("601198")
    assert actions._verified(row, notice, replace(proof, pay_date="2026-07-29")) is None
    assert actions._verified({**row, "data_version": "wrong"}, notice, proof) is None
    assert actions._verified(row, {**notice, "permission_status": "REJECTED"}, proof) is None
    assert actions._verified(row, {**notice, "art_code": "different"}, proof) is None
    for records, articles in (([row], []), ([row], [notice, notice]), ([row, row], [notice]),
                                 ([row, {**row, "event_id": "conflict"}], [notice])):
        assert not actions.load_actions(_mock(records, articles), "2026-01-01", "2026-12-30")
