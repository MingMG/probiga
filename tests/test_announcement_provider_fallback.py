from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
from datetime import date, datetime, time, timedelta
from hashlib import sha256
import json
import threading
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import create_engine, event, text

from server.common.announcement_provider import (
    AnnouncementProviderError,
    CNINFO_PROVIDER_RECEIPT_SCHEMA,
    CNINFO_STEADY_REQUEST_INTERVAL_SECONDS,
    CninfoMarketAnnouncementProvider,
    ProviderBackedAnnouncementAdapter,
)
from server.common.official_historical_daily_evidence import official_daily_delisting_evidence
from server.common.qmt_announcement_pit import (
    ANNOUNCEMENT_FALLBACK_REASON_CODES,
    AnnouncementCatalog,
    AnnouncementCheckpoint,
    CNINFO_ANNOUNCEMENT_SOURCE,
    HistoricalReconstructionContext,
    QMT_ANNOUNCEMENT_RECONSTRUCTION_AUTHORITY_V3_SCHEMA,
    QMT_ANNOUNCEMENT_RECONSTRUCTION_STOCK_SCOPE,
    QMT_ANNOUNCEMENT_SCHEDULER_RECOVERY_ORIGIN,
    QMTAnnouncementBlocked,
    _validate_reconstruction_context,
    _explicit_qmt_unavailability_reason,
    _fallback_receipt_valid,
    canonical_hash,
    synchronize_historical_cninfo_announcements,
    synchronize_qmt_announcements,
    validate_complete_historical_reconstruction_batch,
    validate_complete_qmt_announcement_batch,
    validate_task_result,
)
from server.common.pit_facts import (
    PIT_AVAILABLE,
    PIT_DATA_BLOCKED,
    PIT_NO_ROWS,
    _fallback_event_receipt_valid,
    append_source_coverage,
    canonical_hash as pit_canonical_hash,
    ensure_pit_fact_schema,
    load_event_facts,
    resolve_common_fact_cutoff,
)


def _epoch_ms(second: int) -> int:
    value = datetime(
        2026, 8, 28, 20, 44, second,
        tzinfo=ZoneInfo("Asia/Shanghai"),
    )
    return int(value.timestamp() * 1000)


def _row(code: str, index: int, *, event_id: str | None = None) -> dict:
    return {
        "secCode": code,
        "announcementId": event_id or f"event-{code}-{index:03d}",
        "announcementTime": _epoch_ms(59 - index),
        "announcementTitle": f"announcement {index}",
        "adjunctUrl": f"finalpage/{code}-{index}.PDF",
    }


def _row_on_date(code: str, index: int, day: date) -> dict:
    published = datetime(
        day.year, day.month, day.day, 20, 44, 59,
        tzinfo=ZoneInfo("Asia/Shanghai"),
    ) - timedelta(seconds=index)
    return {
        "secCode": code,
        "announcementId": f"event-{code}-{day:%Y%m%d}-{index:03d}",
        "announcementTime": int(published.timestamp() * 1000),
        "announcementTitle": f"announcement {day:%Y%m%d}-{index}",
        "adjunctUrl": f"finalpage/{code}-{day:%Y%m%d}-{index}.PDF",
    }


def _row_at(code: str, index: int, published_at: datetime) -> dict:
    row = _row_on_date(code, index, published_at.date())
    row["announcementTime"] = round(
        published_at.replace(tzinfo=ZoneInfo("Asia/Shanghai")).timestamp() * 1000
    )
    return row


class _Response:
    def __init__(self, body: dict) -> None:
        self._body = body
        self.encoding = ""

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict:
        return self._body


class _HttpStatusError(RuntimeError):
    def __init__(self, response) -> None:
        self.response = response
        super().__init__(f"HTTP {response.status_code}")


class _HttpFailureResponse:
    def __init__(self, *, status_code: int, retry_after: str = "") -> None:
        self.status_code = int(status_code)
        self.headers = {"Retry-After": retry_after}

    def raise_for_status(self) -> None:
        raise _HttpStatusError(self)


class _FakeTime:
    def __init__(self) -> None:
        self.value = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.value

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(float(seconds))
        self.value += float(seconds)


class _Client:
    def __init__(
        self,
        *,
        masters: list[list[dict]],
        rows_by_code: dict[str, list[dict]],
        confirmation_drift_code: str = "",
        last_page_drift_code: str = "",
        wrong_echo_code: str = "",
    ) -> None:
        self.masters = masters
        self.rows_by_code = rows_by_code
        self.confirmation_drift_code = confirmation_drift_code
        self.last_page_drift_code = last_page_drift_code
        self.wrong_echo_code = wrong_echo_code
        self.get_count = 0
        self.post_count = defaultdict(int)
        self.requested_stock_identities: list[str] = []
        self.lock = threading.Lock()

    def get(self, _url: str) -> _Response:
        with self.lock:
            index = min(self.get_count, len(self.masters) - 1)
            self.get_count += 1
            rows = [dict(item) for item in self.masters[index]]
        return _Response({"stockList": rows})

    def post(self, _url: str, *, data: dict) -> _Response:
        stock_identity = str(data["stock"])
        code, _org_id = stock_identity.split(",", 1)
        page = int(data["pageNum"])
        with self.lock:
            self.requested_stock_identities.append(stock_identity)
            self.post_count[(code, page)] += 1
            call_count = self.post_count[(code, page)]
        window_start_text, window_end_text = str(data["seDate"]).split(
            "~", 1
        )
        window_start = date.fromisoformat(window_start_text)
        window_end = date.fromisoformat(window_end_text)
        shanghai = ZoneInfo("Asia/Shanghai")
        rows = [
            dict(item) for item in self.rows_by_code.get(code, [])
            if window_start
            <= datetime.fromtimestamp(
                int(item["announcementTime"]) / 1000.0,
                tz=ZoneInfo("UTC"),
            ).astimezone(shanghai).date()
            <= window_end
        ]
        total = len(rows)
        start = (page - 1) * 30
        page_rows = rows[start:start + 30]
        if (
            code == self.confirmation_drift_code
            and page == 1
            and call_count == 2
            and page_rows
        ):
            page_rows[0]["announcementTitle"] = "changed during capture"
        if (
            code == self.last_page_drift_code
            and page > 1
            and call_count == 2
            and page_rows
        ):
            page_rows[-1]["announcementTitle"] = "changed last page"
        expected_pages = max(1, (total + 29) // 30)
        return _Response({
            "pageNum": (
                page + 1 if code == self.wrong_echo_code else page
            ),
            "totalRecordNum": total,
            "totalpages": total // 30,
            "hasMore": page < expected_pages,
            "announcements": page_rows if total else None,
        })

    def close(self) -> None:
        return None


class _DenseSweepClient(_Client):
    """Inject bounded same-day pagination drift without changing totals."""

    def __init__(
        self,
        *args,
        dense_day: date,
        first_sweep_duplicate: bool = False,
        drift_every_sweep: bool = False,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.dense_day = dense_day
        self.first_sweep_duplicate = first_sweep_duplicate
        self.drift_every_sweep = drift_every_sweep
        self.dense_sweep = 0

    def post(self, _url: str, *, data: dict) -> _Response:
        page = int(data["pageNum"])
        exact_dense_day = str(data["seDate"]) == (
            f"{self.dense_day.isoformat()}~{self.dense_day.isoformat()}"
        )
        if exact_dense_day and page == 1:
            self.dense_sweep += 1
        response = super().post(_url, data=data)
        if not exact_dense_day:
            return response
        body = response.json()
        page_rows = body.get("announcements") or []
        if (
            self.first_sweep_duplicate
            and self.dense_sweep == 1
            and page == 2
            and page_rows
        ):
            code = str(data["stock"]).split(",", 1)[0]
            dense_rows = [
                dict(item) for item in self.rows_by_code[code]
                if datetime.fromtimestamp(
                    int(item["announcementTime"]) / 1000.0,
                    tz=ZoneInfo("UTC"),
                ).astimezone(ZoneInfo("Asia/Shanghai")).date()
                == self.dense_day
            ]
            page_rows[0] = dense_rows[0]
        if self.drift_every_sweep and page == 1 and page_rows:
            page_rows[0]["announcementTitle"] = (
                f"drifting snapshot {self.dense_sweep}"
            )
        return response


class _RateLimitedClient(_Client):
    def __init__(
        self, *args, failures: int, status_code: int = 403, **kwargs
    ) -> None:
        super().__init__(*args, **kwargs)
        self.failures = int(failures)
        self.status_code = int(status_code)
        self.attempts = 0

    def post(self, _url: str, *, data: dict):
        self.attempts += 1
        if self.attempts <= self.failures:
            return _HttpFailureResponse(
                status_code=self.status_code,
                retry_after="3" if self.status_code in {403, 429, 567} else "",
            )
        return super().post(_url, data=data)


class _TooManyPagesClient(_Client):
    def post(self, _url: str, *, data: dict) -> _Response:
        return _Response({
            "pageNum": 1,
            "totalRecordNum": 6_001,
            "totalpages": 200,
            "hasMore": True,
            "announcements": [],
        })


class _FailOnCodeProvider(CninfoMarketAnnouncementProvider):
    def __init__(self, *args, fail_code: str, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.fail_code = fail_code

    def fetch(self, **kwargs):
        if kwargs.get("stock_code") == self.fail_code:
            raise AnnouncementProviderError(
                "ANNOUNCEMENT_FALLBACK_SOURCE_RATE_LIMITED",
                f"stock={self.fail_code},http=403",
            )
        return super().fetch(**kwargs)


def _master(*codes: str) -> list[dict]:
    return [
        {"code": code, "orgId": f"org-{code}", "category": "A"}
        for code in codes
    ]


def _provider(client: _Client) -> CninfoMarketAnnouncementProvider:
    return CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0,
        now_fn=lambda: datetime(2026, 8, 29, 9, 0),
    )


def _historical_authority(
    catalog: AnnouncementCatalog, target: date,
) -> dict:
    no_trade_codes = [catalog.codes[-1]]
    truth = {
        "schema": "probiga.qmt-daily-market-consumer-truth.v1",
        "requested_sessions": [target.isoformat()],
        "catalog_batch_id": catalog.batch_id,
        "catalog_manifest_hash": catalog.manifest_hash,
        "catalog_member_set_hash": catalog.member_set_hash,
        "attested_row_count": len(catalog.codes) - len(no_trade_codes),
    }
    membership = {
        "snapshot_date": target.isoformat(),
        "quality_status": "QMT_VALIDATED",
        "source": "qmt.reference",
    }
    reconciliation = {
        "schema": "probiga.qmt-announcement-catalog-reconciliation.v2",
        "target_trade_date": target.isoformat(),
        "authority_catalog_batch_id": catalog.batch_id,
        "authority_catalog_manifest_hash": catalog.manifest_hash,
        "authority_eligible_count": len(catalog.codes),
        "prior_eligible_count": len(catalog.codes),
        "attested_daily_count": len(catalog.codes) - len(no_trade_codes),
        "native_no_trade_count": len(no_trade_codes),
        "native_no_trade_codes": no_trade_codes,
        "native_no_trade_codes_sha256": pit_canonical_hash(no_trade_codes),
        "excluded_from_prior": [],
        "added_to_prior": [],
    }
    return {
        "schema": "probiga.qmt-announcement-reconstruction-authority.v2",
        "target_trade_date": target.isoformat(),
        "catalog_batch_id": catalog.batch_id,
        "catalog_manifest_hash": catalog.manifest_hash,
        "catalog_member_set_hash": catalog.member_set_hash,
        "catalog_member_count": len(catalog.codes),
        "catalog_codes_sha256": pit_canonical_hash(list(catalog.codes)),
        "qmt_daily_truth": truth,
        "qmt_daily_truth_sha256": pit_canonical_hash(truth),
        "membership_snapshot": membership,
        "membership_snapshot_sha256": pit_canonical_hash(membership),
        "reconciliation": reconciliation,
        "reconciliation_sha256": pit_canonical_hash(reconciliation),
    }


def _historical_authority_v3(
    catalog: AnnouncementCatalog, target: date,
) -> dict:
    authority = _historical_authority(catalog, target)
    authority["schema"] = QMT_ANNOUNCEMENT_RECONSTRUCTION_AUTHORITY_V3_SCHEMA
    authority["execution_origin"] = (
        QMT_ANNOUNCEMENT_SCHEDULER_RECOVERY_ORIGIN
    )
    authority["stock_scope_authority"] = (
        QMT_ANNOUNCEMENT_RECONSTRUCTION_STOCK_SCOPE
    )
    authority.pop("membership_snapshot")
    authority.pop("membership_snapshot_sha256")
    return authority


def test_historical_authority_v3_requires_exact_stock_scope_contract() -> None:
    target = date(2026, 9, 3)
    catalog = AnnouncementCatalog(
        batch_id="catalog-historical-20260903",
        manifest_hash="a" * 64,
        member_set_hash="b" * 64,
        codes=("000001", "600519"),
        qmt_by_code={"000001": "000001.SZ", "600519": "600519.SH"},
    )

    def validate(authority: dict) -> None:
        _validate_reconstruction_context(
            HistoricalReconstructionContext(
                target_trade_date=target,
                source_query_cutoff_at=datetime.combine(
                    target, datetime.max.time()
                ),
                reconstruction_started_at=datetime(2026, 9, 5, 13, 0),
                scheduler_run_uid="1" * 32,
                build_sha="2" * 40,
                authority=authority,
            ),
            catalog=catalog,
        )

    validate(_historical_authority_v3(catalog, target))

    v2_without_membership = _historical_authority(catalog, target)
    v2_without_membership.pop("membership_snapshot")
    v2_without_membership.pop("membership_snapshot_sha256")
    with pytest.raises(QMTAnnouncementBlocked):
        validate(v2_without_membership)

    for field, value in (
        ("stock_scope_authority", ""),
        ("membership_snapshot", {"snapshot_date": target.isoformat()}),
        ("membership_snapshot_sha256", "a" * 64),
    ):
        invalid_v3 = _historical_authority_v3(catalog, target)
        invalid_v3[field] = value
        with pytest.raises(QMTAnnouncementBlocked):
            validate(invalid_v3)


def test_historical_reconstruction_reconciles_official_effective_day_delisting(
    monkeypatch, tmp_path,
) -> None:
    from server.common.pit_facts import _bind_signed_historical_event_selection

    target = date(2026, 11, 13)
    zone = ZoneInfo("Asia/Shanghai")
    traded, delisted, prelisting, no_trade = "000001", "002731", "301661", "600519"
    catalog = AnnouncementCatalog(
        batch_id="catalog-historical-20261113",
        manifest_hash="a" * 64,
        member_set_hash="b" * 64,
        codes=(traded, delisted, prelisting, no_trade),
        qmt_by_code={traded: "000001.SZ", delisted: "002731.SZ", prelisting: "301661.SZ", no_trade: "600519.SH"},
    )
    published = datetime.combine(target, time.min, tzinfo=zone)
    observed = published + timedelta(days=1, hours=21)
    started = observed.replace(tzinfo=None) + timedelta(hours=1)
    reconstructed = started + timedelta(seconds=20)
    notice = "证券代码：002731。关于公司股票终止上市暨摘牌的公告。摘牌日期：2026年11月13日。"
    document = {
        "source_url": "https://static.cninfo.com.cn/finalpage/2026-11-13/1225669888.PDF",
        "observed_at": observed.isoformat(),
        "source_text": notice,
        "source_text_sha256": sha256(notice.encode()).hexdigest(),
        "official_document_sha256": "c" * 64,
        "announcement_id": "1225669888",
        "announcement_time_ms": int(published.timestamp() * 1000),
        "source_row_sha256": "d" * 64,
    }
    def delisting_entity(proof_document: dict) -> dict:
        core = {
            "stock_code": delisted,
            "classification": "DELISTED",
            "evidence": official_daily_delisting_evidence(
                [proof_document], stock_code=delisted, day=target.isoformat(), cutoff=observed,
            ),
        }
        return {**core, "row_hash": pit_canonical_hash(core)}

    entity = delisting_entity(document)
    from server.common.official_listing_evidence import ISSUANCE_SCHEMA
    from server.common.qmt_datadir_daily_coverage import listing_evidence

    issuance_text = (
        "示例股份有限公司首次公开发行股票并在创业板上市发行公告。"
        "发行人股票简称为“示例”，股票代码为“301661”，该简称和代码同时用于本次发行。"
        "确保其资金账户在2026年11月16日（T+2日）日终有足额的新股认购资金。"
    )
    issuance = {
        "schema": ISSUANCE_SCHEMA, "stock_code": prelisting, "not_listed_through": "2026-11-16",
        "publication_date": target.isoformat(), "captured_at": observed.isoformat(),
        "announcement_id": "1225669889",
        "source_url": "https://static.cninfo.com.cn/finalpage/2026-11-13/1225669889.PDF",
        "source_text": issuance_text, "source_text_sha256": sha256(issuance_text.encode()).hexdigest(),
        "official_document_sha256": "e" * 64,
    }
    prelisting_entity = {"stock_code": prelisting, "classification": "NOT_LISTED",
                         "evidence": listing_evidence(issuance, prelisting, target.isoformat(), cutoff=started)}
    prelisting_entity["row_hash"] = pit_canonical_hash(prelisting_entity)
    daily_manifest_hash = "e" * 64
    authority = _historical_authority_v3(catalog, target)
    authority["qmt_daily_truth"].update(
        provider="qmt_datadir", decision_known_at=observed.isoformat(), attested_row_count=1,
        truth_hash=daily_manifest_hash,
    )
    authority["qmt_daily_truth_sha256"] = pit_canonical_hash(authority["qmt_daily_truth"])
    authority["reconciliation"].update(attested_daily_count=1, official_delisted_entities=[entity],
                                       official_prelisting_entities=[prelisting_entity])
    authority["reconciliation_sha256"] = pit_canonical_hash(authority["reconciliation"])

    def context(candidate: dict) -> HistoricalReconstructionContext:
        return HistoricalReconstructionContext(
            target_trade_date=target,
            source_query_cutoff_at=datetime.combine(target, time.max),
            reconstruction_started_at=started,
            scheduler_run_uid="1" * 32,
            build_sha="2" * 40,
            authority=candidate,
        )

    monkeypatch.setattr(
        ProviderBackedAnnouncementAdapter,
        "bind_capture_deadline",
        lambda adapter, **_kwargs: setattr(adapter, "_deadline_monotonic", float("inf")),
    )

    def capture(candidate: dict, checkpoint_name: str):
        master = _master(*catalog.codes)
        client = _Client(
            masters=[master, master],
            rows_by_code={traded: [_row_on_date(traded, 0, target)], prelisting: [_row_on_date(prelisting, 1, target)],
                          delisted: [], no_trade: []},
        )
        provider = CninfoMarketAnnouncementProvider(
            client=client, minimum_request_interval=0, now_fn=lambda: started + timedelta(seconds=10),
        )
        engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
        ensure_pit_fact_schema(engine)
        times = iter((started, reconstructed))
        return engine, synchronize_historical_cninfo_announcements(
            engine,
            adapter=ProviderBackedAnnouncementAdapter(provider, workers=1),
            checkpoint_root=tmp_path / checkpoint_name,
            catalog=catalog,
            context=context(candidate),
            now_fn=lambda: next(times, reconstructed + timedelta(seconds=1)),
            batch_size=2,
        )

    engine, result = capture(authority, "native")
    assert validate_task_result(result, 0) == "complete"
    assert result["coverage_count"] == 4
    assert result["reconstruction_provenance"]["authority"]["reconciliation"]["official_delisted_entities"] == [entity]

    stored_catalog = SimpleNamespace(
        batch_id=catalog.batch_id,
        manifest_hash=catalog.manifest_hash,
        member_set_hash=catalog.member_set_hash,
        members=[
            {"stock_code": code, "qmt_code": catalog.qmt_by_code[code]}
            for code in catalog.codes
        ],
        eligible_codes=lambda _target: list(catalog.codes),
    )
    monkeypatch.setattr("server.common.qmt_stock_catalog.load_stock_catalog", lambda *_a, **_k: stored_catalog)

    def load_exact_manifest(_connection, day, *, decision_known_at, manifest_hash, verify_rows):
        assert day == target.isoformat()
        assert decision_known_at == reconstructed
        assert manifest_hash == daily_manifest_hash
        assert verify_rows is False
        return {"entities": [entity, prelisting_entity]}

    monkeypatch.setattr(
        "server.common.qmt_datadir_daily_coverage.load_daily_manifest", load_exact_manifest,
    )

    def read_complete_batch(database):
        return validate_complete_historical_reconstruction_batch(
            database,
            codes=catalog.codes,
            decision_at=reconstructed + timedelta(seconds=1),
            window_start=target - timedelta(days=30),
            window_end=target,
            expected_trade_date=target,
        )

    readback = read_complete_batch(engine)
    assert readback["batch_id"] == result["batch_id"]
    assert readback["reconstruction_sha256"] == result["reconstruction_sha256"]

    def read_signed_batch(database, publication):
        return _bind_signed_historical_event_selection(
            database,
            {**publication, "stage_attempt_uid": "5" * 64, "stage_evidence_sha256": "6" * 64},
            codes=[traded],
            decision=reconstructed + timedelta(seconds=2),
            received=reconstructed,
            completion=reconstructed + timedelta(seconds=1),
            window_start=target - timedelta(days=30),
            window_end=target,
        )

    signed = read_signed_batch(engine, result)
    assert tuple(signed.members) == (traded,)
    assert signed.batch["batch_id"] == result["batch_id"]
    assert signed.batch["batch_root_hash"] == result["batch_root_hash"]
    assert signed.batch["reconstruction_provenance"] == result["reconstruction_provenance"]

    alternate_document = {
        **document,
        "source_url": document["source_url"].replace("1225669888", "1225669889"),
        "announcement_id": "1225669889",
        "official_document_sha256": "f" * 64,
        "source_row_sha256": "0" * 64,
    }
    substituted = deepcopy(authority)
    substituted["reconciliation"]["official_delisted_entities"] = [delisting_entity(alternate_document)]
    substituted["reconciliation_sha256"] = pit_canonical_hash(substituted["reconciliation"])
    other_engine, accepted_task = capture(substituted, "substituted")
    assert validate_task_result(accepted_task, 0) == "complete"
    with pytest.raises(QMTAnnouncementBlocked, match="COMPLETE_BATCH_NOT_FOUND") as blocked:
        read_complete_batch(other_engine)
    assert blocked.value.detail == "ValueError"
    with pytest.raises(ValueError, match="effective-day delisting proof differs from the daily manifest"):
        read_signed_batch(other_engine, accepted_task)

    wrong_day = deepcopy(authority)
    wrong_notice = notice.replace("11月13日", "11月16日")
    wrong_day["reconciliation"]["official_delisted_entities"][0]["evidence"]["documents"][0].update(
        source_text=wrong_notice, source_text_sha256=sha256(wrong_notice.encode()).hexdigest(),
    )
    late = deepcopy(authority)
    late["reconciliation"]["official_delisted_entities"][0]["evidence"]["documents"][0]["observed_at"] = (
        observed + timedelta(seconds=1)
    ).isoformat()
    overlapping = deepcopy(authority)
    overlapping["reconciliation"].update(
        native_no_trade_codes=[delisted], native_no_trade_codes_sha256=pit_canonical_hash([delisted]),
    )
    for changed in (wrong_day, late, overlapping):
        reconciliation = changed["reconciliation"]
        altered_entity = reconciliation["official_delisted_entities"][0]
        altered_entity.pop("row_hash")
        altered_entity["row_hash"] = pit_canonical_hash(altered_entity)
        changed["reconciliation_sha256"] = pit_canonical_hash(reconciliation)
        with pytest.raises(QMTAnnouncementBlocked, match="RECONSTRUCTION_AUTHORITY_INVALID"):
            _validate_reconstruction_context(context(changed), catalog=catalog)

        tampered = deepcopy(result)
        provenance = tampered["reconstruction_provenance"]
        provenance["authority"] = changed
        provenance.pop("reconstruction_sha256")
        digest = pit_canonical_hash(provenance)
        provenance["reconstruction_sha256"] = tampered["reconstruction_sha256"] = digest
        with pytest.raises(ValueError, match="provenance"):
            validate_task_result(tampered, 0)


def _fetch(provider: CninfoMarketAnnouncementProvider, code: str):
    suffix = "SH" if code.startswith("6") else "SZ"
    return provider.fetch(
        stock_code=code,
        qmt_code=f"{code}.{suffix}",
        requested_start_time="20260729000000",
        requested_end_time="20260828235959",
    )


def test_cninfo_exact_stock_nonempty_and_empty_receipts_are_sealed() -> None:
    master = _master("000001", "600519", "999999")
    client = _Client(
        masters=[master, master],
        rows_by_code={"000001": [_row("000001", 0)], "600519": []},
    )
    provider = _provider(client)
    adapter = ProviderBackedAnnouncementAdapter(provider, workers=2)
    adapter.bind_capture_deadline(
        fact_cutoff_at=datetime.now(), max_capture_delay=timedelta(minutes=30)
    )
    for qmt_code in ("000001.SZ", "600519.SH"):
        adapter.download_history_data(
            qmt_code,
            period="announcement",
            start_time="20260729000000",
            end_time="20260828235959",
        )
    frames = adapter.get_market_data_ex(
        field_list=[],
        stock_list=["000001.SZ", "600519.SH"],
        period="announcement",
        start_time="20260729000000",
        end_time="20260828235959",
        count=-1,
        dividend_type="none",
        fill_data=False,
    )
    receipts = adapter.capture_receipts()

    assert len(frames["000001.SZ"]) == 1
    assert frames["600519.SH"].empty
    assert client.get_count == 2
    assert set(client.requested_stock_identities) == {
        "000001,org-000001", "600519,org-600519"
    }
    assert set(receipts) == {"000001", "600519"}
    assert {item["schema"] for item in receipts.values()} == {
        CNINFO_PROVIDER_RECEIPT_SCHEMA
    }
    assert {item["result_count"] for item in receipts.values()} == {0, 1}
    assert all(
        item["security_master_sha256"]
        == item["security_master_end_sha256"]
        for item in receipts.values()
    )
    assert all(item["directory_member_count"] == 3 for item in receipts.values())
    assert all(
        item["directory_catalog_coverage_count"] == 2
        and item["directory_catalog_missing_count"] == 0
        and item["directory_catalog_extra_count"] == 1
        for item in receipts.values()
    )


def test_cninfo_security_master_is_loaded_once_under_concurrency() -> None:
    codes = ("000001", "000002", "000003", "000004")
    master = _master(*codes)
    client = _Client(
        masters=[master, master], rows_by_code={code: [] for code in codes}
    )
    provider = _provider(client)
    adapter = ProviderBackedAnnouncementAdapter(provider, workers=4)
    adapter.bind_capture_deadline(
        fact_cutoff_at=datetime.now(), max_capture_delay=timedelta(minutes=30)
    )
    qmt_codes = [f"{code}.SZ" for code in codes]
    for qmt_code in qmt_codes:
        adapter.download_history_data(
            qmt_code,
            period="announcement",
            start_time="20260729000000",
            end_time="20260828235959",
        )
    adapter.get_market_data_ex(
        field_list=[], stock_list=qmt_codes, period="announcement",
        start_time="20260729000000", end_time="20260828235959",
        count=-1, dividend_type="none", fill_data=False,
    )
    adapter.capture_receipts()
    assert client.get_count == 2


def test_cninfo_missing_catalog_member_never_becomes_empty_complete() -> None:
    master = _master("000001")
    provider = _provider(_Client(masters=[master], rows_by_code={}))
    with pytest.raises(AnnouncementProviderError) as exc:
        _fetch(provider, "600519")
    assert exc.value.reason_code == (
        "ANNOUNCEMENT_FALLBACK_SECURITY_MASTER_INCOMPLETE"
    )


def test_cninfo_supplements_temporarily_omitted_stock_from_verified_historical_org_id() -> None:
    master = _master("000001")
    client = _Client(
        masters=[master, master],
        rows_by_code={
            "000001": [_row("000001", 0)],
            "000698": [_row("000698", 0)],
        },
    )
    requested_missing: list[list[str]] = []

    def resolver(missing: list[str]) -> dict[str, str]:
        requested_missing.append(list(missing))
        return {"000698": "org-000698"}

    provider = CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0.0,
        now_fn=lambda: datetime(2026, 12, 1, 22, 45, 0),
        verified_org_id_resolver=resolver,
    )
    provider.prepare_catalog_codes(["000001", "000698"])
    r1 = _fetch(provider, "000001")
    r2 = _fetch(provider, "000698")
    finalized = provider.finalize_receipts({"000001": r1.receipt, "000698": r2.receipt})
    assert requested_missing == [["000698"]]
    assert len(r2.rows) == 1
    assert finalized["000698"]["org_id"] == "org-000698"
    assert finalized["000698"]["query_stock_identity"] == "000698,org-000698"
    assert finalized["000001"]["security_master_sha256"] == finalized["000698"]["security_master_sha256"]
    assert finalized["000001"]["security_master_end_sha256"] == finalized["000698"]["security_master_sha256"]


def test_cninfo_duplicate_across_pages_blocks_complete() -> None:
    rows = [_row("000001", index) for index in range(31)]
    rows[30]["announcementId"] = rows[0]["announcementId"]
    master = _master("000001")
    provider = _provider(
        _Client(masters=[master], rows_by_code={"000001": rows})
    )
    with pytest.raises(AnnouncementProviderError) as exc:
        _fetch(provider, "000001")
    assert exc.value.reason_code == "ANNOUNCEMENT_FALLBACK_PAGINATION_CHANGED"


def test_cninfo_single_page_is_not_replayed() -> None:
    master = _master("000001")
    provider = _provider(_Client(
        masters=[master],
        rows_by_code={"000001": [_row("000001", 0)]},
        confirmation_drift_code="000001",
    ))
    result = _fetch(provider, "000001")
    assert len(result.rows) == 1
    assert provider._client.post_count[("000001", 1)] == 1
    assert result.receipt["pagination_mode"] == "EXACT_STOCK_SINGLE_PAGE"


def test_cninfo_dense_day_requires_two_complete_identical_sweeps() -> None:
    master = _master("000001")
    provider = _provider(_Client(
        masters=[master],
        rows_by_code={
            "000001": [_row("000001", index) for index in range(31)]
        },
    ))
    result = _fetch(provider, "000001")
    assert len(result.rows) == 31
    assert result.receipt["pagination_mode"] == (
        "EXACT_STOCK_DATE_SHARDS_DOUBLE_ATTESTED"
    )
    assert result.receipt["pagination_round_count"] == 2
    assert result.receipt["pagination_attempt_count"] == 2
    assert result.receipt["pagination_invalid_round_count"] == 0
    assert result.receipt["pagination_complete_round_attempts"] == [1, 2]
    assert len(set(
        result.receipt["pagination_complete_round_sha256"][-2:]
    )) == 1
    dense_leaves = [
        item for item in result.receipt["date_shard_manifest"]
        if item["capture_mode"] == "DENSE_DAY_COMPLETE_SWEEP"
    ]
    assert len(dense_leaves) == 1
    assert dense_leaves[0]["result_count"] == 31
    assert dense_leaves[0]["provider_page_count"] == 2


def test_cninfo_dense_day_raw_drift_never_becomes_complete() -> None:
    master = _master("000001")
    provider = _provider(_DenseSweepClient(
        masters=[master],
        rows_by_code={
            "000001": [_row("000001", index) for index in range(31)]
        },
        dense_day=date(2026, 8, 28),
        drift_every_sweep=True,
    ))

    with pytest.raises(AnnouncementProviderError) as exc:
        _fetch(provider, "000001")
    assert exc.value.reason_code == "ANNOUNCEMENT_FALLBACK_PAGINATION_CHANGED"


def _rehash_cninfo_shard_pagination(receipt: dict) -> None:
    payload = {
        "total_record_count": receipt["provider_total_record_count"],
        "reported_totalpages": receipt["provider_reported_totalpages"],
        "first_page_sha256": receipt["first_page_anchor_sha256"],
        "last_page_sha256": receipt["last_page_anchor_sha256"],
        **{field: receipt[field] for field in (
            "pagination_mode", "page_count", "page_sha256", "last_page_has_more",
            "first_page_recheck_sha256", "date_shard_manifest_sha256", "date_shard_recheck_sha256",
            "pagination_round_count", "pagination_query_count", "pagination_attempt_count",
            "pagination_invalid_round_count", "pagination_complete_round_sha256",
            "pagination_complete_round_attempts", "date_shard_split_version",
            "excluded_after_cutoff", "pagination_frozen_proof",
        ) if field in receipt},
    }
    receipt["pagination_sha256"] = canonical_hash(payload)


def test_cninfo_post_cutoff_insert_does_not_change_frozen_sweeps(
    tmp_path, monkeypatch,
) -> None:
    code = "000877"
    cutoff = datetime(2026, 11, 9, 18, 30, 31)
    retained = [
        _row_at(code, index, cutoff - timedelta(seconds=index))
        for index in range(60)
    ]
    late = _row_at(code, 60, cutoff + timedelta(milliseconds=1))

    class LateInsertClient(_Client):
        capture_round = 0

        def post(self, url, *, data):
            if data["seDate"] == "2026-10-10~2026-11-09" and data["pageNum"] == "1":
                self.capture_round += 1
                self.rows_by_code[code] = (
                    [late, *retained] if self.capture_round % 2 == 0 else retained
                )
            return super().post(url, data=data)

    master = _master(code)
    client = LateInsertClient(masters=[master, master], rows_by_code={code: retained})
    catalog = AnnouncementCatalog(
        batch_id="cninfo-frozen-catalog", manifest_hash="a" * 64, member_set_hash="b" * 64,
        codes=(code,), qmt_by_code={code: f"{code}.SZ"},
    )
    monkeypatch.setattr("server.common.qmt_announcement_pit._load_catalog", lambda *_: catalog)
    received = cutoff + timedelta(minutes=5)
    provider = CninfoMarketAnnouncementProvider(
        client=client, minimum_request_interval=0, now_fn=lambda: received,
    )
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)
    result = synchronize_qmt_announcements(
        engine, xtdata=ProviderBackedAnnouncementAdapter(provider), checkpoint_root=tmp_path,
        source=CNINFO_ANNOUNCEMENT_SOURCE, fallback_reason=next(iter(ANNOUNCEMENT_FALLBACK_REASON_CODES)),
        capture_fact_cutoff_at=cutoff, now_fn=lambda: received,
    )
    assert result["status"] == "COMPLETE"
    assert client.capture_round == 2
    assert result["event_count"] == 60
    with engine.connect() as connection:
        coverage = connection.execute(text("""
            SELECT payload_json, known_at FROM st_pit_source_coverage
            WHERE stock_code = :code
        """), {"code": code}).mappings().one()
        event_ids = connection.execute(text("SELECT event_key FROM st_pit_event_revision")).scalars().all()
    engine.dispose()
    assert set(event_ids) == {f"cninfo:{row['announcementId']}" for row in retained}
    assert datetime.fromisoformat(coverage["known_at"]) == received
    evidence = json.loads(coverage["payload_json"])["watermark"]["evidence"]
    receipt = evidence["provider_receipt"]
    assert receipt["provider_total_record_count"] == 61
    assert receipt["pagination_complete_round_attempts"] == [1, 2]
    assert len(set(receipt["pagination_complete_round_sha256"])) == 2
    assert receipt["excluded_after_cutoff"][0]["source_event_id"] == late["announcementId"]
    assert receipt["pagination_frozen_proof"]["schema"] == "probiga.cninfo-frozen-pagination.v1"
    prior, final = receipt["pagination_frozen_proof"]["complete_rounds"]
    assert prior["raw_count"] == 60 and final["raw_count"] == 61
    assert prior["query_count"] + 1 == final["query_count"]
    assert prior["frozen_sha256"] == final["frozen_sha256"]
    assert prior["raw_manifest_sha256"] == receipt["date_shard_recheck_sha256"]
    assert final["raw_manifest_sha256"] == receipt["date_shard_manifest_sha256"]
    assert prior["raw_manifest_sha256"] != final["raw_manifest_sha256"]

    def both_validate(candidate):
        return (
            _fallback_receipt_valid(
                candidate, source=CNINFO_ANNOUNCEMENT_SOURCE, stock_code=code, qmt_code=f"{code}.SZ",
                requested_start_time="20261010000000", requested_end_time="20261109183031",
                result_count=60, catalog_codes=(code,),
            ),
            _fallback_event_receipt_valid(
                {**evidence, "provider_receipt": candidate, "provider_receipt_hash": pit_canonical_hash(candidate)},
                source=CNINFO_ANNOUNCEMENT_SOURCE, stock_code=code, result_count=60,
            ),
        )

    assert both_validate(receipt) == (True, True)
    for changed_field, changed_value in (
        ("frozen_sha256", "f" * 64),
        ("raw_manifest_sha256", "f" * 64),
        ("retained_count", 59),
        ("query_count", prior["query_count"] + 1),
    ):
        changed = deepcopy(receipt)
        changed["pagination_frozen_proof"]["complete_rounds"][0][changed_field] = changed_value
        _rehash_cninfo_shard_pagination(changed)
        assert both_validate(changed) == (False, False)

    changed = deepcopy(receipt)
    changed["pagination_frozen_proof"]["schema"] = "probiga.cninfo-frozen-pagination.v99"
    _rehash_cninfo_shard_pagination(changed)
    assert both_validate(changed) == (False, False)

    # A legacy receipt needs identical raw digests and its original manifest
    # commitment. Merely removing the new proof cannot certify different raw sets.
    changed = deepcopy(receipt)
    changed.pop("pagination_frozen_proof")
    changed["quality_status"] = "EXACT_STOCK_DATE_SHARDS_DOUBLE_ATTESTED"
    changed["date_shard_recheck_sha256"] = changed["date_shard_manifest_sha256"]
    _rehash_cninfo_shard_pagination(changed)
    assert both_validate(changed) == (False, False)


@pytest.mark.parametrize("shape", ["within_page", "across_pages", "split_leaves"])
def test_cninfo_complete_sweeps_accept_same_raw_records_in_different_order(
    shape: str,
) -> None:
    code = "000001"
    days = (
        [date(2026, 8, 20)] * 20 + [date(2026, 8, 27)] * 20
        if shape == "split_leaves" else [date(2026, 8, 20)] * 40
    )
    rows = [_row_on_date(code, index, day) for index, day in enumerate(days)]
    # Equal publication times do not establish a provider sort tie-breaker.
    for row, day in zip(rows, days):
        row["announcementTime"] = _row_on_date(code, 0, day)["announcementTime"]

    class ReorderingClient(_Client):
        capture_round = 0

        def post(self, url, *, data):
            if data["seDate"] == "2026-07-29~2026-08-28" and data["pageNum"] == "1":
                self.capture_round += 1
                reordered = list(rows)
                if self.capture_round % 2 == 0:
                    if shape == "within_page":
                        reordered[:30] = reversed(reordered[:30])
                    else:
                        reordered.reverse()
                self.rows_by_code[code] = reordered
            return super().post(url, data=data)

    master = _master(code)
    client = ReorderingClient(masters=[master, master], rows_by_code={code: rows})
    provider = _provider(client)
    capture = provider._capture_stable_date_shards
    raw_manifest_hashes = []

    def observe_capture(**kwargs):
        result = capture(**kwargs)
        raw_manifest_hashes.append(pit_canonical_hash(result[1]))
        return result

    provider._capture_stable_date_shards = observe_capture
    result = _fetch(provider, code)
    receipt = provider.finalize_receipts({code: result.receipt})[code]

    assert len(result.rows) == len({row["announcement_id"] for row in result.rows}) == 40
    assert receipt["pagination_complete_round_attempts"] == [1, 2]
    assert receipt["pagination_invalid_round_count"] == 0
    assert len(set(receipt["pagination_complete_round_sha256"])) == 1
    # The stability proof ignores ordering; the raw audit evidence preserves it.
    assert len(raw_manifest_hashes) == len(set(raw_manifest_hashes)) == 2
    assert _fallback_receipt_valid(
        receipt,
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        stock_code=code,
        qmt_code=f"{code}.SZ",
        requested_start_time="20260729000000",
        requested_end_time="20260828235959",
        result_count=40,
        catalog_codes=(code,),
    ) is True

    # Reproduce the immutable legacy encoding for an already sealed raw pair.
    receipt.pop("pagination_frozen_proof")
    receipt["quality_status"] = "EXACT_STOCK_DATE_SHARDS_DOUBLE_ATTESTED"
    receipt["data_version"] = canonical_hash("probiga.cninfo-per-stock-announcement.v1")
    receipt["date_shard_recheck_sha256"] = receipt["date_shard_manifest_sha256"]
    _rehash_cninfo_shard_pagination(receipt)
    assert _fallback_receipt_valid(
        receipt, source=CNINFO_ANNOUNCEMENT_SOURCE, stock_code=code,
        qmt_code=f"{code}.SZ", requested_start_time="20260729000000",
        requested_end_time="20260828235959", result_count=40, catalog_codes=(code,),
    )
    assert _fallback_event_receipt_valid(
        {
            "provider_receipt": receipt, "provider_receipt_hash": pit_canonical_hash(receipt),
            "window_start": "2026-07-29", "query_end_time": "20260828235959",
            "catalog_member_count": 1,
        },
        source=CNINFO_ANNOUNCEMENT_SOURCE, stock_code=code, result_count=40,
    )


@pytest.mark.parametrize("fault", ["missing_row", "raw_field_drift", "nonconsecutive"])
def test_cninfo_identity_stability_keeps_complete_consecutive_raw_proof(
    fault: str,
) -> None:
    code = "000001"
    rows = [_row_on_date(code, index, date(2026, 8, 20)) for index in range(31)]

    class InvalidSweepClient(_Client):
        capture_round = 0

        def post(self, url, *, data):
            if data["seDate"] == "2026-07-29~2026-08-28" and data["pageNum"] == "1":
                self.capture_round += 1
            response = super().post(url, data=data)
            page_rows = response.json().get("announcements") or []
            dense_page_two = (
                data["seDate"] == "2026-08-20~2026-08-20"
                and data["pageNum"] == "2"
            )
            if fault == "missing_row" and dense_page_two:
                page_rows.pop()
            elif fault == "nonconsecutive" and dense_page_two and self.capture_round % 2 == 0:
                page_rows[0] = dict(rows[0])
            elif fault == "raw_field_drift":
                for row in page_rows:
                    # A raw field outside normalized event columns still matters.
                    row["rawAdjunctVersion"] = self.capture_round
            return response

    client = InvalidSweepClient(masters=[_master(code)], rows_by_code={code: rows})
    provider = _provider(client)
    with pytest.raises(AnnouncementProviderError) as exc:
        _fetch(provider, code)
    assert exc.value.reason_code == "ANNOUNCEMENT_FALLBACK_PAGINATION_CHANGED"
    assert exc.value.detail == f"stock={code},stable-date-shard-sweeps-unavailable"
    assert client.capture_round == 8


def test_cninfo_300936_shape_recovers_only_after_two_stable_sweeps() -> None:
    code = "300936"
    dense_day = date(2026, 8, 20)
    rows = (
        [_row_on_date(code, index, dense_day) for index in range(58)]
        + [_row_on_date(code, index, date(2026, 8, 24)) for index in range(8)]
        + [_row_on_date(code, 0, date(2026, 8, 27))]
    )
    master = _master(code)
    client = _DenseSweepClient(
        masters=[master, master],
        rows_by_code={code: rows},
        dense_day=dense_day,
        first_sweep_duplicate=True,
    )
    provider = _provider(client)

    result = _fetch(provider, code)
    finalized = provider.finalize_receipts({code: result.receipt})[code]

    assert len(result.rows) == 67
    assert len({item["announcement_id"] for item in result.rows}) == 67
    assert result.receipt["pagination_invalid_round_count"] == 1
    assert result.receipt["pagination_attempt_count"] == 3
    assert result.receipt["pagination_complete_round_attempts"] == [2, 3]
    assert len(set(
        result.receipt["pagination_complete_round_sha256"][-2:]
    )) == 1
    assert _fallback_receipt_valid(
        finalized,
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        stock_code=code,
        qmt_code=f"{code}.SZ",
        requested_start_time="20260729000000",
        requested_end_time="20260828235959",
        result_count=67,
        catalog_codes=(code,),
    ) is True

    evidence = {
        "window_start": "2026-07-29",
        "query_end_time": "20260828235959",
        "catalog_member_count": 1,
        "catalog_member_set_hash": finalized[
            "requested_catalog_member_set_sha256"
        ],
        "provider_receipt": finalized,
        "provider_receipt_hash": pit_canonical_hash(finalized),
    }
    assert _fallback_event_receipt_valid(
        evidence,
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        stock_code=code,
        result_count=67,
    ) is True
    changed_receipt = dict(finalized)
    changed_receipt["pagination_complete_round_sha256"] = ["0" * 64] * 2
    changed = dict(evidence)
    changed["provider_receipt"] = changed_receipt
    changed["provider_receipt_hash"] = pit_canonical_hash(changed_receipt)
    assert _fallback_event_receipt_valid(
        changed,
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        stock_code=code,
        result_count=67,
    ) is False


def test_cninfo_default_steady_rate_fits_5555_single_page_capture_budget() -> None:
    master = _master("000001")
    provider = CninfoMarketAnnouncementProvider(
        client=_Client(masters=[master], rows_by_code={})
    )

    assert provider._minimum_interval == (
        CNINFO_STEADY_REQUEST_INTERVAL_SECONDS
    )
    assert 5_555 * CNINFO_STEADY_REQUEST_INTERVAL_SECONDS < 30 * 60


def test_cninfo_403_respects_retry_after_then_recovers() -> None:
    master = _master("000001")
    client = _RateLimitedClient(
        masters=[master], rows_by_code={"000001": []}, failures=1
    )
    clock = _FakeTime()
    provider = CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0.25,
        now_fn=lambda: datetime(2026, 8, 29, 9, 0),
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        jitter_fn=lambda _start, _end: 0.0,
    )

    result = _fetch(provider, "000001")

    assert result.receipt["result_count"] == 0
    assert client.attempts == 2
    assert sum(clock.sleeps) >= 3.0


def test_cninfo_504_retries_same_session_then_recovers() -> None:
    master = _master("000001")
    client = _RateLimitedClient(
        masters=[master], rows_by_code={"000001": []},
        failures=1, status_code=504,
    )
    clock = _FakeTime()
    provider = CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0.25,
        now_fn=lambda: datetime(2026, 8, 29, 9, 0),
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        jitter_fn=lambda _start, _end: 0.0,
    )

    assert _fetch(provider, "000001").receipt["result_count"] == 0
    assert client.attempts == 2
    assert sum(clock.sleeps) >= 1.0


@pytest.mark.parametrize("status_code,expected_attempts", ((504, 4), (400, 1)))
def test_cninfo_gateway_retry_is_finite_and_400_is_not_retried(
    status_code, expected_attempts
) -> None:
    master = _master("000001")
    client = _RateLimitedClient(
        masters=[master], rows_by_code={}, failures=10,
        status_code=status_code,
    )
    clock = _FakeTime()
    provider = CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        jitter_fn=lambda _start, _end: 0.0,
    )

    with pytest.raises(AnnouncementProviderError) as exc:
        _fetch(provider, "000001")
    assert exc.value.reason_code == "ANNOUNCEMENT_FALLBACK_SOURCE_QUERY_FAILED"
    assert client.attempts == expected_attempts


def test_cninfo_retry_backoff_cannot_cross_capture_deadline() -> None:
    master = _master("000001")
    client = _RateLimitedClient(
        masters=[master], rows_by_code={}, failures=10, status_code=504
    )
    clock = _FakeTime()
    provider = CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0.25,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        jitter_fn=lambda _start, _end: 0.0,
    )
    provider.bind_capture_deadline(remaining_seconds=0.5)

    with pytest.raises(AnnouncementProviderError) as exc:
        _fetch(provider, "000001")
    assert exc.value.reason_code == (
        "ANNOUNCEMENT_FALLBACK_CAPTURE_DEADLINE_EXPIRED"
    )
    assert client.attempts == 1


def test_cninfo_page_loop_cannot_cross_capture_deadline() -> None:
    master = _master("000001")
    client = _Client(
        masters=[master],
        rows_by_code={
            "000001": [_row("000001", index) for index in range(31)]
        },
    )
    clock = _FakeTime()
    provider = CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0.25,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
    )
    provider.bind_capture_deadline(remaining_seconds=0.6)

    with pytest.raises(AnnouncementProviderError) as exc:
        _fetch(provider, "000001")
    assert exc.value.reason_code == (
        "ANNOUNCEMENT_FALLBACK_CAPTURE_DEADLINE_EXPIRED"
    )
    # The root page plus one deterministic shard query complete; the next
    # request is rejected before it can cross the monotonic deadline.
    assert sum(client.post_count.values()) == 2


def test_cninfo_per_stock_page_limit_is_fail_closed() -> None:
    master = _master("000001")
    provider = _provider(_TooManyPagesClient(
        masters=[master], rows_by_code={}
    ))

    with pytest.raises(AnnouncementProviderError) as exc:
        _fetch(provider, "000001")
    assert exc.value.reason_code == (
        "ANNOUNCEMENT_FALLBACK_PAGINATION_LIMIT_EXCEEDED"
    )


def test_cninfo_page_echo_and_security_master_drift_block_complete() -> None:
    master = _master("000001")
    provider = _provider(_Client(
        masters=[master], rows_by_code={"000001": []},
        wrong_echo_code="000001",
    ))
    with pytest.raises(AnnouncementProviderError) as exc:
        _fetch(provider, "000001")
    assert exc.value.reason_code == "ANNOUNCEMENT_FALLBACK_PAGINATION_CHANGED"

    changed = _master("000001")
    changed[0]["orgId"] = "changed-org"
    provider = _provider(_Client(
        masters=[master, changed], rows_by_code={"000001": []}
    ))
    result = _fetch(provider, "000001")
    with pytest.raises(AnnouncementProviderError) as exc:
        provider.finalize_receipts({"000001": result.receipt})
    assert exc.value.reason_code == (
        "ANNOUNCEMENT_FALLBACK_SECURITY_MASTER_CHANGED"
    )


def test_publisher_revalidates_cninfo_v2_directory_and_pagination_proof() -> None:
    master = _master("000001", "600519")
    provider = _provider(_Client(
        masters=[master, master],
        rows_by_code={"000001": [_row("000001", 0)]},
    ))
    result = _fetch(provider, "000001")
    receipt = provider.finalize_receipts({"000001": result.receipt})["000001"]
    arguments = {
        "source": CNINFO_ANNOUNCEMENT_SOURCE,
        "stock_code": "000001",
        "qmt_code": "000001.SZ",
        "requested_start_time": "20260729000000",
        "requested_end_time": "20260828235959",
        "result_count": 1,
        "catalog_codes": ("000001",),
    }
    assert _fallback_receipt_valid(receipt, **arguments) is True
    for field, replacement in (
        ("directory_raw_sha256", "0" * 64),
        ("query_stock_identity", "000001,wrong"),
        ("last_page_has_more", True),
        ("pagination_sha256", "0" * 64),
        ("security_master_end_sha256", "0" * 64),
        ("requested_catalog_member_set_sha256", "0" * 64),
    ):
        changed = dict(receipt)
        changed[field] = replacement
        assert _fallback_receipt_valid(changed, **arguments) is False


def test_only_frozen_qmt_unavailability_is_fallback_eligible() -> None:
    assert _explicit_qmt_unavailability_reason(
        RuntimeError("NO_PERMISSION")
    ) == "QMT_ANNOUNCEMENT_NO_PERMISSION_OR_QUERY_FAILED"
    assert _explicit_qmt_unavailability_reason(
        ModuleNotFoundError("No module named 'xtquant'", name="xtquant")
    ) == "QMT_ANNOUNCEMENT_SDK_UNAVAILABLE"
    assert _explicit_qmt_unavailability_reason(TypeError("local bug")) == ""
    assert _explicit_qmt_unavailability_reason(
        RuntimeError("database unavailable")
    ) == ""


def test_signed_big_qmt_terminal_pandas_failure_is_fallback_eligible() -> None:
    error = RuntimeError(
        "Big QMT announcement failed: Traceback (most recent call last):\n"
        '  File "D:/broker/python/_PyContextInfo.py", line 701, '
        'in get_market_data_ex\n'
        "    import pandas as pd\n"
        "ModuleNotFoundError: No module named 'pandas'"
    )

    assert _explicit_qmt_unavailability_reason(error) == (
        "QMT_ANNOUNCEMENT_TERMINAL_DEPENDENCY_UNAVAILABLE"
    )


@pytest.mark.parametrize(
    "message",
    (
        "ModuleNotFoundError: No module named 'pandas'",
        (
            "Big QMT announcement failed: ModuleNotFoundError: "
            "No module named 'pandas'"
        ),
        (
            "Big QMT announcement failed: _PyContextInfo.py: "
            "ModuleNotFoundError: No module named 'pandas'"
        ),
        (
            "Big QMT announcement failed: _PyContextInfo.py: "
            "get_market_data_ex: ModuleNotFoundError: No module named 'numpy'"
        ),
        (
            "local get_market_data_ex _PyContextInfo.py failed: "
            "ModuleNotFoundError: No module named 'pandas'"
        ),
    ),
)
def test_partial_terminal_dependency_fingerprints_cannot_authorize_fallback(
    message,
) -> None:
    assert _explicit_qmt_unavailability_reason(RuntimeError(message)) == ""


def test_cninfo_exact_receipts_publish_one_atomic_catalog_batch(
    monkeypatch, tmp_path
) -> None:
    cutoff = datetime(2026, 8, 29, 9, 0)
    master = _master("000001", "600519", "999999")
    client = _Client(
        masters=[master, master],
        rows_by_code={"000001": [_row("000001", 0)], "600519": []},
    )
    provider = CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0,
        now_fn=lambda: cutoff,
    )
    adapter = ProviderBackedAnnouncementAdapter(provider, workers=2)
    catalog = AnnouncementCatalog(
        batch_id="catalog-cninfo",
        manifest_hash="a" * 64,
        member_set_hash="b" * 64,
        codes=("000001", "600519"),
        qmt_by_code={"000001": "000001.SZ", "600519": "600519.SH"},
    )
    monkeypatch.setattr(
        "server.common.qmt_announcement_pit._load_catalog",
        lambda _engine, _cutoff: catalog,
    )
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)
    times = iter((
        cutoff,
        cutoff + timedelta(seconds=1),
    ))
    result = synchronize_qmt_announcements(
        engine,
        xtdata=adapter,
        checkpoint_root=tmp_path,
        now_fn=lambda: next(times, cutoff + timedelta(seconds=1)),
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        fallback_reason=next(iter(ANNOUNCEMENT_FALLBACK_REASON_CODES)),
        resume=False,
        batch_size=2,
    )

    assert result["status"] == "COMPLETE"
    assert result["source"] == CNINFO_ANNOUNCEMENT_SOURCE
    assert result["stock_count"] == result["coverage_count"] == 2
    assert result["event_count"] == 1
    assert result["empty_stock_count"] == 1
    with engine.connect() as connection:
        assert connection.execute(text(
            "SELECT COUNT(*) FROM st_pit_source_coverage "
            "WHERE source='cninfo.announcement' AND batch_id=:batch_id"
        ), {"batch_id": result["batch_id"]}).scalar_one() == 2
        assert connection.execute(text(
            "SELECT COUNT(*) FROM st_pit_event_revision "
            "WHERE source='cninfo.announcement' AND batch_id=:batch_id"
        ), {"batch_id": result["batch_id"]}).scalar_one() == 1


@pytest.mark.parametrize("state", ["sealed", "legacy-uncommitted", "legacy-committed"])
def test_cninfo_publish_retry_reuses_capture_after_directory_clock_advances(
    monkeypatch, tmp_path, state,
) -> None:
    from server.common import qmt_announcement_pit as announcement

    cutoff = datetime(2026, 8, 29, 9)
    code = "000001"
    master = _master(code)
    catalog = AnnouncementCatalog(
        batch_id="catalog-cninfo-retry", manifest_hash="a" * 64, member_set_hash="b" * 64,
        codes=(code,), qmt_by_code={code: f"{code}.SZ"},
    )
    monkeypatch.setattr(announcement, "_load_catalog", lambda *_: catalog)
    engine = create_engine("sqlite+pysqlite:///:memory:")
    ensure_pit_fact_schema(engine)
    publish = announcement._publish_batch

    def interrupt_publish(*args, **kwargs):
        raise QMTAnnouncementBlocked("TEST_PUBLISH_INTERRUPTED")

    def run(seconds, client):
        provider = CninfoMarketAnnouncementProvider(
            client=client, minimum_request_interval=0,
            now_fn=lambda: cutoff + timedelta(seconds=seconds),
        )
        return synchronize_qmt_announcements(
            engine, xtdata=ProviderBackedAnnouncementAdapter(provider),
            checkpoint_root=tmp_path, capture_fact_cutoff_at=cutoff,
            now_fn=lambda: cutoff + timedelta(seconds=seconds + 1),
            source=CNINFO_ANNOUNCEMENT_SOURCE,
            fallback_reason="QMT_ANNOUNCEMENT_API_UNAVAILABLE",
        )

    committed = state == "legacy-committed"
    legacy = committed or state == "legacy-uncommitted"
    if not committed:
        monkeypatch.setattr(announcement, "_publish_batch", interrupt_publish)
    initial = run(1, _Client(masters=[master, master], rows_by_code={code: [_row(code, 0)]}))
    if committed:
        assert initial["status"] == "COMPLETE"
        (tmp_path / initial["batch_id"] / "complete.json").unlink()
    else:
        assert initial["reason_code"] == "TEST_PUBLISH_INTERRUPTED"
    path = tmp_path / initial["batch_id"] / "prepared.json"
    prepared = json.loads(path.read_bytes())
    original_root = prepared["batch_root_hash"]
    if legacy:
        del prepared["provider_receipts"]
        del prepared["payload_hash"]
        path.write_text(json.dumps({**prepared, "payload_hash": canonical_hash(prepared)}), encoding="utf-8")

    monkeypatch.setattr(announcement, "_publish_batch", publish)
    client = _Client(masters=[master, master] if legacy else [master], rows_by_code={})
    result = run(5, client)
    assert client.requested_stock_identities == []
    if committed:
        assert result["reason_code"] == "QMT_ANNOUNCEMENT_PREPARED_ROOT_MISMATCH"
        assert json.loads(path.read_bytes())["batch_root_hash"] == original_root
        return
    assert result["status"] == "COMPLETE"
    assert result["batch_id"] == initial["batch_id"]
    assert result["coverage_count"] == result["event_count"] == 1
    if legacy:
        recovered = json.loads(path.read_bytes())
        assert recovered["superseded_batch_root_hash"] == original_root
        assert result["batch_root_hash"] != original_root
    else:
        assert result["batch_root_hash"] == original_root
        assert result["received_at"] == prepared["received_at"]


def test_cninfo_delta_validates_frozen_source_window_and_merged_parent(
    monkeypatch, tmp_path,
) -> None:
    from server.common.qmt_stock_catalog import StockCatalogBatch

    codes = ("000001", "600519")
    qmt_by_code = dict(zip(codes, ("000001.SZ", "600519.SH")))
    catalog = AnnouncementCatalog(
        batch_id="cninfo-delta-catalog", manifest_hash="a" * 64, member_set_hash="b" * 64,
        codes=codes, qmt_by_code=qmt_by_code,
    )
    stock_catalog = StockCatalogBatch(
        batch_id=catalog.batch_id, captured_at="2026-08-25 18:00:00",
        history_complete_from="2020-01-01", member_count=len(codes),
        member_set_hash=catalog.member_set_hash, manifest_hash=catalog.manifest_hash,
        native_sectors=("沪深A股",), members=tuple({
            "stock_code": code, "qmt_code": qmt_by_code[code], "list_date": "2020-01-01",
            "expire_date": None, "instrument_batch_id": "cninfo-delta-catalog-instruments",
            "instrument_type": "STOCK",
        } for code in codes),
    )
    monkeypatch.setattr("server.common.qmt_announcement_pit._load_catalog", lambda *_: catalog)
    monkeypatch.setattr("server.common.qmt_stock_catalog.load_stock_catalog", lambda *_args, **_kwargs: stock_catalog)
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)
    master = _master(*codes)
    initial_cutoff = datetime(2026, 8, 25, 18, 20)
    delta_cutoff = datetime(2026, 8, 26, 18, 20)
    prefix = {code: [_row_at(code, 0, datetime(2026, 8, 22, 17, 50))] for code in codes}
    eligible_delta = [
        _row_at(codes[0], index, delta_cutoff - timedelta(seconds=index)) for index in range(1, 32)
    ]
    late = _row_at(codes[0], 32, delta_cutoff + timedelta(milliseconds=1))

    def publish(cutoff, rows):
        provider = CninfoMarketAnnouncementProvider(
            client=_Client(masters=[master, master], rows_by_code=rows),
            minimum_request_interval=0, now_fn=lambda: cutoff + timedelta(minutes=3),
        )
        return synchronize_qmt_announcements(
            engine, xtdata=ProviderBackedAnnouncementAdapter(provider), checkpoint_root=tmp_path,
            source=CNINFO_ANNOUNCEMENT_SOURCE, fallback_reason="QMT_ANNOUNCEMENT_NO_PERMISSION_OR_QUERY_FAILED",
            capture_fact_cutoff_at=cutoff, now_fn=lambda: cutoff + timedelta(minutes=5),
            resume=False,
        )

    parent = publish(initial_cutoff, prefix)
    assert parent["status"] == "COMPLETE"
    child = publish(delta_cutoff, {codes[0]: [late, *eligible_delta, *prefix[codes[0]]], codes[1]: prefix[codes[1]]})
    assert child["status"] == "COMPLETE"
    assert child["parent_batch_id"] == parent["batch_id"]
    assert child["capture_window_start"] == "2026-08-23"
    assert child["event_count"] == len(eligible_delta)
    assert child["empty_stock_count"] == 1

    with engine.connect() as connection:
        payloads = {
            code: json.loads(payload) for code, payload in connection.execute(text("""
                SELECT stock_code, payload_json FROM st_pit_source_coverage WHERE batch_id=:batch_id
            """), {"batch_id": child["batch_id"]})
        }
    for code, retained_count in zip(codes, (len(eligible_delta), 0)):
        payload = payloads[code]
        evidence = payload["watermark"]["evidence"]
        receipt = evidence["provider_receipt"]
        assert receipt["requested_start_time"] == "20260823000000"
        assert receipt["result_count"] == retained_count
        assert payload["result_count"] == retained_count
        assert _fallback_event_receipt_valid(
            evidence, source=CNINFO_ANNOUNCEMENT_SOURCE, stock_code=code,
            result_count=payload["result_count"], source_rows=payload["source_rows"],
        )
    first_receipt = payloads[codes[0]]["watermark"]["evidence"]["provider_receipt"]
    assert first_receipt["pagination_frozen_proof"]["schema"] == "probiga.cninfo-frozen-pagination.v1"
    assert first_receipt["excluded_after_cutoff"][0]["source_event_id"] == late["announcementId"]

    proof = validate_complete_qmt_announcement_batch(
        engine, codes=codes, decision_at=delta_cutoff + timedelta(minutes=5), fact_cutoff_at=delta_cutoff,
        window_start="2026-07-27", window_end="2026-08-26", source=CNINFO_ANNOUNCEMENT_SOURCE,
    )
    assert proof["batch_id"] == child["batch_id"]
    assert proof["incremental_chain_root_hash"] == child["incremental_chain_root_hash"]
    facts = load_event_facts(
        engine, codes=codes, decision_at=delta_cutoff + timedelta(minutes=5), fact_cutoff_at=delta_cutoff,
        start_date="2026-07-27", end_date="2026-08-26", require_qmt_complete_batch=True,
    )
    assert len(facts.facts[codes[0]]) == len(eligible_delta) + 1
    assert len(facts.facts[codes[1]]) == 1

    payload = payloads[codes[0]]
    bad_rows = deepcopy(payload["source_rows"])
    bad_rows[-1]["published_at"] = (delta_cutoff + timedelta(milliseconds=1)).isoformat(timespec="microseconds")
    assert not _fallback_event_receipt_valid(
        payload["watermark"]["evidence"], source=CNINFO_ANNOUNCEMENT_SOURCE,
        stock_code=codes[0], result_count=payload["result_count"], source_rows=bad_rows,
    )

    # v2 DELTA_ONLY: unchanged stock stores 0 duplicated rows in child coverage,
    # while load_event_facts still returns its full 30-day history via the parent chain.
    assert payloads[codes[1]]["result_count"] == 0
    assert payloads[codes[1]]["source_rows"] == []
    assert payloads[codes[0]]["watermark"]["evidence"]["incremental_proof"]["storage_mode"] == "DELTA_ONLY"

    from server.common import qmt_announcement_pit as announcement_pit

    decode = announcement_pit._live_announcement_payload_evidence
    for field in ("delta_root_hash", "parent_batch_root_hash"):
        def altered_proof(row):
            payload, evidence = decode(row)
            if row.get("batch_id") == child["batch_id"]:
                chain = evidence["incremental_proof"]
                chain[field] = "f" * 64
                chain["chain_root_hash"] = canonical_hash({
                    key: value for key, value in chain.items() if key != "chain_root_hash"
                })
            return payload, evidence

        monkeypatch.setattr(announcement_pit, "_live_announcement_payload_evidence", altered_proof)
        with pytest.raises(QMTAnnouncementBlocked, match="QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND"):
            validate_complete_qmt_announcement_batch(
                engine, codes=codes, decision_at=delta_cutoff + timedelta(minutes=5),
                fact_cutoff_at=delta_cutoff, window_start="2026-07-27",
                window_end="2026-08-26", source=CNINFO_ANNOUNCEMENT_SOURCE,
            )
    engine.dispose()


def _assert_historical_selection_reuse(
    engine, *, catalog, target, decision, expected_batch_id, expected_empty_status,
) -> None:
    window_start = target - timedelta(days=30)
    cutoff_args = {
        "codes": catalog.codes,
        "decision_at": decision,
        "finance_start_date": "1900-01-01",
        "finance_end_date": target,
        "event_start_date": window_start,
        "event_end_date": target,
        "require_qmt_event_batch": True,
    }
    baseline_cutoff = resolve_common_fact_cutoff(engine, **cutoff_args)
    assert baseline_cutoff["status"] == PIT_AVAILABLE, baseline_cutoff.get("reason")
    selections = []
    coverage_queries = []

    def record_coverage_query(_connection, _cursor, statement, *_args):
        if "st_pit_source_coverage" in statement:
            coverage_queries.append(statement)

    event.listen(engine, "before_cursor_execute", record_coverage_query)
    try:
        cutoff = resolve_common_fact_cutoff(
            engine, **cutoff_args, capture_historical_selection=selections.append,
        )
    finally:
        event.remove(engine, "before_cursor_execute", record_coverage_query)
    cutoff_chain_queries = [
        statement for statement in coverage_queries
        if "ORDER BY fact_kind, stock_code, scope_hash, revision_no" in statement
    ]
    assert cutoff_chain_queries
    assert all("WHERE fact_kind='finance'" in query for query in cutoff_chain_queries)
    assert cutoff["status"] == PIT_AVAILABLE, cutoff.get("reason")
    assert cutoff["receipt_root_hash"] == baseline_cutoff["receipt_root_hash"]
    assert cutoff == baseline_cutoff
    assert cutoff["qmt_event_batch"]["batch_id"] == expected_batch_id
    assert {
        receipt["batch_id"]
        for receipt in cutoff["receipts"]
        if receipt["fact_kind"] == "event"
    } == {expected_batch_id}
    assert len(selections) == 1
    if expected_empty_status == PIT_AVAILABLE:
        early_selections = []
        early_cutoff = resolve_common_fact_cutoff(
            engine,
            **{**cutoff_args, "decision_at": decision - timedelta(seconds=2)},
            capture_historical_selection=early_selections.append,
        )
        assert early_cutoff["status"] == PIT_DATA_BLOCKED
        assert early_selections == []

    read_args = {
        "codes": tuple(reversed(catalog.codes)),
        "decision_at": decision,
        "fact_cutoff_at": cutoff["fact_cutoff_at"],
        "start_date": window_start,
        "end_date": target,
        "require_qmt_complete_batch": True,
    }
    baseline = load_event_facts(engine, **read_args)
    coverage_queries.clear()
    event.listen(engine, "before_cursor_execute", record_coverage_query)
    try:
        reused = load_event_facts(
            engine, **read_args, historical_selection=selections[0],
        )
        if expected_empty_status == PIT_AVAILABLE:
            for mismatch in (
                {"decision_at": decision + timedelta(seconds=1)},
                {"fact_cutoff_at": datetime.fromisoformat(
                    cutoff["fact_cutoff_at"],
                ) - timedelta(seconds=1)},
                {"start_date": window_start + timedelta(days=1)},
                {"codes": (catalog.codes[0],)},
                {"codes": ()},
            ):
                blocked = load_event_facts(
                    engine, **{**read_args, **mismatch},
                    historical_selection=selections[0],
                )
                assert blocked.global_status == PIT_DATA_BLOCKED
                assert blocked.facts == {}
                assert blocked.reason_by_code == {
                    code: "PIT_EVENT_VALIDATED_HISTORY_SCOPE_MISMATCH"
                    for code in mismatch.get("codes", catalog.codes)
                }
    finally:
        event.remove(engine, "before_cursor_execute", record_coverage_query)
    assert coverage_queries == []
    assert reused.manifest_hash == baseline.manifest_hash
    assert reused == baseline
    assert reused.status_for("000001") == PIT_AVAILABLE
    assert len(reused.facts["000001"]) == 1
    assert reused.status_for("600519") == expected_empty_status
    assert reused.facts["600519"] == []
    if expected_empty_status == PIT_AVAILABLE:
        assert reused.reason_for("600519") == "PIT_EVENT_AUTHORITATIVE_EMPTY"
        assert reused.coverage_by_code["600519"]["coverage_batch_id"] == (
            expected_batch_id
        )
    else:
        assert "600519" not in reused.coverage_by_code


def test_historical_reconstruction_uses_target_cutoff_and_actual_known_time(
    monkeypatch, tmp_path,
) -> None:
    target = date(2026, 9, 1)
    started = datetime(2026, 9, 3, 13, 0, 0)
    reconstructed = datetime(2026, 9, 3, 13, 0, 20)
    catalog = AnnouncementCatalog(
        batch_id="catalog-historical-20260901",
        manifest_hash="a" * 64,
        member_set_hash="b" * 64,
        codes=("000001", "600519"),
        qmt_by_code={"000001": "000001.SZ", "600519": "600519.SH"},
    )
    master = _master("000001", "600519", "301688")
    client = _Client(
        masters=[master, master],
        rows_by_code={
            "000001": [_row_on_date("000001", 0, target)],
            "600519": [],
        },
    )
    provider = CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0,
        now_fn=lambda: started + timedelta(seconds=10),
    )
    monkeypatch.setattr(
        ProviderBackedAnnouncementAdapter,
        "bind_capture_deadline",
        lambda adapter, **_kwargs: setattr(
            adapter, "_deadline_monotonic", float("inf")
        ),
    )
    truth = {
        "schema": "probiga.qmt-daily-market-consumer-truth.v1",
        "requested_sessions": [target.isoformat()],
        "catalog_batch_id": catalog.batch_id,
        "catalog_manifest_hash": catalog.manifest_hash,
        "catalog_member_set_hash": catalog.member_set_hash,
        "attested_row_count": 1,
    }
    reconciliation = {
        "schema": "probiga.qmt-announcement-catalog-reconciliation.v2",
        "target_trade_date": target.isoformat(),
        "authority_catalog_batch_id": catalog.batch_id,
        "authority_catalog_manifest_hash": catalog.manifest_hash,
        "authority_eligible_count": len(catalog.codes),
        "prior_eligible_count": len(catalog.codes),
        "attested_daily_count": 1,
        "native_no_trade_count": 1,
        "native_no_trade_codes": ["600519"],
        "native_no_trade_codes_sha256": pit_canonical_hash(["600519"]),
        "excluded_from_prior": [],
        "added_to_prior": [],
    }
    authority = _historical_authority_v3(catalog, target)
    authority["qmt_daily_truth"] = truth
    authority["qmt_daily_truth_sha256"] = pit_canonical_hash(truth)
    authority["reconciliation"] = reconciliation
    authority["reconciliation_sha256"] = pit_canonical_hash(reconciliation)
    values = iter((started, reconstructed))
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)

    result = synchronize_historical_cninfo_announcements(
        engine,
        adapter=ProviderBackedAnnouncementAdapter(provider, workers=1),
        checkpoint_root=tmp_path,
        catalog=catalog,
        context=HistoricalReconstructionContext(
            target_trade_date=target,
            source_query_cutoff_at=datetime.combine(
                target, datetime.max.time()
            ),
            reconstruction_started_at=started,
            scheduler_run_uid="1" * 32,
            build_sha="2" * 40,
            authority=authority,
        ),
        now_fn=lambda: next(values, reconstructed + timedelta(seconds=1)),
        batch_size=2,
    )

    assert result["status"] == "COMPLETE"
    assert result["mode"] == "HISTORICAL_RECONSTRUCTION"
    assert result["database_writes"] is True
    result_authority = result["reconstruction_provenance"]["authority"]
    assert result_authority["schema"] == (
        QMT_ANNOUNCEMENT_RECONSTRUCTION_AUTHORITY_V3_SCHEMA
    )
    assert "membership_snapshot" not in result_authority
    assert "membership_snapshot_sha256" not in result_authority
    assert result["fact_cutoff_at"].startswith("2026-09-01T23:59:59")
    assert result["received_at"] == "2026-09-03T13:00:20.000000"
    assert result["coverage_count"] == 2
    assert result["event_count"] == 1
    assert result["empty_stock_count"] == 1
    assert client.requested_stock_identities == [
        "000001,org-000001", "600519,org-600519",
    ]

    class _CatalogProof:
        batch_id = catalog.batch_id
        manifest_hash = catalog.manifest_hash
        member_set_hash = catalog.member_set_hash
        members = (
            {"stock_code": "000001", "qmt_code": "000001.SZ"},
            {"stock_code": "600519", "qmt_code": "600519.SH"},
        )

        @staticmethod
        def eligible_codes(_target: str):
            return list(catalog.codes)

    monkeypatch.setattr(
        "server.common.qmt_stock_catalog.load_stock_catalog",
        lambda *_args, **_kwargs: _CatalogProof(),
    )
    # Exercise both candidate-chain discovery and immutable payload validation
    # across multiple bounded chunks while preserving the same proof result.
    monkeypatch.setattr(
        "server.common.qmt_announcement_pit.VALIDATION_READ_BATCH_SIZE", 1
    )
    with pytest.raises(Exception, match="COMPLETE_BATCH_NOT_FOUND"):
        validate_complete_historical_reconstruction_batch(
            engine,
            codes=catalog.codes,
            decision_at=reconstructed - timedelta(seconds=1),
            window_start=target - timedelta(days=30),
            window_end=target,
            expected_trade_date=target,
        )
    proof = validate_complete_historical_reconstruction_batch(
        engine,
        codes=catalog.codes,
        decision_at=reconstructed + timedelta(seconds=1),
        window_start=target - timedelta(days=30),
        window_end=target,
        expected_trade_date=target,
    )
    assert proof["batch_id"] == result["batch_id"]
    assert proof["reconstruction_sha256"] == result[
        "reconstruction_sha256"
    ]
    import zlib

    def mysql_compress(value):
        raw = value.encode("utf-8")
        frame = len(raw).to_bytes(4, "little") + zlib.compress(raw)
        return frame + b"." if frame.endswith(b" ") else frame

    with engine.connect() as fixture_connection:
        sqlite = fixture_connection.connection.driver_connection
        sqlite.create_function("COMPRESS", 1, mysql_compress)
        sqlite.create_function("OCTET_LENGTH", 1, lambda value: len(value.encode("utf-8")))
    mysql_queries: list[str] = []

    def strip_mysql_hints(_conn, _cursor, statement, parameters, _context, _executemany):
        mysql_queries.append(statement)
        return (
            statement.replace(" FORCE INDEX (PRIMARY)", "")
            .replace(" FORCE INDEX (idx_pit_coverage_decision)", "")
            .replace(" FORCE INDEX (idx_pit_coverage_batch_stock)", "")
            .replace(" FORCE INDEX (idx_pit_coverage_scope_rev_envelope)", ""),
            parameters,
        )

    mysql_selections = []
    event.listen(engine, "before_cursor_execute", strip_mysql_hints, retval=True)
    try:
        with monkeypatch.context() as mysql_reader:
            mysql_reader.setattr(engine.dialect, "name", "mysql")
            compressed_proof = validate_complete_historical_reconstruction_batch(
                engine,
                codes=catalog.codes,
                decision_at=reconstructed + timedelta(seconds=1),
                window_start=target - timedelta(days=30),
                window_end=target,
                expected_trade_date=target,
                capture_historical_selection=mysql_selections.append,
            )
    finally:
        event.remove(engine, "before_cursor_execute", strip_mysql_hints)
    assert compressed_proof == proof
    assert len(mysql_selections) == 1
    assert all(is_head for _, is_head in mysql_selections[0].members.values())
    assert any("FORCE INDEX (idx_pit_coverage_decision)" in sql for sql in mysql_queries)
    assert any("FORCE INDEX (idx_pit_coverage_batch_stock)" in sql for sql in mysql_queries)
    assert any("FORCE INDEX (PRIMARY)" in sql and "COMPRESS(payload_json)" in sql for sql in mysql_queries)
    assert any("FORCE INDEX (idx_pit_coverage_scope_rev_envelope)" in sql for sql in mysql_queries)
    assert not any("ORDER BY stock_code, scope_hash, revision_no" in sql for sql in mysql_queries)

    from server.common import daily_delivery_control
    from tests.test_qmt_announcement_pit import _install_authoritative_calendar
    from tools import sync_qmt_announcement_pit as replay_tool

    window_start = target - timedelta(days=30)
    _install_authoritative_calendar(
        engine, target_date=target.isoformat(), start_date=window_start.isoformat(),
    )
    replay_at = reconstructed + timedelta(minutes=1)
    replay_build = "4" * 40
    replay_run = "3" * 32

    def select_signed_source(_connection, *, trade_date, decision_at, consumer_release_id):
        assert (trade_date, decision_at, consumer_release_id) == (
            target.isoformat(), replay_at, replay_build,
        )
        return daily_delivery_control.FrozenInitialAnnouncement(result, {})

    def forbid_history_rescan(*_args, **_kwargs):
        pytest.fail("exact signed receipt must avoid a historical payload scan")

    with monkeypatch.context() as replay:
        replay.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
        replay.setattr(daily_delivery_control, "select_frozen_initial_announcement_source", select_signed_source)
        replay.setattr(replay_tool, "runtime_contract_build_sha", lambda **kwargs: kwargs["expected_build_sha"])
        replay.setattr(replay_tool, "_load_historical_reconstruction_authority", lambda *_a, **_k: (catalog, {}))
        replay.setattr(replay_tool, "validate_complete_historical_reconstruction_batch", forbid_history_rescan)
        validation = replay_tool.validate_existing_complete_qmt_announcement_batch(
            engine, now=replay_at, expected_trade_date=target.isoformat(),
            validation_run_uid=replay_run, validation_build_sha=replay_build,
        )
        assert validation["mode"] == "HISTORICAL_RECONSTRUCTION_EXISTING"
        assert validation["database_writes"] is False
        assert validation["validation_run_uid"] == replay_run
        assert validation["validation_build_sha"] == replay_build
        for key in ("batch_id", "batch_root_hash", "received_at", "fact_cutoff_at", "reconstruction_provenance"):
            assert validation[key] == result[key]
        assert replay_tool.validate_existing_task_result(
            validation, 0, expected_trade_date=target.isoformat(),
            expected_scheduler_run_uid=replay_run, expected_build_sha=replay_build,
        ) == "complete"

        replay.setattr(
            daily_delivery_control, "select_frozen_initial_announcement_source",
            lambda *_args, **_kwargs: daily_delivery_control.FrozenInitialAnnouncement(
                {**result, "batch_root_hash": "f" * 64}, {},
            ),
        )
        with pytest.raises(QMTAnnouncementBlocked, match="EXISTING_SIGNED_RECONSTRUCTION_DIFFERS"):
            replay_tool.validate_existing_complete_qmt_announcement_batch(
                engine, now=replay_at, expected_trade_date=target.isoformat(),
                validation_run_uid=replay_run, validation_build_sha=replay_build,
            )

    from server.common import qmt_announcement_pit as announcement

    validate_live_batch = announcement.validate_complete_qmt_announcement_batch

    def legacy_empty_qmt(engine, *, source, **kwargs):
        if source == announcement.QMT_ANNOUNCEMENT_SOURCE:
            raise QMTAnnouncementBlocked(
                "QMT_ANNOUNCEMENT_FULL_MARKET_ALL_EMPTY_UNPROVEN",
                "legacy-complete-batch",
            )
        return validate_live_batch(engine, source=source, **kwargs)

    legacy_selections = []
    with monkeypatch.context() as legacy_qmt:
        legacy_qmt.setattr(
            announcement, "validate_complete_qmt_announcement_batch",
            legacy_empty_qmt,
        )
        legacy_proof = announcement.validate_complete_announcement_batch(
            engine,
            codes=catalog.codes,
            decision_at=reconstructed + timedelta(seconds=1),
            window_start=target - timedelta(days=30),
            window_end=target,
            capture_historical_selection=legacy_selections.append,
        )
    assert legacy_proof == proof
    assert legacy_selections == []

    subset_proof = validate_complete_historical_reconstruction_batch(
        engine,
        codes=catalog.codes,
        decision_at=reconstructed + timedelta(seconds=1),
        window_start=target - timedelta(days=20),
        window_end=target,
        expected_trade_date=target,
    )
    assert subset_proof["batch_id"] == result["batch_id"]
    assert subset_proof["window_start"] == (
        target - timedelta(days=30)
    ).isoformat()
    with pytest.raises(QMTAnnouncementBlocked) as uncovered:
        validate_complete_historical_reconstruction_batch(
            engine,
            codes=catalog.codes,
            decision_at=reconstructed + timedelta(seconds=1),
            window_start=target - timedelta(days=31),
            window_end=target,
            expected_trade_date=target,
        )
    assert uncovered.value.reason_code == (
        "QMT_ANNOUNCEMENT_COMPLETE_BATCH_NOT_FOUND"
    )
    # A later live QUERY_CUTOFF revision in the same per-stock chain must not
    # hide the immutable historical batch or trigger another provider run.
    with engine.connect() as connection:
        persisted = connection.execute(text(
            "SELECT stock_code,payload_json FROM st_pit_source_coverage "
            "WHERE batch_id=:batch_id ORDER BY stock_code"
        ), {"batch_id": result["batch_id"]}).mappings().all()
    later_results = {}
    later_receipts = {}
    for persisted_row in persisted:
        payload = json.loads(persisted_row["payload_json"])
        code = str(persisted_row["stock_code"])
        later_results[code] = payload["source_rows"]
        later_receipts[code] = payload["watermark"]["evidence"][
            "provider_receipt"
        ]
    from server.common.qmt_announcement_pit import _publish_batch, build_batch_root
    live_received = reconstructed + timedelta(minutes=1)
    live_window_start = target - timedelta(days=29)
    live_start_time = datetime.combine(
        live_window_start, datetime.min.time(),
    ).strftime("%Y%m%d%H%M%S")
    live_end_time = live_received.strftime("%Y%m%d%H%M%S")
    for receipt in later_receipts.values():
        receipt["requested_start_time"] = live_start_time
        receipt["requested_end_time"] = live_end_time
        receipt["captured_at"] = live_received.isoformat(
            sep=" ", timespec="microseconds"
        )
        receipt["security_master_started_at"] = receipt["captured_at"]
        receipt["security_master_ended_at"] = receipt["captured_at"]
    live_batch_id = "cninfo-ann-20260903T130120-live"
    live_root, live_entries = build_batch_root(
        batch_id=live_batch_id,
        fact_cutoff_at=live_received,
        received_at=live_received,
        window_start=live_window_start,
        window_end=target,
        catalog=catalog,
        results=later_results,
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        provider_receipts=later_receipts,
    )
    _publish_batch(
        engine,
        batch_id=live_batch_id,
        batch_root_hash=live_root,
        entries=live_entries,
        fact_cutoff_at=live_received,
        received_at=live_received,
        window_start=live_window_start,
        window_end=target,
        catalog=catalog,
        results=later_results,
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        fallback_reason=next(iter(ANNOUNCEMENT_FALLBACK_REASON_CODES)),
        provider_receipts=later_receipts,
        now_fn=lambda: live_received,
    )
    reused_selections = []
    reused = validate_complete_historical_reconstruction_batch(
        engine,
        codes=catalog.codes,
        decision_at=live_received + timedelta(seconds=1),
        window_start=target - timedelta(days=30),
        window_end=target,
        expected_trade_date=target,
        capture_historical_selection=reused_selections.append,
    )
    assert reused["batch_id"] == result["batch_id"]
    assert len(reused_selections) == 1
    assert all(not is_head for _, is_head in reused_selections[0].members.values())
    from server.common.historical_announcement_read import validate_dated_announcement_batch
    from server.common import pit_facts

    original_parse = pit_facts._parse_payload
    parsed_batches = []
    def record_payload(row):
        parsed_batches.append(row["batch_id"])
        return original_parse(row)

    progress = []
    selected = []
    with monkeypatch.context() as bounded_reader:
        bounded_reader.setattr(pit_facts, "_parse_payload", record_payload)
        fast = validate_dated_announcement_batch(
            engine, codes=catalog.codes, decision_at=live_received + timedelta(seconds=1),
            window_start=target - timedelta(days=30), window_end=target, expected_trade_date=target,
            capture_historical_selection=selected.append, event_progress=lambda done,total: progress.append((done,total)),
        )
    assert fast == reused
    assert set(parsed_batches) == {result["batch_id"]}
    assert len(parsed_batches) == len(catalog.codes)
    assert progress[-1] == (2,2)
    assert len(selected) == 1 and all(not head for _,head in selected[0].members.values())

    # A deadline after a verified block must not re-read that block on resume.
    from server.common.formal_analysis_store import FormalAnalysisStore
    from server.db.formal_analysis_schema import privileged_migrate_formal_analysis_schema
    privileged_migrate_formal_analysis_schema(engine)
    store = FormalAnalysisStore(engine)
    class CoverageDeadline(BaseException):
        pass
    durable = []
    def interrupt_after_commit(done, total, scope, fresh):
        if fresh:
            durable.append((done,total,scope))
            raise CoverageDeadline()
    options = dict(codes=catalog.codes, decision_at=live_received + timedelta(seconds=1),
        window_start=target-timedelta(days=30), window_end=target, expected_trade_date=target,
        coverage_store=store)
    with monkeypatch.context() as checkpointed:
        import server.common.qmt_announcement_pit as announcement_module
        checkpointed.setattr(announcement_module,'VALIDATION_INVENTORY_CODE_LIMIT',1)
        with pytest.raises(CoverageDeadline):
            validate_dated_announcement_batch(engine,**options,coverage_progress=interrupt_after_commit)
        assert durable[0][:2] == (1,2)
        assert len(store.list_members(durable[0][2],'historical_event_coverage')) == 1
        original_read = announcement_module._read_live_announcement_payload_rows
        read_blocks = []
        def record_read(*args,**kwargs):
            if kwargs['stage'].startswith('signed-historical-payload:'):
                read_blocks.append(kwargs['coverage_ids'])
            return original_read(*args,**kwargs)
        checkpointed.setattr(announcement_module,'_read_live_announcement_payload_rows',record_read)
        resumed = []
        reused_blocks = []
        actual = validate_dated_announcement_batch(engine,**options,
            capture_historical_selection=resumed.append,
            coverage_progress=lambda *values:reused_blocks.append(values))
        assert actual == fast
        assert len(read_blocks) == 1
        assert [values[3] for values in reused_blocks] == [False,True]
        for code in catalog.codes:
            assert pit_facts._json_safe(resumed[0].members[code]) == pit_facts._json_safe(selected[0].members[code])
        read_blocks.clear()
        assert validate_dated_announcement_batch(engine,**options) == fast
        assert not read_blocks

    with engine.begin() as connection:
        connection.execute(text("DROP TRIGGER trg_pit_source_coverage_immutable_bu"))
        connection.execute(text("UPDATE st_pit_source_coverage SET coverage_fingerprint_hash=:hash WHERE batch_id=:batch"),
            {"hash":"f"*64,"batch":live_batch_id})
    ensure_pit_fact_schema(engine)
    # A later observation cannot change the contents of this already-published historical batch.
    assert validate_dated_announcement_batch(
        engine, codes=catalog.codes, decision_at=live_received + timedelta(seconds=1),
        window_start=target - timedelta(days=30), window_end=target, expected_trade_date=target,
    ) == reused
    with engine.begin() as connection:
        connection.execute(text("DROP TRIGGER trg_pit_source_coverage_immutable_bu"))
        for row in connection.execute(text("SELECT coverage_id,scope_hash FROM st_pit_source_coverage WHERE batch_id=:batch"),
                {"batch":live_batch_id}).mappings().all():
            # Restore the genuine fingerprint from the content-addressed publication's original rows below.
            payload = connection.execute(text("SELECT payload_json,supersedes_coverage_id FROM st_pit_source_coverage WHERE coverage_id=:id"),
                {"id":row["coverage_id"]}).mappings().one()
            fingerprint = pit_canonical_hash({"schema":"probiga.pit-source-coverage-fingerprint.v1",
                "scope_hash":row["scope_hash"],"payload":json.loads(payload["payload_json"]),
                "supersedes_coverage_id":payload["supersedes_coverage_id"]})
            connection.execute(text("UPDATE st_pit_source_coverage SET coverage_fingerprint_hash=:hash WHERE coverage_id=:id"),
                {"hash":fingerprint,"id":row["coverage_id"]})
    ensure_pit_fact_schema(engine)

    # A metadata-only chain must remain complete even though old payloads are not reread.
    with engine.begin() as connection:
        connection.execute(text("DROP TRIGGER trg_pit_source_coverage_immutable_bu"))
    with pytest.raises(QMTAnnouncementBlocked, match="SCHEMA"):
        validate_dated_announcement_batch(
            engine, codes=catalog.codes, decision_at=live_received + timedelta(seconds=1),
            window_start=target - timedelta(days=30), window_end=target, expected_trade_date=target,
        )
    ensure_pit_fact_schema(engine)
    with engine.connect() as connection:
        original = connection.execute(text(
            "SELECT coverage_id,payload_json FROM st_pit_source_coverage WHERE batch_id=:batch LIMIT 1"
        ), {"batch":result["batch_id"]}).mappings().one()
    with engine.begin() as connection:
        connection.execute(text("DROP TRIGGER trg_pit_source_coverage_immutable_bu"))
        connection.execute(text("UPDATE st_pit_source_coverage SET payload_json=:payload WHERE coverage_id=:id"),
            {"payload":original["payload_json"]+" ","id":original["coverage_id"]})
    ensure_pit_fact_schema(engine)
    with pytest.raises(ValueError, match="canonical"):
        validate_dated_announcement_batch(
            engine, codes=catalog.codes, decision_at=live_received + timedelta(seconds=1),
            window_start=target - timedelta(days=30), window_end=target, expected_trade_date=target,
        )
    with engine.begin() as connection:
        connection.execute(text("DROP TRIGGER trg_pit_source_coverage_immutable_bu"))
        connection.execute(text("UPDATE st_pit_source_coverage SET payload_json=:payload WHERE coverage_id=:id"),
            {"payload":original["payload_json"],"id":original["coverage_id"]})
    ensure_pit_fact_schema(engine)
    fact_cutoff = datetime.combine(target, datetime.max.time())
    for code in catalog.codes:
        append_source_coverage(
            engine,
            fact_kind="finance",
            stock_code=code,
            window_start="1900-01-01",
            window_end=target,
            known_at=fact_cutoff,
            covered_through_at=fact_cutoff,
            watermark_kind="CAPTURED_AT",
            watermark_evidence={"provider": "test.finance"},
            source_rows=[],
            fact_bindings=[],
            source="test.finance",
            batch_id="finance-20260903-live",
        )
    for decision, expected_empty_status in (
        (reconstructed + timedelta(seconds=1), PIT_AVAILABLE),
        (live_received + timedelta(seconds=1), PIT_NO_ROWS),
    ):
        _assert_historical_selection_reuse(
            engine, catalog=catalog, target=target, decision=decision,
            expected_batch_id=result["batch_id"],
            expected_empty_status=expected_empty_status,
        )

    from tools.sync_qmt_announcement_pit import validate_existing_task_result

    fresh = json.loads(json.dumps(result))
    fresh["validation_run_uid"] = "1" * 32
    fresh["validation_build_sha"] = "2" * 40
    assert validate_existing_task_result(
        fresh,
        0,
        expected_trade_date=target.isoformat(),
        expected_scheduler_run_uid="1" * 32,
        expected_build_sha="2" * 40,
    ) == "complete"
    # A complete market batch can have an announcement for every issuer.
    full_nonempty = {
        **fresh, "empty_stock_count": 0,
        "event_count": max(fresh["event_count"], fresh["stock_count"]),
    }
    assert validate_existing_task_result(
        full_nonempty,
        0,
        expected_trade_date=target.isoformat(),
        expected_scheduler_run_uid="1" * 32,
        expected_build_sha="2" * 40,
    ) == "complete"
    drifted_fresh = json.loads(json.dumps(fresh))
    drifted_provenance = drifted_fresh["reconstruction_provenance"]
    drifted_provenance["scheduler_run_uid"] = "3" * 32
    drifted_core = {
        key: value for key, value in drifted_provenance.items()
        if key != "reconstruction_sha256"
    }
    drifted_provenance["reconstruction_sha256"] = pit_canonical_hash(
        drifted_core
    )
    drifted_fresh["reconstruction_sha256"] = drifted_provenance[
        "reconstruction_sha256"
    ]
    with pytest.raises(ValueError, match="historical recovery result differs"):
        validate_existing_task_result(
            drifted_fresh,
            0,
            expected_trade_date=target.isoformat(),
            expected_scheduler_run_uid="1" * 32,
            expected_build_sha="2" * 40,
        )
    assert validate_task_result(result, 0) == "complete"
    tampered = json.loads(json.dumps(result))
    tampered["reconstruction_provenance"]["provider"] = "other"
    with pytest.raises(ValueError, match="provenance"):
        validate_task_result(tampered, 0)
    nested = json.loads(json.dumps(result))
    nested_authority = nested["reconstruction_provenance"]["authority"]
    nested_authority["qmt_daily_truth"]["attested_row_count"] = 2
    nested_authority["qmt_daily_truth_sha256"] = pit_canonical_hash(
        nested_authority["qmt_daily_truth"]
    )
    nested_core = {
        key: value
        for key, value in nested["reconstruction_provenance"].items()
        if key != "reconstruction_sha256"
    }
    nested["reconstruction_provenance"]["reconstruction_sha256"] = (
        pit_canonical_hash(nested_core)
    )
    nested["reconstruction_sha256"] = nested[
        "reconstruction_provenance"
    ]["reconstruction_sha256"]
    with pytest.raises(ValueError, match="provenance"):
        validate_task_result(nested, 0)
    polluted = json.loads(json.dumps(result))
    polluted_authority = polluted["reconstruction_provenance"]["authority"]
    polluted_authority["membership_snapshot"] = {
        "snapshot_date": target.isoformat(),
        "quality_status": "QMT_VALIDATED",
    }
    polluted_authority["membership_snapshot_sha256"] = pit_canonical_hash(
        polluted_authority["membership_snapshot"]
    )
    polluted_core = {
        key: value
        for key, value in polluted["reconstruction_provenance"].items()
        if key != "reconstruction_sha256"
    }
    polluted["reconstruction_provenance"]["reconstruction_sha256"] = (
        pit_canonical_hash(polluted_core)
    )
    polluted["reconstruction_sha256"] = polluted[
        "reconstruction_provenance"
    ]["reconstruction_sha256"]
    with pytest.raises(ValueError, match="provenance"):
        validate_task_result(polluted, 0)
    mistimed = json.loads(json.dumps(result))
    mistimed_provenance = mistimed["reconstruction_provenance"]
    mistimed_provenance["security_master"]["ended_at"] = (
        "2026-09-03 12:59:59.000000"
    )
    mistimed_core = {
        key: value for key, value in mistimed_provenance.items()
        if key != "reconstruction_sha256"
    }
    mistimed_provenance["reconstruction_sha256"] = pit_canonical_hash(
        mistimed_core
    )
    mistimed["reconstruction_sha256"] = mistimed_provenance[
        "reconstruction_sha256"
    ]
    with pytest.raises(ValueError, match="provenance"):
        validate_task_result(mistimed, 0)

    before = load_event_facts(
        engine,
        codes=catalog.codes,
        decision_at=reconstructed - timedelta(seconds=1),
        fact_cutoff_at=datetime.combine(target, datetime.max.time()),
        start_date=target - timedelta(days=30),
        end_date=target,
        require_qmt_complete_batch=True,
    )
    after = load_event_facts(
        engine,
        codes=catalog.codes,
        decision_at=reconstructed + timedelta(seconds=1),
        fact_cutoff_at=datetime.combine(target, datetime.max.time()),
        start_date=target - timedelta(days=30),
        end_date=target,
        require_qmt_complete_batch=True,
    )
    before_statuses = {
        code: before.status_for(code) for code in catalog.codes
    }
    after_statuses = {
        code: after.status_for(code) for code in catalog.codes
    }
    assert all(
        status not in {"AVAILABLE", "NO_ROWS"}
        for status in before_statuses.values()
    ), before_statuses
    assert all(
        status in {"AVAILABLE", "NO_ROWS"}
        for status in after_statuses.values()
    ), after_statuses

    with engine.connect() as connection:
        rows = connection.execute(text(
            "SELECT watermark_kind,known_at,covered_through_at,payload_json "
            "FROM st_pit_source_coverage WHERE fact_kind='event' "
            "ORDER BY stock_code"
        )).mappings().all()
    assert {row["watermark_kind"] for row in rows} == {
        "HISTORICAL_RECONSTRUCTION", "QUERY_CUTOFF",
    }
    historical_rows = [
        row for row in rows
        if row["watermark_kind"] == "HISTORICAL_RECONSTRUCTION"
    ]
    assert {str(row["known_at"]) for row in historical_rows} == {
        "2026-09-03 13:00:20"
    }
    assert {str(row["covered_through_at"]) for row in historical_rows} == {
        "2026-09-01 23:59:59.999999"
    }
    payload = json.loads(historical_rows[0]["payload_json"])
    provenance = payload["watermark"]["evidence"][
        "reconstruction_provenance"
    ]
    assert provenance["known_at"] == "2026-09-03T13:00:20.000000"
    assert provenance["source_query_cutoff_at"].startswith(
        "2026-09-01T23:59:59"
    )
    assert provenance["automatic_real_order_submission"] is False


def test_cninfo_rejects_provider_row_after_historical_target_cutoff() -> None:
    class _LeakyClient(_Client):
        def post(self, _url: str, *, data: dict) -> _Response:
            code = str(data["stock"]).split(",", 1)[0]
            return _Response({
                "pageNum": int(data["pageNum"]),
                "totalRecordNum": 1,
                "totalpages": 0,
                "hasMore": False,
                "announcements": [
                    _row_on_date(code, 0, date(2026, 9, 2))
                ],
            })

    captured = datetime(2026, 9, 3, 13, 0, 10)
    client = _LeakyClient(
        masters=[_master("000001")], rows_by_code={}
    )
    provider = CninfoMarketAnnouncementProvider(
        client=client,
        minimum_request_interval=0,
        now_fn=lambda: captured,
    )
    provider.bind_capture_deadline(
        remaining_seconds=3600,
    )

    with pytest.raises(AnnouncementProviderError) as exc:
        provider.fetch(
            stock_code="000001",
            qmt_code="000001.SZ",
            requested_start_time="20260802000000",
            requested_end_time="20260901235959",
        )

    assert exc.value.reason_code == "ANNOUNCEMENT_FALLBACK_ROW_INVALID"


@pytest.mark.parametrize("extra_rows", [0, 30])
def test_cninfo_same_date_late_rows_keep_raw_pagination_and_atomic_pit_proof(
    tmp_path, monkeypatch, extra_rows,
) -> None:
    code = "000877"
    cutoff = datetime(2026, 11, 9, 18, 30, 31)
    raw_rows = [
        _row_at(code, index, published_at)
        for index, published_at in enumerate((
            cutoff + timedelta(minutes=10), cutoff + timedelta(milliseconds=1),
            cutoff, cutoff - timedelta(seconds=1), cutoff - timedelta(hours=2),
            cutoff - timedelta(days=1), cutoff - timedelta(days=29),
        ))
    ]
    raw_rows.extend(_row_on_date(code, index, date(2026, 10, 20)) for index in range(extra_rows))
    master = _master(code)
    catalog = AnnouncementCatalog(
        batch_id="cninfo-intraday-catalog", manifest_hash="a" * 64, member_set_hash="b" * 64,
        codes=(code,), qmt_by_code={code: f"{code}.SZ"},
    )
    monkeypatch.setattr("server.common.qmt_announcement_pit._load_catalog", lambda *_: catalog)
    provider = CninfoMarketAnnouncementProvider(
        client=_Client(masters=[master, master], rows_by_code={code: raw_rows}),
        minimum_request_interval=0, now_fn=lambda: cutoff + timedelta(minutes=11),
    )
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)
    result = synchronize_qmt_announcements(
        engine, xtdata=ProviderBackedAnnouncementAdapter(provider), checkpoint_root=tmp_path,
        source=CNINFO_ANNOUNCEMENT_SOURCE, fallback_reason=next(iter(ANNOUNCEMENT_FALLBACK_REASON_CODES)),
        capture_fact_cutoff_at=cutoff, now_fn=lambda: cutoff + timedelta(minutes=12),
    )
    assert result["status"] == "COMPLETE"
    assert result["event_count"] == 5 + extra_rows
    with engine.connect() as connection:
        payload = json.loads(connection.execute(text("SELECT payload_json FROM st_pit_source_coverage")).scalar_one())
        event_ids = connection.execute(text("SELECT event_key FROM st_pit_event_revision")).scalars().all()
    assert set(event_ids) == {f"cninfo:{row['announcementId']}" for row in raw_rows[2:]}
    evidence = payload["watermark"]["evidence"]
    receipt = evidence["provider_receipt"]
    assert receipt["provider_total_record_count"] == 7 + extra_rows
    assert receipt["result_count"] == 5 + extra_rows
    assert receipt["excluded_after_cutoff"] == [
        {
            "source_event_id": row["announcementId"],
            "published_at": published_at.isoformat(sep=" ", timespec="microseconds"),
            "source_row_hash": canonical_hash(row),
        }
        for row, published_at in zip(raw_rows, (cutoff + timedelta(minutes=10), cutoff + timedelta(milliseconds=1)))
    ]
    if extra_rows:
        assert sum(shard["result_count"] for shard in receipt["date_shard_manifest"]) == 7 + extra_rows
    else:
        assert receipt["page_sha256"] == [canonical_hash(raw_rows)]

    def both_accept(candidate):
        return (
            _fallback_receipt_valid(
                candidate, source=CNINFO_ANNOUNCEMENT_SOURCE, stock_code=code, qmt_code=f"{code}.SZ",
                requested_start_time="20261010000000", requested_end_time="20261109183031",
                result_count=5 + extra_rows, catalog_codes=(code,),
            ),
            _fallback_event_receipt_valid(
                {**evidence, "provider_receipt": candidate, "provider_receipt_hash": pit_canonical_hash(candidate)},
                source=CNINFO_ANNOUNCEMENT_SOURCE, stock_code=code, result_count=5 + extra_rows,
            ),
        )

    assert both_accept(receipt) == (True, True)
    altered = deepcopy(receipt)
    altered["excluded_after_cutoff"][0]["source_row_hash"] = "0" * 64
    assert both_accept(altered) == (False, False)
    if not extra_rows:
        altered = deepcopy(receipt)
        altered["excluded_after_cutoff"][0]["published_at"] = cutoff.isoformat(sep=" ", timespec="microseconds")
        altered["pagination_sha256"] = canonical_hash({
            "pagination_mode": altered["pagination_mode"],
            "total_record_count": altered["provider_total_record_count"],
            "reported_totalpages": altered["provider_reported_totalpages"],
            "page_count": altered["page_count"],
            "page_sha256": altered["page_sha256"],
            "last_page_has_more": altered["last_page_has_more"],
            "first_page_sha256": altered["first_page_anchor_sha256"],
            "last_page_sha256": altered["last_page_anchor_sha256"],
            "first_page_recheck_sha256": altered["first_page_recheck_sha256"],
            "excluded_after_cutoff": altered["excluded_after_cutoff"],
        })
        assert both_accept(altered) == (False, False)
    for excluded in ([], receipt["excluded_after_cutoff"][:1], [receipt["excluded_after_cutoff"][0]] * 2):
        assert both_accept({**receipt, "excluded_after_cutoff": excluded}) == (False, False)
    engine.dispose()


@pytest.mark.parametrize("damage, reason", [
    ("wrong_stock", "ANNOUNCEMENT_FALLBACK_ROW_INVALID"),
    ("missing_title", "ANNOUNCEMENT_FALLBACK_ROW_INVALID"),
    ("duplicate", "ANNOUNCEMENT_FALLBACK_PAGINATION_CHANGED"),
])
def test_cninfo_same_date_cutoff_does_not_hide_bad_source_rows(damage, reason) -> None:
    code = "000877"
    cutoff = datetime(2026, 11, 9, 18, 30, 31)
    late = _row_at(code, 0, cutoff + timedelta(hours=2))
    if damage == "wrong_stock":
        late["secCode"] = "000001"
    if damage == "missing_title":
        late["announcementTitle"] = ""
    raw_rows = [late]
    if damage == "duplicate":
        raw_rows.append(_row_at(code, 0, cutoff))
    provider = _provider(_Client(masters=[_master(code)], rows_by_code={code: raw_rows}))
    with pytest.raises(AnnouncementProviderError, match=reason):
        provider.fetch(
            stock_code=code, qmt_code=f"{code}.SZ",
            requested_start_time="20261010000000", requested_end_time="20261109183031",
        )


@pytest.mark.parametrize("retry_scope", ["same", "changed", "legacy-same", "legacy-changed", "legacy-tampered"])
def test_cninfo_failed_stock_resumes_only_matching_directory(
    monkeypatch, tmp_path, retry_scope,
) -> None:
    cutoff = datetime(2026, 8, 29, 9, 0)
    master = _master("000001", "600519")
    catalog = AnnouncementCatalog(
        batch_id="catalog-cninfo-resume",
        manifest_hash="c" * 64,
        member_set_hash="d" * 64,
        codes=("000001", "600519"),
        qmt_by_code={"000001": "000001.SZ", "600519": "600519.SH"},
    )
    monkeypatch.setattr(
        "server.common.qmt_announcement_pit._load_catalog",
        lambda _engine, _cutoff: catalog,
    )
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)
    fallback_reason = "QMT_ANNOUNCEMENT_TERMINAL_DEPENDENCY_UNAVAILABLE"
    first_client = _Client(
        masters=[master], rows_by_code={"000001": [_row("000001", 0)]}
    )
    first_provider = _FailOnCodeProvider(
        client=first_client,
        fail_code="600519",
        minimum_request_interval=0,
        now_fn=lambda: cutoff + timedelta(seconds=1),
    )
    first = synchronize_qmt_announcements(
        engine,
        xtdata=ProviderBackedAnnouncementAdapter(first_provider, workers=1),
        checkpoint_root=tmp_path,
        now_fn=lambda: cutoff + timedelta(seconds=2),
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        fallback_reason=fallback_reason,
        capture_fact_cutoff_at=cutoff,
        resume=True,
        batch_size=100,
    )

    assert first["status"] == "DATA_BLOCKED"
    assert first["reason_code"] == "ANNOUNCEMENT_FALLBACK_SOURCE_RATE_LIMITED"
    assert first_client.requested_stock_identities == ["000001,org-000001"]
    staged = list(tmp_path.glob("cninfo-ann-*/results/*.json"))
    assert [path.stem for path in staged] == ["000001"]
    checkpoint_root = tmp_path
    staged_path = staged[0]
    first_batch_id = first["batch_id"]
    if retry_scope.startswith("legacy-"):
        # Reproduce the exact pre-directory manifest and batch identifier.
        checkpoint_root = tmp_path / "legacy-root"
        manifest = json.loads((staged_path.parents[1] / "manifest.json").read_bytes())
        seed = {
            "schema": "probiga.qmt-announcement-batch-id.v2",
            **{field: manifest[field] for field in (
                "source", "primary_source", "fallback_reason", "fact_cutoff_at",
                "coverage_target_date", "window_end", "catalog_batch_id", "catalog_member_set_hash",
            )},
            "window_start": manifest["coverage_window_start"],
            "capture_window_start": manifest["window_start"],
        }
        first_batch_id = f"cninfo-ann-{cutoff:%Y%m%dT%H%M%S}-{canonical_hash(seed)[:16]}"
        legacy = AnnouncementCheckpoint.open(
            checkpoint_root, batch_id=first_batch_id, fact_cutoff_at=cutoff,
            window_start=date.fromisoformat(manifest["window_start"]),
            window_end=cutoff.date(), catalog=catalog, resume=True,
            source=CNINFO_ANNOUNCEMENT_SOURCE, fallback_reason=fallback_reason,
        )
        result = json.loads(staged_path.read_bytes())
        legacy.save("000001", result["events"], provider_receipt=result["provider_receipt"])
        staged_path = legacy.root / "results" / "000001.json"
        if retry_scope == "legacy-tampered":
            staged_path.write_text(staged_path.read_text(encoding="utf-8").replace('org-000001', 'bad-org'), encoding="utf-8")
    first_checkpoint = staged_path.parents[1]
    preserved = {path: path.read_bytes() for path in first_checkpoint.rglob("*.json")}
    unrelated = tmp_path / "zz-unrelated-checkpoint"
    unrelated.mkdir()
    (unrelated / "manifest.json").write_text(
        '{"schema":"unrelated"}', encoding="utf-8"
    )

    changed = retry_scope.endswith("changed")
    second_master = _master("000001", "000002", "600519") if changed else master
    second_client = _Client(masters=[second_master, second_master], rows_by_code={"600519": []})
    second_provider = CninfoMarketAnnouncementProvider(
        client=second_client,
        minimum_request_interval=0,
        now_fn=lambda: cutoff + timedelta(seconds=3),
    )
    retry = dict(
        xtdata=ProviderBackedAnnouncementAdapter(second_provider, workers=1),
        checkpoint_root=checkpoint_root,
        now_fn=lambda: cutoff + timedelta(seconds=4),
        source=CNINFO_ANNOUNCEMENT_SOURCE,
        fallback_reason=fallback_reason,
        capture_fact_cutoff_at=cutoff if changed else cutoff + timedelta(seconds=2),
        resume=True,
        batch_size=100,
    )
    if retry_scope == "legacy-tampered":
        with pytest.raises(QMTAnnouncementBlocked, match="CHECKPOINT_RESULT_MIXED_OR_TAMPERED"):
            synchronize_qmt_announcements(engine, **retry)
        assert second_client.requested_stock_identities == []
        return
    second = synchronize_qmt_announcements(engine, **retry)

    assert second["status"] == "COMPLETE"
    assert second["fact_cutoff_at"] == cutoff.isoformat(
        timespec="microseconds"
    )
    assert second["coverage_count"] == 2
    assert second_client.get_count == 2  # start and final anchors, no extra fetch
    assert second_client.requested_stock_identities == (
        ["000001,org-000001", "600519,org-600519"] if changed else ["600519,org-600519"]
    )
    assert (second["batch_id"] != first_batch_id) is changed
    assert all(path.read_bytes() == raw for path, raw in preserved.items())
    assert (first_checkpoint / "complete.json").exists() is not changed
    assert (checkpoint_root / second["batch_id"] / "complete.json").exists()
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM st_pit_source_coverage")).scalar_one() == 2


@pytest.mark.parametrize("deadline_expires", [False, True])
@pytest.mark.parametrize("retry_scope", ["same", "changed", "tampered"])
def test_historical_reconstruction_retry_resumes_same_sealed_checkpoint(
    tmp_path, monkeypatch, deadline_expires, retry_scope,
) -> None:
    from server.common import qmt_announcement_pit as announcement
    from server.common.qmt_datadir_progress import MinuteImportProgress

    target = date(2026, 9, 1)
    first_started = datetime.now(announcement.SHANGHAI).replace(tzinfo=None, microsecond=0)
    second_started = first_started + timedelta(minutes=1)
    catalog = AnnouncementCatalog(
        batch_id="catalog-historical-resume",
        manifest_hash="a" * 64,
        member_set_hash="b" * 64,
        codes=("000001", "600519"),
        qmt_by_code={"000001": "000001.SZ", "600519": "600519.SH"},
    )
    authority = _historical_authority(catalog, target)
    authority["qmt_daily_truth"].update(decision_known_at=first_started.isoformat(), manifest_hash="d" * 64)
    authority["qmt_daily_truth_sha256"] = pit_canonical_hash(authority["qmt_daily_truth"])
    master = _master("000001", "000002", "600519")
    first_client = _Client(
        masters=[master],
        rows_by_code={"000001": [_row_on_date("000001", 0, target)]},
    )
    first_provider = _FailOnCodeProvider(
        client=first_client,
        fail_code="600519",
        minimum_request_interval=0,
        now_fn=lambda: first_started + timedelta(seconds=10),
    )
    clock = [0.0]
    monkeypatch.setattr(announcement, "monotonic", lambda: clock[0])
    if deadline_expires:
        original_fetch = first_provider.fetch

        def finish_one_after_budget(**kwargs):
            response = original_fetch(**kwargs)
            clock[0] = announcement.HISTORICAL_RECONSTRUCTION_BUDGET.total_seconds()
            return response

        monkeypatch.setattr(first_provider, "fetch", finish_one_after_budget)
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path / "jobs"))
    progress = MinuteImportProgress(run_id="1" * 32, total_units=2, operation="historical_reconstruction",
                                    days=[target], dataset="qmt_announcement_pit", checkpoint={})
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)
    with pytest.raises(QMTAnnouncementBlocked) as exc:
        synchronize_historical_cninfo_announcements(
            engine,
            adapter=ProviderBackedAnnouncementAdapter(first_provider, workers=1),
            checkpoint_root=tmp_path,
            catalog=catalog,
            context=HistoricalReconstructionContext(
                target_trade_date=target,
                source_query_cutoff_at=datetime.combine(target, datetime.max.time()),
                reconstruction_started_at=first_started,
                scheduler_run_uid="1" * 32,
                build_sha="2" * 40,
                authority=authority,
            ),
            now_fn=lambda: first_started,
            batch_size=2,
            progress=progress,
        )
    assert exc.value.reason_code == (announcement.HISTORICAL_CAPTURE_DEADLINE if deadline_expires
                                     else "ANNOUNCEMENT_FALLBACK_SOURCE_RATE_LIMITED")
    assert first_client.requested_stock_identities == ["000001,org-000001"]
    events = [json.loads(line) for line in progress.path.read_text(encoding="utf-8").splitlines()]
    assert events[-1]["status"] == "FAILED"
    assert events[-1]["completed_units"] == 1
    assert events[-1]["checkpoint"]["target_date"] == target.isoformat()
    first_checkpoint = tmp_path / events[-1]["checkpoint"]["checkpoint_id"]
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM st_pit_source_coverage")).scalar_one() == 0

    if retry_scope == "tampered":
        path = first_checkpoint / "results" / "000001.json"
        staged = json.loads(path.read_text(encoding="utf-8"))
        staged.pop("payload_hash")
        staged["provider_receipt"]["requested_end_time"] = "20260831235959"
        path.write_text(json.dumps({**staged, "payload_hash": announcement.canonical_hash(staged)}), encoding="utf-8")
    second_catalog = catalog
    if retry_scope == "changed":
        second_catalog = AnnouncementCatalog(
            batch_id=catalog.batch_id, manifest_hash=catalog.manifest_hash, member_set_hash=catalog.member_set_hash,
            codes=("000002", "600519"), qmt_by_code={"000002": "000002.SZ", "600519": "600519.SH"},
        )
    second_authority = _historical_authority(second_catalog, target)
    second_authority["qmt_daily_truth"].update(decision_known_at=second_started.isoformat(), manifest_hash="e" * 64)
    second_authority["qmt_daily_truth_sha256"] = pit_canonical_hash(second_authority["qmt_daily_truth"])
    second_client = _Client(
        masters=[master, master],
        rows_by_code={"000002": [], "600519": []},
    )
    second_provider = CninfoMarketAnnouncementProvider(
        client=second_client,
        minimum_request_interval=0,
        now_fn=lambda: second_started + timedelta(seconds=10),
    )
    clock[0] = 0.0
    options = dict(
        adapter=ProviderBackedAnnouncementAdapter(second_provider, workers=1),
        checkpoint_root=tmp_path,
        catalog=second_catalog,
        context=HistoricalReconstructionContext(
            target_trade_date=target,
            source_query_cutoff_at=datetime.combine(target, datetime.max.time()),
            reconstruction_started_at=second_started,
            scheduler_run_uid="3" * 32,
            build_sha="4" * 40,
            authority=second_authority,
        ),
        now_fn=lambda: second_started + timedelta(seconds=20),
        batch_size=2,
    )
    if retry_scope == "tampered":
        with pytest.raises(QMTAnnouncementBlocked, match="RECONSTRUCTION_STAGED_RECEIPT_INVALID"):
            synchronize_historical_cninfo_announcements(engine, **options)
        assert second_client.requested_stock_identities == []
        with engine.connect() as connection:
            assert connection.execute(text("SELECT COUNT(*) FROM st_pit_source_coverage")).scalar_one() == 0
        return
    result = synchronize_historical_cninfo_announcements(engine, **options)
    assert result["status"] == "COMPLETE"
    provenance = result["reconstruction_provenance"]
    assert provenance["scheduler_run_uid"] == "3" * 32
    assert provenance["build_sha"] == "4" * 40
    assert provenance["authority"] == second_authority
    changed = retry_scope == "changed"
    earliest = second_started if changed else first_started + timedelta(seconds=10)
    assert provenance["reconstruction_started_at"] == earliest.isoformat(timespec="microseconds")
    assert second_client.requested_stock_identities == (["000002,org-000002", "600519,org-600519"]
                                                       if changed else ["600519,org-600519"])
    checkpoints = list(tmp_path.glob("cninfo-ann-reconstruction-scope-*"))
    assert len(checkpoints) == (2 if changed else 1)
    finished = next(path for path in checkpoints if (path / "complete.json").exists())
    assert (finished == first_checkpoint) is not changed
    manifest = json.loads((finished / "manifest.json").read_text(encoding="utf-8"))
    assert provenance["source_query_scope_sha256"] == manifest["source_query_scope_sha256"]
    complete = json.loads((finished / "complete.json").read_text(encoding="utf-8"))
    assert complete["batch_id"] == finished.name
    assert complete["publication_batch_id"] == result["batch_id"] != finished.name


def test_historical_reconstruction_writes_all_events_before_coverages_and_has_4h_budget(
    tmp_path, monkeypatch
):
    from sqlalchemy import event
    import server.common.qmt_announcement_pit as announcement

    assert announcement.HISTORICAL_RECONSTRUCTION_BUDGET == timedelta(hours=4)
    target = date(2026, 9, 10)
    started = datetime.now(announcement.SHANGHAI).replace(tzinfo=None, microsecond=0)
    codes = tuple(f"{i:06d}" for i in range(1, 5))
    catalog = AnnouncementCatalog(
        batch_id="catalog-phase-order",
        manifest_hash="a" * 64,
        member_set_hash="b" * 64,
        codes=codes,
        qmt_by_code={code: f"{code}.SZ" for code in codes},
    )
    authority = _historical_authority(catalog, target)
    authority["qmt_daily_truth"].update(decision_known_at=started.isoformat(), manifest_hash="d" * 64)
    authority["qmt_daily_truth_sha256"] = pit_canonical_hash(authority["qmt_daily_truth"])
    client = _Client(
        masters=[_master(*codes)],
        rows_by_code={code: [_row_on_date(code, 0, target)] for code in codes},
    )
    provider = CninfoMarketAnnouncementProvider(
        client=client, minimum_request_interval=0,
        now_fn=lambda: started + timedelta(seconds=5),
    )
    monkeypatch.setattr(announcement, "DEFAULT_BATCH_SIZE", 2)
    monkeypatch.setenv("PROBIGA_JOB_LOG_ROOT", str(tmp_path / "jobs"))
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)

    write_tables: list[str] = []

    @event.listens_for(engine, "before_cursor_execute")
    def _record(_conn, _cursor, statement, _params, _ctx, _many):
        sql = str(statement)
        if "INSERT INTO st_pit_event_revision" in sql:
            write_tables.append("event")
        elif "INSERT INTO st_pit_source_coverage" in sql:
            write_tables.append("coverage")

    result = synchronize_historical_cninfo_announcements(
        engine,
        adapter=ProviderBackedAnnouncementAdapter(provider, workers=1),
        checkpoint_root=tmp_path,
        catalog=catalog,
        context=HistoricalReconstructionContext(
            target_trade_date=target,
            source_query_cutoff_at=datetime.combine(target, datetime.max.time()),
            reconstruction_started_at=started,
            scheduler_run_uid="5" * 32,
            build_sha="6" * 40,
            authority=authority,
        ),
        now_fn=lambda: started + timedelta(seconds=10),
        batch_size=2,
    )
    assert result["status"] == "COMPLETE"
    assert result["event_count"] == len(codes)
    assert result["coverage_count"] == len(codes)
    assert "event" in write_tables and "coverage" in write_tables
    # All event batches must finish before the first coverage write starts.
    assert max(i for i, t in enumerate(write_tables) if t == "event") < min(
        i for i, t in enumerate(write_tables) if t == "coverage"
    )


def test_validate_complete_historical_reconstruction_batch_uses_covering_indexes_and_bounded_pk_reads(
    tmp_path, monkeypatch
):
    import zlib
    from sqlalchemy import event

    target = date(2026, 9, 10)
    started = datetime(2026, 9, 11, 9, 0, 0)
    reconstructed = datetime(2026, 9, 11, 9, 0, 20)
    codes = ("000001", "600519")
    catalog = AnnouncementCatalog(
        batch_id="catalog-covering-val",
        manifest_hash="a" * 64,
        member_set_hash="b" * 64,
        codes=codes,
        qmt_by_code={"000001": "000001.SZ", "600519": "600519.SH"},
    )
    authority = _historical_authority_v3(catalog, target)
    client = _Client(
        masters=[_master(*codes)],
        rows_by_code={"000001": [_row_on_date("000001", 0, target)], "600519": []},
    )
    provider = CninfoMarketAnnouncementProvider(
        client=client, minimum_request_interval=0,
        now_fn=lambda: started + timedelta(seconds=5),
    )
    monkeypatch.setattr(
        ProviderBackedAnnouncementAdapter, "bind_capture_deadline",
        lambda adapter, **_kwargs: setattr(adapter, "_deadline_monotonic", float("inf")),
    )
    values = iter((started, reconstructed))
    engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(engine)
    result = synchronize_historical_cninfo_announcements(
        engine,
        adapter=ProviderBackedAnnouncementAdapter(provider, workers=1),
        checkpoint_root=tmp_path,
        catalog=catalog,
        context=HistoricalReconstructionContext(
            target_trade_date=target,
            source_query_cutoff_at=datetime.combine(target, datetime.max.time()),
            reconstruction_started_at=started,
            scheduler_run_uid="1" * 32,
            build_sha="2" * 40,
            authority=authority,
        ),
        now_fn=lambda: next(values, reconstructed + timedelta(seconds=1)),
        batch_size=2,
    )
    assert result["status"] == "COMPLETE"

    class _CatalogProof:
        batch_id = catalog.batch_id
        manifest_hash = catalog.manifest_hash
        member_set_hash = catalog.member_set_hash
        members = (
            {"stock_code": "000001", "qmt_code": "000001.SZ"},
            {"stock_code": "600519", "qmt_code": "600519.SH"},
        )

        @staticmethod
        def eligible_codes(_target: str):
            return list(catalog.codes)

    monkeypatch.setattr(
        "server.common.qmt_stock_catalog.load_stock_catalog",
        lambda *_args, **_kwargs: _CatalogProof(),
    )

    def mysql_compress(value):
        raw = value.encode("utf-8")
        frame = len(raw).to_bytes(4, "little") + zlib.compress(raw)
        return frame + b"." if frame.endswith(b" ") else frame

    with engine.connect() as fixture_connection:
        sqlite = fixture_connection.connection.driver_connection
        sqlite.create_function("COMPRESS", 1, mysql_compress)
        sqlite.create_function("OCTET_LENGTH", 1, lambda value: len(value.encode("utf-8")))

    sql_log: list[str] = []

    def strip_mysql_hints(_conn, _cursor, statement, parameters, _context, _executemany):
        sql_log.append(statement)
        return (
            statement.replace(" FORCE INDEX (PRIMARY)", "")
            .replace(" FORCE INDEX (idx_pit_coverage_decision)", "")
            .replace(" FORCE INDEX (idx_pit_coverage_batch_stock)", "")
            .replace(" FORCE INDEX (idx_pit_coverage_scope_rev_envelope)", ""),
            parameters,
        )

    selections = []
    event.listen(engine, "before_cursor_execute", strip_mysql_hints, retval=True)
    try:
        with monkeypatch.context() as mysql_ctx:
            mysql_ctx.setattr(engine.dialect, "name", "mysql")
            proof = validate_complete_historical_reconstruction_batch(
                engine,
                codes=catalog.codes,
                decision_at=reconstructed + timedelta(seconds=1),
                window_start=target - timedelta(days=30),
                window_end=target,
                expected_trade_date=target,
                capture_historical_selection=selections.append,
            )
    finally:
        event.remove(engine, "before_cursor_execute", strip_mysql_hints)

    assert proof["batch_id"] == result["batch_id"]
    assert proof["batch_root_hash"] == result["batch_root_hash"]
    assert proof["coverage_count"] == 2
    assert proof["event_count"] == 1
    assert proof["empty_stock_count"] == 1
    assert len(selections) == 1
    assert all(is_head for _, is_head in selections[0].members.values())
    assert any("FORCE INDEX (idx_pit_coverage_decision)" in sql for sql in sql_log)
    assert any("FORCE INDEX (idx_pit_coverage_batch_stock)" in sql for sql in sql_log)
    assert any("FORCE INDEX (PRIMARY)" in sql and "COMPRESS(payload_json)" in sql for sql in sql_log)
    assert any("FORCE INDEX (idx_pit_coverage_scope_rev_envelope)" in sql for sql in sql_log)
    assert not any("ORDER BY stock_code, scope_hash, revision_no" in sql for sql in sql_log)
