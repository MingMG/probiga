"""Replayable official evidence for a historical session with no daily bar."""
from __future__ import annotations

from datetime import date, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import requests

from server.common.finance_nonfiling_evidence import extract_document_text
from server.common.official_listing_evidence import (
    BASE, MAX_DOCUMENT_BYTES, _fetch, _remaining,
)

SCHEMA = "probiga.official-historical-daily-evidence.v1"
DAILY_SUSPENSION_SCHEMA = "probiga.official-daily-suspension.v1"
DAILY_SUSPENSION_KIND = "OFFICIAL_DAILY_SUSPENSION"
CHINA = ZoneInfo("Asia/Shanghai")
_CODE = re.compile(r"(?:证券|股票)代码[:：]([0-9]{6})(?![0-9])")
_URL = re.compile(r"/finalpage/(\d{4}-\d{2}-\d{2})/\d+\.PDF", re.I)
_HASH = re.compile(r"[0-9a-f]{64}")
_DAY = r"(\d{4})年(\d{1,2})月(\d{1,2})日"
_WEEKDAY = r"(?:[（(](?:星期|周)[一二三四五六日天][）)])?"
_SUSPEND = re.compile(r"(?:自|于)" + _DAY + _WEEKDAY + r"(?:开市(?:时)?)?(?:起(?:开始)?|开始)停牌")
_RESUME = re.compile(r"(?:将于|自|于)" + _DAY + _WEEKDAY + r"(?:上午)?(?:开市(?:时)?)?起?(?:开始)?复牌")
_MERGER_HALT = re.compile(r"公司A股股票将?自" + _DAY
    + r"(?:[（(][^）)]{1,80}[）)])?开市起连续停牌[，,][^。；;]{0,50}不再交易")
_VOLUNTARY_DELIST_HALT = re.compile(
    r"公司股票(?:[（(][^）)]{1,100}[）)])?将?自" + _DAY + _WEEKDAY
    + r"开市(?:时)?起(?:开始)?停牌[，,]直至(?:深交所|深圳证券交易所)"
    + r"[^。；;]{1,80}对公司股票予以摘牌"
)
_REGULATORY_DELIST_HALT = re.compile(
    r"公司股票(?:[（(][^）)]{1,100}[）)])?自" + _DAY + _WEEKDAY
    + r"(?:开市(?:时)?)?起继续(?:实施)?停牌"
)
_DELISTING_BOARD_RESUME = re.compile(
    r"公司股票于" + _DAY + _WEEKDAY + r"(?:开市(?:时)?)?起?复牌并进入退市整理期"
)
_FULL_DAY_SUSPEND = re.compile(
    r"(?:本公司|公司)(?:A股)?股票(?:将)?(?:于|自)" + _DAY + _WEEKDAY
    + r"(?:开市(?:时)?起)?(?:全天停牌|停牌全天|停牌(?:一天|1天|一日|一个交易日|1个交易日)(?![半0-9]))"
)
_SAME_DAY_RESUME = re.compile(r"(?:将于|自|于)" + _DAY + _WEEKDAY + r"(?:开市)?(?:起)?(?:复牌|恢复交易)")
_DELIST = re.compile(r"(?:摘牌日期[:：]|终止上市暨摘牌日(?:期)?(?:为|[:：]))" + _DAY)
_DELIST_ON_DAY = re.compile(r"(?:公司)?股票(?:将)?于" + _DAY + r"终止上市暨摘牌")
_SERIES = re.compile(r"于(\d{4}年\d{1,2}月\d{1,2}日(?:、(?:\d{4}年)?\d{1,2}月\d{1,2}日){1,15})连续停牌")
_RECEIVED = re.compile(r"于" + _DAY + r"收到(?:了)?上海证券交易所[^。]{1,180}终止上市[^。]{0,20}事先告知书")


def _document_date(url: str) -> date:
    if not isinstance(url, str):
        raise ValueError("historical daily evidence source URL differs")
    parsed = urlparse(url)
    match = _URL.fullmatch(parsed.path)
    if parsed.scheme != "https" or parsed.netloc != "static.cninfo.com.cn" or parsed.query or parsed.fragment or not match:
        raise ValueError("historical daily evidence source URL differs")
    return date.fromisoformat(match.group(1))


def _dates(pattern, text: str) -> set[date]:
    return {date(*(int(part) for part in match.groups())) for match in pattern.finditer(text)
            if not re.search(r"预计|如果|假如|拟于|若|可能", text[max(0, match.start() - 12):match.start() + 1])}


def _explicit_sessions(text: str) -> set[date]:
    result = set()
    for match in _SERIES.finditer(text):
        year = int(match[1][:4])
        for y, m, d in re.findall(r"(?:(\d{4})年)?(\d{1,2})月(\d{1,2})日", match[1]):
            year = int(y) if y else year
            result.add(date(year, int(m), int(d)))
    return result


def _paired_delisting_halt(texts: list[tuple[date, str]], target: date, resumes: set[date]) -> bool:
    # These dedicated notices give the start and the realized end of the same
    # issuer's suspension. Each endpoint must be stated on its effective date.
    voluntary_starts: set[date] = set()
    voluntary_ends: set[date] = set()
    regulatory_starts: set[date] = set()
    regulatory_ends: set[date] = set()
    notice_types = (
        ("终止上市事项的停牌公告", "", _VOLUNTARY_DELIST_HALT, voluntary_starts),
        ("股票终止上市暨摘牌的公告", "同意公司股票主动终止上市", _DELIST, voluntary_ends),
        ("股票将被终止上市暨继续停牌的风险提示公告", "规范类退市", _REGULATORY_DELIST_HALT, regulatory_starts),
        ("股票进入退市整理期交易首日的风险提示公告", "", _DELISTING_BOARD_RESUME, regulatory_ends),
    )
    for published, body in texts:
        headline = body[:400]
        for title, context, pattern, endpoint_dates in notice_types:
            if title in headline and context in body:
                effective_dates = _dates(pattern, body)
                if effective_dates and effective_dates != {published}:
                    raise ValueError("official paired suspension interval is ambiguous")
                endpoint_dates.update(effective_dates)

    intervals = []
    for starts, ends in ((voluntary_starts, voluntary_ends), (regulatory_starts, regulatory_ends)):
        if starts and ends:
            if len(starts) != 1 or len(ends) != 1 or min(starts) >= min(ends):
                raise ValueError("official paired suspension interval is ambiguous")
            intervals.append((min(starts), min(ends)))
    if len(intervals) > 1:
        raise ValueError("official paired suspension interval is ambiguous")
    if not intervals:
        return False
    start, end = intervals[0]
    if start <= target < end and any(start <= resume < end for resume in resumes):
        raise ValueError("official paired suspension interval is contradicted by a resumption")
    return start <= target < end


def _classification(texts: list[tuple[date, str]], target: date) -> str:
    all_resumes = {resume for _, body in texts
               for resume in _dates(_RESUME, body) | _dates(_DELISTING_BOARD_RESUME, body)}
    # Explicit resumed sessions always invalidate any competing no-trade inference.
    if target in all_resumes:
        raise ValueError("official evidence shows trading resumed on target session")
    paired_delisting_halt = _paired_delisting_halt(texts, target, all_resumes)
    if any(
        target in (_dates(_DELIST, body) | _dates(_DELIST_ON_DAY, body))
        and ("股票终止上市暨摘牌" in body or "终止上市暨摘牌" in body)
        for _, body in texts
    ):
        return "DELISTED"
    if paired_delisting_halt:
        return "NO_TRADE"
    for published, body in texts:
        if target in _dates(_FULL_DAY_SUSPEND, body):
            return "NO_TRADE"
        if ("股票连续停牌直至终止上市、实施换股吸收合并" in body[:400]
                and any(start <= target and not any(start <= resume <= target for resume in all_resumes)
                        for start in _dates(_MERGER_HALT, body))):
            return "NO_TRADE"
        starts = _dates(_SUSPEND, body)
        resumes = _dates(_RESUME, body)
        if target in _explicit_sessions(body):
            return "NO_TRADE"
        if (len(starts) == len(resumes) == 1 and min(starts) <= target < min(resumes)
                and ("股票停牌" in body or "停牌期间" in body)):
            return "NO_TRADE"
        # A later issuer filing may reaffirm a start date and the still-active
        # mandatory suspension. An earlier open-ended notice cannot do so.
        if (len(starts) == 1 and min(starts) <= target <= published and not resumes
                and "交易类强制退市" in body
                and ("终止上市事先告知书" in body or "不进入退市整理期" in body)):
            return "NO_TRADE"
    # Two dedicated same-issuer notices may bind one interval even when the
    # resumption notice does not repeat the original suspension date.
    starts = {start for published, body in texts
              if "停牌公告" in body or "股票停牌暨可能被终止上市的风险提示公告" in body[:400]
              for start in _dates(_SUSPEND, body) if published <= start <= published + timedelta(days=7)}
    resumes = {resume for published, body in texts if "复牌" in body and published >= target
               for resume in _dates(_RESUME, body)}
    if len(starts) == len(resumes) == 1 and min(starts) <= target < min(resumes):
        return "NO_TRADE"
    # The SSE regulatory letter explicitly makes review wait for the hearing
    # filing period in its separate advance notice. Five calendar days are a
    # conservative lower bound for the five exchange sessions in that notice.
    hearing = {received for _, body in texts
               if "收到本通知后5个交易日内" in body and "书面听证申请" in body
               for received in _dates(_RECEIVED, body)}
    if len(hearing) == 1:
        until = min(hearing) + timedelta(days=5)
        if any("监管工作函" in body and "有关期限届满或者听证程序结束后" in body
               and "作出相应的终止上市决定" in body
               and any(start <= target <= until for start in _dates(_SUSPEND, body))
               for _, body in texts):
            return "NO_TRADE"
    raise ValueError("official no-bar lifecycle is unproven for target session")


def _validated_documents(documents: list[dict], *, stock_code: str, cutoff: datetime):
    if not 1 <= len(documents) <= 4:
        raise ValueError("historical daily evidence document count differs")
    cutoff = cutoff.replace(tzinfo=CHINA) if cutoff.tzinfo is None else cutoff.astimezone(CHINA)
    ordered = sorted(documents, key=lambda item: item["source_url"])
    if len({item["source_url"] for item in ordered}) != len(ordered):
        raise ValueError("duplicate historical daily evidence document")
    texts = []
    for item in ordered:
        published = _document_date(item["source_url"])
        observed = datetime.fromisoformat(item["observed_at"])
        source_text = item["source_text"]
        compact = re.sub(r"\s+", "", source_text)
        if (not observed.tzinfo or not published <= observed.astimezone(CHINA).date()
                or observed > cutoff or len(source_text.encode("utf-8")) > 128 * 1024
                or set(_CODE.findall(compact)) != {stock_code}
                or item["source_text_sha256"] != sha256(source_text.encode("utf-8")).hexdigest()
                or not _HASH.fullmatch(item["official_document_sha256"])):
            raise ValueError("historical daily evidence document identity or time differs")
        texts.append((published, compact))
    return ordered, texts


def historical_daily_evidence(documents: list[dict], *, stock_code: str, day: str,
                              cutoff: datetime) -> tuple[str, dict]:
    ordered, texts = _validated_documents(documents, stock_code=stock_code, cutoff=cutoff)
    classification = _classification(texts, date.fromisoformat(day))
    return classification, {"kind": "OFFICIAL_HISTORICAL_LIFECYCLE", "schema": SCHEMA,
                            "stock_code": stock_code, "target_date": day, "documents": ordered}


def official_daily_suspension_evidence(documents: list[dict], *, stock_code: str, day: str,
                                       cutoff: datetime) -> dict:
    """Bind a definitive full-day notice to the issuer, session and observed availability."""
    ordered, texts = _validated_documents(documents, stock_code=stock_code, cutoff=cutoff)
    target = date.fromisoformat(day)
    _validate_indexed_documents(ordered, texts, target)
    if any(target in _dates(_SAME_DAY_RESUME, body) for _, body in texts):
        raise ValueError("official evidence shows trading resumed on target session")
    if not any(target in _dates(_FULL_DAY_SUSPEND, body) for _, body in texts):
        raise ValueError("official full-day suspension is unproven for target session")
    return {"kind": DAILY_SUSPENSION_KIND, "schema": DAILY_SUSPENSION_SCHEMA,
            "stock_code": stock_code, "target_date": day, "documents": ordered}


def _validate_indexed_documents(ordered, texts, target: date) -> None:
    for document, (published, _) in zip(ordered, texts):
        announcement_id = document.get("announcement_id")
        source_ms = document.get("announcement_time_ms")
        if (not isinstance(announcement_id, str)
                or document["source_url"].rsplit("/", 1)[-1].split(".")[0] != announcement_id
                or type(source_ms) is not int or not 10**12 <= source_ms < 10**13
                or not _HASH.fullmatch(str(document.get("source_row_sha256") or ""))):
            raise ValueError("official daily notice publication identity differs")
        source_at = datetime.fromtimestamp(source_ms / 1000, CHINA)
        if (source_at.date() != published or published > target
                or source_at > datetime.fromisoformat(document["observed_at"])):
            raise ValueError("official daily notice publication time differs")


def official_daily_delisting_evidence(documents: list[dict], *, stock_code: str, day: str,
                                      cutoff: datetime) -> dict:
    """Prove a delisting effective on the exact session from indexed issuer PDFs."""
    ordered, texts = _validated_documents(documents, stock_code=stock_code, cutoff=cutoff)
    target = date.fromisoformat(day)
    _validate_indexed_documents(ordered, texts, target)
    if _classification(texts, target) != "DELISTED":
        raise ValueError("official delisting is unproven for target session")
    return {"kind": "OFFICIAL_HISTORICAL_LIFECYCLE", "schema": SCHEMA,
            "stock_code": stock_code, "target_date": day, "documents": ordered}


def _read_document(session, url: str, *, deadline: float) -> dict:
    raw = _fetch(session, "GET", url, deadline=deadline, stage="historical_lifecycle_document",
                 cap=MAX_DOCUMENT_BYTES)
    observed = datetime.now(CHINA).replace(microsecond=0).isoformat()
    source_text = extract_document_text(raw)
    _remaining(deadline, "historical_lifecycle_parse")
    return {"source_url": url, "observed_at": observed, "source_text": source_text,
            "source_text_sha256": sha256(source_text.encode("utf-8")).hexdigest(),
            "official_document_sha256": sha256(raw).hexdigest()}


def _read_documents(locators: dict[str, list[str]], timeout_seconds: float) -> dict[str, list[dict]]:
    deadline = time.monotonic() + timeout_seconds
    result = {}
    with requests.Session() as session:
        session.headers.update({"User-Agent": "Mozilla/5.0", "Referer": BASE + "/"})
        for code, urls in locators.items():
            result[code] = [_read_document(session, url, deadline=deadline) for url in urls]
    return result


def _validate_locators(locators: dict[str, list[str]]) -> None:
    if not isinstance(locators, dict) or not locators or len(locators) > 20:
        raise ValueError("historical daily evidence locator bounds differ")
    for code, urls in locators.items():
        if not re.fullmatch(r"\d{6}", code) or not isinstance(urls, list) or not 1 <= len(urls) <= 4:
            raise ValueError("historical daily evidence locator identity differs")
        for url in urls:
            _document_date(url)


def _read_daily_documents(codes: list[str], target_date: str, timeout_seconds: float,
                          *, delisting: bool = False) -> dict:
    from server.common.announcement_provider import CninfoMarketAnnouncementProvider

    target = date.fromisoformat(target_date)
    deadline = time.monotonic() + timeout_seconds
    start = (target - timedelta(days=7)).strftime("%Y%m%d") + "000000"
    end = target.strftime("%Y%m%d") + "235959"
    result = {}
    provider = CninfoMarketAnnouncementProvider()
    try:
        provider.bind_capture_deadline(remaining_seconds=_remaining(deadline, "daily_notice_inventory"))
        with requests.Session() as session:
            session.headers.update({"User-Agent": "Mozilla/5.0", "Referer": BASE + "/"})
            for code in codes:
                market = "SH" if code.startswith("6") else "BJ" if code.startswith(("4", "8", "9")) else "SZ"
                inventory = provider.fetch(stock_code=code, qmt_code=f"{code}.{market}",
                                           requested_start_time=start, requested_end_time=end)
                if delisting:
                    matches = [
                        row for row in inventory.rows
                        if "终止上市" in row["title"]
                        and any(term in row["title"] for term in ("摘牌", "终止上市决定"))
                    ]
                else:
                    # CNINFO can shorten a risk-warning removal title by omitting
                    # the halt. Only the indexed PDF can prove a full-day halt.
                    matches = [row for row in inventory.rows if any(term in row["title"] for term in
                               ("停牌", "复牌", "撤销退市风险警示", "撤销其他风险警示"))]
                if not 1 <= len(matches) <= 4:
                    continue
                documents = []
                for row in matches:
                    url = row["detail_url"]
                    _document_date(url)
                    document = _read_document(session, url, deadline=deadline)
                    documents.append({**document, "announcement_id": row["announcement_id"],
                                      "announcement_time_ms": int(row["announcementTime"]),
                                      "source_row_sha256": row["source_row_hash"]})
                result[code] = documents
    finally:
        provider.close()
    return result


def _document_worker(payload: dict, timeout_seconds: float) -> dict:
    if not 0 < timeout_seconds <= 120:
        raise ValueError("historical lifecycle deadline differs")
    from server.common.process_env import build_child_env

    root = Path(__file__).resolve().parents[2]
    last_rc = 0
    worker = None
    for attempt in range(2):
        try:
            worker = subprocess.run(
                [sys.executable, "-B", "-m", __name__], cwd=root, env=build_child_env(root),
                input=json.dumps({**payload, "timeout_seconds": timeout_seconds}),
                capture_output=True, text=True, encoding="utf-8", timeout=timeout_seconds,
                **({"creationflags": subprocess.CREATE_NO_WINDOW} if sys.platform == "win32" else {}),
            )
        except subprocess.TimeoutExpired:
            raise RuntimeError("historical_lifecycle_document: total deadline exceeded") from None
        last_rc = worker.returncode
        if last_rc == 0:
            break
        if attempt == 0:
            time.sleep(2.0)
    if worker is None or last_rc or len(worker.stdout.encode("utf-8")) > 4 * 1024 * 1024:
        raise RuntimeError("historical_lifecycle_document: official evidence worker failed")
    result = json.loads(worker.stdout)
    if not isinstance(result, dict):
        raise ValueError("historical daily evidence worker inventory differs")
    return result


def load_historical_documents(locators: dict[str, list[str]], *, timeout_seconds: float = 75) -> dict:
    """Only the official PDF locators are supplied by the operator."""
    _validate_locators(locators)
    result = _document_worker({"locators": locators}, timeout_seconds)
    if set(result) != set(locators):
        raise ValueError("historical daily evidence worker inventory differs")
    return result


def _validate_daily_codes(codes: list[str], target_date: str) -> None:
    date.fromisoformat(target_date)
    if not 1 <= len(codes) <= 20 or any(not re.fullmatch(r"[0-9]{6}", code) for code in codes):
        raise ValueError("official daily notice evidence request bounds differ")


def load_daily_suspension_documents(codes: list[str], *, target_date: str, timeout_seconds: float = 20) -> dict:
    """Read exact-issuer CNINFO PDFs only for unresolved missing daily bars."""
    requested = sorted(set(codes))
    _validate_daily_codes(requested, target_date)
    result = _document_worker({"codes": requested, "target_date": target_date}, timeout_seconds)
    if set(result) - set(requested):
        raise ValueError("official daily suspension worker inventory differs")
    return result


def load_daily_delisting_documents(codes: list[str], *, target_date: str, timeout_seconds: float = 20) -> dict:
    """Read indexed issuer notices only for unresolved catalog expirations."""
    requested = sorted(set(codes))
    _validate_daily_codes(requested, target_date)
    result = _document_worker({"codes": requested, "target_date": target_date, "delisting": True}, timeout_seconds)
    if set(result) - set(requested):
        raise ValueError("official daily delisting worker inventory differs")
    return result


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    args = json.load(sys.stdin)
    if "locators" in args:
        _validate_locators(args["locators"])
        result = _read_documents(**args)
    else:
        _validate_daily_codes(args["codes"], args["target_date"])
        result = _read_daily_documents(**args)
    print(json.dumps(result, ensure_ascii=False))
