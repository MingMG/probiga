# -*- coding: utf-8 -*-
"""Local personal review knowledge base (RAG) & stock logic/star-pool store.

Zero DB DDL: persists cleanly as atomic JSON/Markdown files under `data/`.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
from threading import Lock
from typing import Any, Mapping

ROOT_DIR = Path(__file__).resolve().parents[2]
DEFAULT_KB_DIR = ROOT_DIR / "data" / "knowledge_base"
DEFAULT_LOGIC_FILE = ROOT_DIR / "data" / "stock_logic_notes.json"
DEFAULT_CALENDAR_FILE = ROOT_DIR / "data" / "catalyst_calendar.json"

_LOCK = Lock()
_SAFE_DOC_RE = re.compile(r"[^0-9A-Za-z\u4e00-\u9fff_-]+")


def _utc_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


# ---------------------------------------------------------------------------
# 1. Personal Review Knowledge Base ("电子复盘教练" / NotebookLM-style local RAG)
# ---------------------------------------------------------------------------
def _tokenize(text_val: str) -> list[str]:
    cleaned = re.sub(r"[\s\W_]+", " ", str(text_val or "").lower()).strip()
    tokens: list[str] = []
    for part in cleaned.split():
        if re.fullmatch(r"[a-z0-9]+", part):
            if len(part) >= 2:
                tokens.append(part)
        else:
            # Chinese 2-char bigrams + 3-char trigrams for accurate zero-dependency retrieval
            for n in (2, 3):
                for i in range(0, max(0, len(part) - n + 1)):
                    tokens.append(part[i : i + n])
    return tokens


def save_knowledge_doc(
    title: str,
    content: str,
    *,
    category: str = "复盘体系",
    kb_dir: Path | None = None,
) -> dict[str, Any]:
    """Save a Markdown/text note into the local personal review knowledge base."""
    clean_title = str(title or "").strip()
    clean_body = str(content or "").strip()
    if not clean_title or not clean_body:
        raise ValueError("title and content cannot be blank")

    base = kb_dir or DEFAULT_KB_DIR
    base.mkdir(parents=True, exist_ok=True)
    slug = _SAFE_DOC_RE.sub("_", clean_title).strip("_")[:60] or "note"
    doc_path = base / f"{slug}.md"
    header = f"---\ntitle: {clean_title}\ncategory: {category.strip() or '复盘体系'}\nupdated_at: {_utc_iso()}\n---\n\n"
    with _LOCK:
        tmp = doc_path.with_name(f".{doc_path.name}.tmp-{os.getpid()}")
        tmp.write_text(header + clean_body + "\n", encoding="utf-8")
        tmp.replace(doc_path)
    return {"doc_id": doc_path.name, "title": clean_title, "category": category, "chars": len(clean_body)}


def list_knowledge_docs(*, kb_dir: Path | None = None) -> list[dict[str, Any]]:
    base = kb_dir or DEFAULT_KB_DIR
    if not base.is_dir():
        return []
    docs: list[dict[str, Any]] = []
    for p in sorted(base.glob("*.md")) + sorted(base.glob("*.txt")):
        if p.name.startswith("."):
            continue
        text_val = p.read_text(encoding="utf-8", errors="ignore")
        docs.append({"doc_id": p.name, "title": p.stem, "chars": len(text_val)})
    return docs


def _cosine_similarity(a: list[float], b: list[float]) -> float:
    if not a or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na <= 0.0 or nb <= 0.0:
        return 0.0
    return dot / (na * nb)


def _chunk_hash(title: str, text_val: str) -> str:
    return hashlib.sha256(f"{title}\n{text_val}".encode("utf-8")).hexdigest()[:24]


def _load_embedding_cache(base: Path) -> dict[str, list[float]]:
    cache_path = base / ".embeddings.json"
    if not cache_path.is_file():
        return {}
    try:
        raw = json.loads(cache_path.read_text(encoding="utf-8"))
        vectors = raw.get("vectors", {}) if isinstance(raw, dict) else {}
        return {str(k): [float(x) for x in v] for k, v in vectors.items() if isinstance(v, list) and v}
    except Exception:
        return {}


def _save_embedding_cache(base: Path, vectors: dict[str, list[float]]) -> None:
    try:
        with _LOCK:
            _atomic_write_json(base / ".embeddings.json", {"vectors": vectors})
    except Exception:
        pass


def _collect_kb_chunks(base: Path) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for p in sorted(list(base.glob("*.md")) + list(base.glob("*.txt"))):
        if p.name.startswith("."):
            continue
        raw = p.read_text(encoding="utf-8", errors="ignore")
        body = re.sub(r"^---\n.*?\n---\n*", "", raw, count=1, flags=re.DOTALL)
        chunks = [c.strip() for c in re.split(r"\n{2,}", body) if len(c.strip()) >= 20]
        for idx, chunk in enumerate(chunks):
            items.append(
                {
                    "doc_id": p.name,
                    "title": p.stem,
                    "chunk_index": idx,
                    "chunk": chunk,
                    "hash": _chunk_hash(p.stem, chunk),
                }
            )
    return items


def search_knowledge_base(
    query: str,
    *,
    top_k: int = 4,
    kb_dir: Path | None = None,
    use_embeddings: bool = True,
    embedding_client: Any | None = None,
) -> list[dict[str, Any]]:
    """Retrieve the most relevant historical review passages using cached Gemini embeddings + lexical fallback."""
    clean_query = str(query or "").strip()
    if not clean_query:
        return []
    base = kb_dir or DEFAULT_KB_DIR
    if not base.is_dir():
        return []

    chunks = _collect_kb_chunks(base)
    if not chunks:
        return []

    q_tokens = set(_tokenize(clean_query))
    lexical_scores: dict[int, float] = {}
    max_lex = 0.0
    for i, item in enumerate(chunks):
        c_tokens = _tokenize(item["chunk"])
        if q_tokens and c_tokens:
            overlap = sum(1 for tok in c_tokens if tok in q_tokens)
            if overlap > 0:
                s = overlap / (len(c_tokens) ** 0.35)
                lexical_scores[i] = s
                if s > max_lex:
                    max_lex = s

    semantic_scores: dict[int, float] | None = None
    if use_embeddings:
        from server.common.gemini_api import (
            GeminiAPIError,
            GeminiNotConfiguredError,
            embed_texts,
            is_gemini_configured,
        )

        if embedding_client is not None or is_gemini_configured():
            try:
                cache = _load_embedding_cache(base)
                missing = [item for item in chunks if item["hash"] not in cache]
                if missing:
                    # Batch uncached chunks in groups of 32 to stay well within request limits.
                    for start in range(0, len(missing), 32):
                        batch = missing[start : start + 32]
                        vecs = embed_texts(
                            [b["chunk"][:2000] for b in batch],
                            task_type="retrieval_document",
                            titles=[b["title"] for b in batch],
                            client=embedding_client,
                        )
                        for b, vec in zip(batch, vecs):
                            cache[b["hash"]] = vec
                    _save_embedding_cache(base, cache)

                query_vec = embed_texts(
                    [clean_query],
                    task_type="retrieval_query",
                    client=embedding_client,
                )[0]
                semantic_scores = {}
                for i, item in enumerate(chunks):
                    doc_vec = cache.get(item["hash"])
                    if doc_vec:
                        semantic_scores[i] = _cosine_similarity(query_vec, doc_vec)
            except (GeminiNotConfiguredError, GeminiAPIError):
                semantic_scores = None

    scored: list[dict[str, Any]] = []
    for i, item in enumerate(chunks):
        lex = lexical_scores.get(i, 0.0)
        if semantic_scores is not None:
            sem = semantic_scores.get(i, 0.0)
            lex_norm = (lex / max_lex) if max_lex > 0 else 0.0
            combined = 0.75 * sem + 0.25 * lex_norm
            if combined <= 0.15 and lex <= 0.0:
                continue
            scored.append(
                {
                    "doc_id": item["doc_id"],
                    "title": item["title"],
                    "chunk_index": item["chunk_index"],
                    "score": round(combined, 3),
                    "retrieval_mode": "semantic",
                    "excerpt": item["chunk"][:500],
                }
            )
        else:
            if lex <= 0.0:
                continue
            scored.append(
                {
                    "doc_id": item["doc_id"],
                    "title": item["title"],
                    "chunk_index": item["chunk_index"],
                    "score": round(lex, 3),
                    "retrieval_mode": "lexical",
                    "excerpt": item["chunk"][:500],
                }
            )

    scored.sort(key=lambda x: x["score"], reverse=True)
    return scored[: max(1, min(int(top_k), 10))]


def ask_knowledge_coach(
    question: str,
    *,
    kb_dir: Path | None = None,
    use_gemini: bool = True,
    gemini_client: Any | None = None,
) -> dict[str, Any]:
    """Answer a review/cycle question using retrieved local knowledge + optional Gemini reasoning."""
    passages = search_knowledge_base(
        question,
        top_k=4,
        kb_dir=kb_dir,
        use_embeddings=use_gemini,
        embedding_client=gemini_client,
    )
    retrieval_mode = passages[0].get("retrieval_mode", "lexical") if passages else "lexical"
    if not passages:
        return {
            "answer": "本地复盘知识库中暂无匹配历史笔记，请先导入你的复盘文章或周期笔记。",
            "sources": [],
            "used_gemini": False,
            "retrieval_mode": retrieval_mode,
        }

    if not use_gemini:
        joined = "\n\n".join(f"【{p['title']}】{p['excerpt']}" for p in passages)
        return {"answer": joined, "sources": passages, "used_gemini": False, "retrieval_mode": retrieval_mode}

    from server.common.gemini_api import GeminiAPIError, GeminiNotConfiguredError, generate_text

    context_block = "\n\n".join(f"[来源：{p['doc_id']}]\n{p['excerpt']}" for p in passages)
    prompt = (
        f"用户问题：{question}\n\n"
        f"以下是从用户个人历史复盘知识库检索到的真实片段：\n{context_block}\n\n"
        "请严格基于以上片段回答：1) 拆解推演逻辑与历史相似阶段应对；2) 指出关键反问与风险失效条件；"
        "3) 禁止编造片段里没有的数据或给出武断的明日涨跌承诺。"
    )
    try:
        res = generate_text(
            prompt,
            system_instruction="你是用户的专属复盘知识库教练，只依据给定历史复盘资料做推演与反问，不说两头堵废话。",
            client=gemini_client,
        )
        return {
            "answer": res["text"],
            "sources": passages,
            "used_gemini": True,
            "model": res["model"],
            "retrieval_mode": retrieval_mode,
        }
    except (GeminiNotConfiguredError, GeminiAPIError):
        joined = "\n\n".join(f"【{p['title']}】{p['excerpt']}" for p in passages)
        return {"answer": joined, "sources": passages, "used_gemini": False, "retrieval_mode": retrieval_mode}


# ---------------------------------------------------------------------------
# 2. Stock Logic / Research Notes / Starred Funnel Pool (500 -> 50 -> 5)
# ---------------------------------------------------------------------------
def list_stock_logic_notes(*, file_path: Path | None = None, starred_only: bool = False) -> list[dict[str, Any]]:
    path = file_path or DEFAULT_LOGIC_FILE
    if not path.is_file():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        rows = list(raw.values()) if isinstance(raw, dict) else []
    except Exception:
        return []
    if starred_only:
        rows = [r for r in rows if r.get("starred")]
    rows.sort(key=lambda r: (bool(r.get("starred")), str(r.get("updated_at") or "")), reverse=True)
    return rows


def upsert_stock_logic_note(
    stock_code: str,
    *,
    short_name: str = "",
    logic_summary: str = "",
    official_check: str = "待核对",
    starred: bool = False,
    funnel_stage: str = "观察池50",
    exclude_reason: str = "",
    file_path: Path | None = None,
) -> dict[str, Any]:
    """Save/update one stock's research logic, official verification status, star flag, and funnel stage."""
    code = str(stock_code or "").strip()
    if not code:
        raise ValueError("stock_code cannot be blank")
    path = file_path or DEFAULT_LOGIC_FILE
    with _LOCK:
        existing: dict[str, Any] = {}
        if path.is_file():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    existing = loaded
            except Exception:
                existing = {}
        entry = {
            "stock_code": code,
            "short_name": str(short_name or existing.get(code, {}).get("short_name") or "").strip(),
            "logic_summary": str(logic_summary or "").strip()[:1000],
            "official_check": str(official_check or "待核对").strip(),
            "starred": bool(starred),
            "funnel_stage": str(funnel_stage or "观察池50").strip(),
            "exclude_reason": str(exclude_reason or "").strip()[:200],
            "updated_at": _utc_iso(),
        }
        existing[code] = entry
        _atomic_write_json(path, existing)
    return entry


# ---------------------------------------------------------------------------
# 3. Forward 14-Day Catalyst Event Calendar (前瞻事件日历)
# ---------------------------------------------------------------------------
def list_upcoming_calendar_events(
    *,
    as_of_date: str | None = None,
    horizon_days: int = 14,
    file_path: Path | None = None,
) -> list[dict[str, Any]]:
    """Return upcoming catalyst events within the next `horizon_days` days."""
    path = file_path or DEFAULT_CALENDAR_FILE
    if not path.is_file():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        events = raw if isinstance(raw, list) else []
    except Exception:
        return []

    base_date = datetime.fromisoformat(as_of_date[:10]).date() if as_of_date else datetime.now().date()
    upcoming: list[dict[str, Any]] = []
    for ev in events:
        d_str = str(ev.get("event_date") or "")[:10]
        try:
            d_obj = datetime.fromisoformat(d_str).date()
        except ValueError:
            continue
        delta = (d_obj - base_date).days
        if 0 <= delta <= horizon_days:
            upcoming.append({**ev, "event_date": d_str, "days_until": delta})
    upcoming.sort(key=lambda x: x["days_until"])
    return upcoming


def add_calendar_event(
    event_date: str,
    title: str,
    *,
    themes: list[str] | None = None,
    region: str = "国内",
    importance: str = "高",
    file_path: Path | None = None,
) -> dict[str, Any]:
    """Add one forward-looking catalyst event (FOMC, policy meeting, Huawei launch, etc.)."""
    d_str = datetime.fromisoformat(str(event_date).strip()[:10]).date().isoformat()
    clean_title = str(title or "").strip()
    if not clean_title:
        raise ValueError("title cannot be blank")
    path = file_path or DEFAULT_CALENDAR_FILE
    entry = {
        "event_date": d_str,
        "title": clean_title[:160],
        "themes": [str(t).strip() for t in (themes or []) if str(t).strip()],
        "region": str(region or "国内").strip(),
        "importance": str(importance or "高").strip(),
        "created_at": _utc_iso(),
    }
    with _LOCK:
        events: list[dict[str, Any]] = []
        if path.is_file():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    events = loaded
            except Exception:
                events = []
        events.append(entry)
        _atomic_write_json(path, events)
    return entry
