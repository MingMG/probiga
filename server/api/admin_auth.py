# -*- coding: utf-8 -*-
"""Single-operator request identity.

The project has one operator.  When authentication is disabled the request is
still given a stable operator identity so governance and personal records do not
need a separate account system.  When a token is configured, the same identity
is issued after a constant-time token check.
"""
from __future__ import annotations

from collections import OrderedDict, deque
from dataclasses import dataclass
import hashlib
import hmac
import ipaddress
import math
import os
import posixpath
import secrets
import threading
import time
from urllib.parse import quote, unquote

from fastapi import Request
from fastapi.responses import JSONResponse, RedirectResponse, Response

from server.common.config import get_account_auth_config, get_admin_auth_config


ADMIN_TOKEN_HEADER = "X-ProBigA-Admin-Token"
ADMIN_BEARER_SCHEME = "Bearer"
ADMIN_SESSION_COOKIE = "probiga_operator_session"
ADMIN_AUTH_REQUIRED_HEADER = "X-ProBigA-Admin-Auth"
OPERATOR_NAME = "operator"
OPERATOR_ROLE = "ADMIN"

PUBLIC_API_PREFIXES = (
    "/api/auth",
    "/api/ai-bridge/worker",
    "/api/command-center/worker",
    "/api/live-broker/bridge",
    "/api/qmt-ingest",
    "/api/briefing-tools",
)
PUBLIC_PATHS = {
    "/api/health",
    "/login",
    "/favicon.ico",
}
PROTECTED_PAGE_PATHS = {
    "/",
    "/intraday-battle",
    "/battle",
    "/deploy",
    "/market-radar",
    "/market-pulse",
    "/ai-stock",
    "/ai-general",
    "/trading-v2",
    "/trading-v3",
    "/docs",
    "/redoc",
    "/openapi.json",
}

_SESSION_GEN_LOCK = threading.Lock()
_SESSION_REVOCATION_GEN = 0
_SESSION_GEN_CACHE_TS = 0.0
_SESSION_GEN_KV_KEY = "_admin_session_revocation_gen"
_SESSION_GEN_CACHE_TTL = 2.0

_TOKEN_RL_LOCK = threading.Lock()
_TOKEN_FAILURES: OrderedDict[str, deque[float]] = OrderedDict()
_TOKEN_LOCKOUTS: OrderedDict[str, float] = OrderedDict()
_TOKEN_RL_MAX_IPS = 4096


def _db_read_session_gen() -> int | None:
    if os.environ.get("PYTEST_CURRENT_TEST"):
        return None
    try:
        from server.api.routers._engine import get_engine
        from server.engine.gj_live_broker import _kv_get
        eng = get_engine()
        with eng.connect() as conn:
            val = _kv_get(conn, _SESSION_GEN_KV_KEY, None)
        if isinstance(val, dict) and "gen" in val:
            return max(0, int(val["gen"]))
        if isinstance(val, int):
            return max(0, val)
    except Exception:
        return None
    return None


def _db_bump_session_gen(min_gen: int) -> int:
    if os.environ.get("PYTEST_CURRENT_TEST"):
        return min_gen
    try:
        from server.api.routers._engine import get_engine
        from server.engine.gj_live_broker import _kv_get, _kv_set
        eng = get_engine()
        with eng.begin() as conn:
            cur = _kv_get(conn, _SESSION_GEN_KV_KEY, None, for_update=True)
            cur_gen = int(cur["gen"]) if isinstance(cur, dict) and "gen" in cur else (int(cur) if isinstance(cur, int) else 0)
            nxt = max(cur_gen + 1, int(min_gen))
            _kv_set(conn, _SESSION_GEN_KV_KEY, {"gen": nxt}, updated_by="admin_auth")
            return nxt
    except Exception:
        return min_gen


def revoke_all_operator_sessions() -> int:
    """Invalidate all previously issued operator session cookies across restarts and workers."""
    global _SESSION_REVOCATION_GEN, _SESSION_GEN_CACHE_TS
    with _SESSION_GEN_LOCK:
        target = _SESSION_REVOCATION_GEN + 1
        persisted = _db_bump_session_gen(target)
        _SESSION_REVOCATION_GEN = max(target, persisted)
        _SESSION_GEN_CACHE_TS = time.monotonic()
        return _SESSION_REVOCATION_GEN


def _current_session_gen() -> int:
    global _SESSION_REVOCATION_GEN, _SESSION_GEN_CACHE_TS
    now = time.monotonic()
    with _SESSION_GEN_LOCK:
        if now - _SESSION_GEN_CACHE_TS >= _SESSION_GEN_CACHE_TTL:
            persisted = _db_read_session_gen()
            if persisted is not None and persisted > _SESSION_REVOCATION_GEN:
                _SESSION_REVOCATION_GEN = persisted
            _SESSION_GEN_CACHE_TS = now
        return _SESSION_REVOCATION_GEN


def _auth_client_ip(request: Request) -> str:
    peer = str(getattr(request.client, "host", None) or "").strip()
    if peer:
        try:
            is_lb = ipaddress.ip_address(peer).is_loopback
        except ValueError:
            is_lb = False
        if is_lb:
            xff = request.headers.get("x-forwarded-for", "")
            for raw in reversed(xff.split(",")):
                cand = raw.strip()
                if not cand:
                    continue
                try:
                    parsed = ipaddress.ip_address(cand)
                except ValueError:
                    continue
                if not parsed.is_loopback:
                    return str(parsed)
    return peer or "unknown"


def _token_rate_limits() -> tuple[int, float]:
    cfg = get_account_auth_config()
    max_fail = max(3, int(cfg.get("max_failures") or 5))
    lock_sec = max(60.0, float(cfg.get("lock_minutes") or 15) * 60.0)
    return max_fail, lock_sec


def token_lockout_remaining(request: Request, *, scope: str = "header") -> float:
    key = f"{scope}:{_auth_client_ip(request)}"
    now = time.monotonic()
    with _TOKEN_RL_LOCK:
        until = _TOKEN_LOCKOUTS.get(key)
        if until is None:
            return 0.0
        if until > now:
            _TOKEN_LOCKOUTS.move_to_end(key)
            return until - now
        _TOKEN_LOCKOUTS.pop(key, None)
        return 0.0


def record_token_failure(request: Request, *, scope: str = "header") -> None:
    key = f"{scope}:{_auth_client_ip(request)}"
    now = time.monotonic()
    max_fail, lock_sec = _token_rate_limits()
    cutoff = now - lock_sec
    with _TOKEN_RL_LOCK:
        bucket = _TOKEN_FAILURES.get(key)
        if bucket is None:
            bucket = deque()
            _TOKEN_FAILURES[key] = bucket
        while bucket and bucket[0] < cutoff:
            bucket.popleft()
        bucket.append(now)
        _TOKEN_FAILURES.move_to_end(key)
        while len(_TOKEN_FAILURES) > _TOKEN_RL_MAX_IPS:
            _TOKEN_FAILURES.popitem(last=False)
        if len(bucket) >= max_fail:
            _TOKEN_LOCKOUTS[key] = now + lock_sec
            _TOKEN_LOCKOUTS.move_to_end(key)
            while len(_TOKEN_LOCKOUTS) > _TOKEN_RL_MAX_IPS:
                _TOKEN_LOCKOUTS.popitem(last=False)
            _TOKEN_FAILURES.pop(key, None)


def clear_token_failures(request: Request, *, scope: str = "header") -> None:
    key = f"{scope}:{_auth_client_ip(request)}"
    with _TOKEN_RL_LOCK:
        _TOKEN_FAILURES.pop(key, None)
        _TOKEN_LOCKOUTS.pop(key, None)


def reset_token_rate_limiter() -> None:
    with _TOKEN_RL_LOCK:
        _TOKEN_FAILURES.clear()
        _TOKEN_LOCKOUTS.clear()


@dataclass(frozen=True)
class OperatorIdentity:
    id: int = 1
    username: str = OPERATOR_NAME
    role: str = OPERATOR_ROLE
    is_active: bool = True

    def as_dict(self) -> dict[str, object]:
        return {
            "id": self.id,
            "username": self.username,
            "role": self.role,
            "is_active": self.is_active,
        }


def _prefix_match(path: str, prefix: str) -> bool:
    return path == prefix or path.startswith(prefix + "/")


def is_admin_protected_path(path: str, method: str) -> bool:
    del method
    raw_path = unquote(path or "/")
    normalized_path = posixpath.normpath(raw_path) if raw_path.startswith("/") else raw_path
    if raw_path == "/":
        normalized_path = "/"
    if any(_prefix_match(normalized_path, prefix) for prefix in PUBLIC_API_PREFIXES):
        return False
    if normalized_path in PUBLIC_PATHS:
        return False
    if normalized_path.startswith("/static/"):
        # Strip trailing slashes, dots, spaces, and Windows NTFS alternate data stream suffixes (::$DATA)
        clean_leaf = normalized_path.split("::", 1)[0].rstrip("/. ").lower()
        return clean_leaf.endswith((".html", ".htm"))
    if normalized_path.startswith("/api/"):
        return True
    return normalized_path in PROTECTED_PAGE_PATHS


def _production_mode() -> bool:
    return os.environ.get("PROBIGA_DEPLOYMENT_MODE", "").strip().lower() == "production"


def admin_auth_status() -> dict[str, object]:
    config = get_admin_auth_config()
    enabled = bool(config.get("enabled"))
    token_configured = bool(config.get("token"))
    prod = _production_mode()
    return {
        "enabled": enabled,
        "required": enabled,
        "token_configured": token_configured,
        "ready": (enabled and token_configured) if prod else ((not enabled) or token_configured),
        "production_mode": prod,
        "operator": OperatorIdentity().as_dict(),
        "accepted_credentials": [
            ADMIN_TOKEN_HEADER,
            f"Authorization: {ADMIN_BEARER_SCHEME} <token>",
        ]
        if enabled
        else [],
        "protected_scope": "all application pages and /api/* except /api/auth and /api/health",
    }


def _request_header_token(request: Request) -> str:
    header_token = request.headers.get(ADMIN_TOKEN_HEADER, "").strip()
    if header_token:
        return header_token
    authorization = request.headers.get("Authorization", "").strip()
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() == ADMIN_BEARER_SCHEME.lower() and token.strip():
        return token.strip()
    return ""


def _session_signing_key(expected_token: str) -> bytes:
    return hashlib.sha256(f"probiga-operator-session-v1:{expected_token}".encode("utf-8")).digest()


def issue_operator_session_cookie_value(
    expected_token: str,
    *,
    max_age_seconds: int | None = None,
) -> tuple[str, int]:
    """Create an HMAC-signed operator session cookie bound to PROBIGA_ADMIN_TOKEN and revocation epoch."""
    if max_age_seconds is None:
        session_hours = int(get_account_auth_config().get("session_hours") or 24)
        max_age_seconds = max(3600, session_hours * 3600)
    expires_at = int(time.time()) + int(max_age_seconds)
    gen = _current_session_gen()
    nonce = secrets.token_hex(12)
    payload = f"v2.{expires_at}.{gen}.{nonce}"
    sig = hmac.new(_session_signing_key(expected_token), payload.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{payload}.{sig}", expires_at


def verify_operator_session_cookie(cookie_value: str, expected_token: str) -> bool:
    if not cookie_value or not expected_token:
        return False
    parts = cookie_value.strip().split(".")
    cur_gen = _current_session_gen()
    if len(parts) == 5 and parts[0] == "v2":
        _, raw_exp, raw_gen, nonce, supplied_sig = parts
        if not nonce or len(supplied_sig) != 64:
            return False
        try:
            expires_at = int(raw_exp)
            token_gen = int(raw_gen)
        except ValueError:
            return False
        if token_gen != cur_gen or expires_at <= int(time.time()):
            return False
        payload = f"v2.{expires_at}.{token_gen}.{nonce}"
    else:
        return False
    expected_sig = hmac.new(
        _session_signing_key(expected_token),
        payload.encode("ascii"),
        hashlib.sha256,
    ).hexdigest()
    return secrets.compare_digest(supplied_sig, expected_sig)


def is_request_authenticated(request: Request) -> bool:
    config = get_admin_auth_config()
    if not bool(config.get("enabled")):
        return True
    expected = str(config.get("token") or "")
    if not expected:
        return False
    supplied = _request_header_token(request)
    if supplied:
        if token_lockout_remaining(request, scope="admin_header") > 0:
            return False
        if secrets.compare_digest(supplied, expected):
            clear_token_failures(request, scope="admin_header")
            return True
        record_token_failure(request, scope="admin_header")
        return False
    cookie_value = request.cookies.get(ADMIN_SESSION_COOKIE, "")
    return verify_operator_session_cookie(cookie_value, expected)


def _is_browser_html_navigation(request: Request) -> bool:
    if request.method.upper() not in {"GET", "HEAD"}:
        return False
    path = request.url.path or "/"
    if path.startswith("/api/"):
        return False
    accept = request.headers.get("accept", "").lower()
    return "text/html" in accept


def _set_operator(request: Request, auth_kind: str) -> None:
    request.state.auth_kind = auth_kind
    request.state.auth_user = OperatorIdentity()


def validate_admin_request(request: Request) -> Response | None:
    if not is_admin_protected_path(request.url.path, request.method):
        return None

    config = get_admin_auth_config()
    enabled = bool(config.get("enabled"))
    if not enabled:
        _set_operator(request, "disabled")
        return None

    expected = str(config.get("token") or "")
    if not expected:
        return JSONResponse(
            status_code=503,
            content={
                "status": "error",
                "error": "admin_token_missing",
                "message": "PROBIGA_ADMIN_TOKEN is required when authentication is enabled.",
            },
            headers={"Cache-Control": "no-store"},
        )

    supplied = _request_header_token(request)
    if supplied:
        retry_after = token_lockout_remaining(request, scope="admin_header")
        if retry_after > 0:
            return JSONResponse(
                status_code=429,
                content={
                    "status": "error",
                    "error": "too_many_auth_attempts",
                    "message": "认证失败次数过多，请稍后再试。",
                },
                headers={
                    "Retry-After": str(max(1, math.ceil(retry_after))),
                    "Cache-Control": "no-store",
                },
            )
        if secrets.compare_digest(supplied, expected):
            clear_token_failures(request, scope="admin_header")
            _set_operator(request, "operator_token")
            return None
        record_token_failure(request, scope="admin_header")

    cookie_value = request.cookies.get(ADMIN_SESSION_COOKIE, "")
    if verify_operator_session_cookie(cookie_value, expected):
        _set_operator(request, "operator_cookie")
        return None

    if _is_browser_html_navigation(request):
        next_target = request.url.path or "/"
        if request.url.query:
            next_target = f"{next_target}?{request.url.query}"
        return RedirectResponse(
            url=f"/login?next={quote(next_target, safe='/?=&')}",
            status_code=302,
            headers={"Cache-Control": "no-store"},
        )

    return JSONResponse(
        status_code=401,
        content={
            "status": "error",
            "error": "admin_token_required",
            "message": "A valid operator token is required.",
        },
        headers={
            "WWW-Authenticate": "Bearer",
            ADMIN_AUTH_REQUIRED_HEADER: "required",
            "Cache-Control": "no-store",
        },
    )


__all__ = [
    "ADMIN_AUTH_REQUIRED_HEADER",
    "ADMIN_BEARER_SCHEME",
    "ADMIN_SESSION_COOKIE",
    "ADMIN_TOKEN_HEADER",
    "OperatorIdentity",
    "admin_auth_status",
    "is_admin_protected_path",
    "is_request_authenticated",
    "issue_operator_session_cookie_value",
    "validate_admin_request",
    "verify_operator_session_cookie",
]
