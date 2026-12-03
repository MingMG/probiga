# -*- coding: utf-8 -*-
"""Single-operator request identity.

The project has one operator.  When authentication is disabled the request is
still given a stable operator identity so governance and personal records do not
need a separate account system.  When a token is configured, the same identity
is issued after a constant-time token check.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import hmac
import os
import secrets
import time
from urllib.parse import quote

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
    "/api/health",
    "/api/ai-bridge/worker",
    "/api/qmt-ingest",
    "/api/briefing-tools",
)
PUBLIC_PATHS = {
    "/login",
    "/favicon.ico",
}
PROTECTED_PAGE_PATHS = {
    "/",
    "/intraday-battle",
    "/battle",
    "/deploy",
    "/market-radar",
    "/ai-stock",
    "/ai-general",
    "/trading-v2",
    "/trading-v3",
    "/docs",
    "/redoc",
    "/openapi.json",
}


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
    normalized_path = path or "/"
    if any(_prefix_match(normalized_path, prefix) for prefix in PUBLIC_API_PREFIXES):
        return False
    if normalized_path in PUBLIC_PATHS:
        return False
    if normalized_path.startswith("/static/"):
        return normalized_path.lower().endswith((".html", ".htm"))
    if normalized_path.startswith("/api/"):
        return True
    return normalized_path in PROTECTED_PAGE_PATHS


def _production_mode() -> bool:
    return os.environ.get("PROBIGA_DEPLOYMENT_MODE", "").strip().lower() == "production"


def admin_auth_status() -> dict[str, object]:
    config = get_admin_auth_config()
    enabled = bool(config.get("enabled"))
    token_configured = bool(config.get("token"))
    return {
        "enabled": enabled,
        "required": enabled,
        "token_configured": token_configured,
        "ready": (not enabled) or token_configured,
        "production_mode": _production_mode(),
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
    """Create an HMAC-signed operator session cookie bound to PROBIGA_ADMIN_TOKEN."""
    if max_age_seconds is None:
        session_hours = int(get_account_auth_config().get("session_hours") or 24)
        max_age_seconds = max(3600, session_hours * 3600)
    expires_at = int(time.time()) + int(max_age_seconds)
    nonce = secrets.token_hex(12)
    payload = f"v1.{expires_at}.{nonce}"
    sig = hmac.new(_session_signing_key(expected_token), payload.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{payload}.{sig}", expires_at


def verify_operator_session_cookie(cookie_value: str, expected_token: str) -> bool:
    if not cookie_value or not expected_token:
        return False
    parts = cookie_value.strip().split(".")
    if len(parts) != 4 or parts[0] != "v1":
        return False
    _, raw_exp, nonce, supplied_sig = parts
    if not nonce or len(supplied_sig) != 64:
        return False
    try:
        expires_at = int(raw_exp)
    except ValueError:
        return False
    if expires_at <= int(time.time()):
        return False
    payload = f"v1.{expires_at}.{nonce}"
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
    if supplied and secrets.compare_digest(supplied, expected):
        return True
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
    if supplied and secrets.compare_digest(supplied, expected):
        _set_operator(request, "operator_token")
        return None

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
