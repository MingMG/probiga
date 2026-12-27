# -*- coding: utf-8 -*-
"""Single-operator authentication status and optional cookie session exchange."""
from __future__ import annotations

from collections import OrderedDict, deque
from datetime import datetime, timezone
import ipaddress
import math
import secrets
import threading
import time

from fastapi import APIRouter, Body, Request
from fastapi.responses import JSONResponse

from server.api.admin_auth import (
    ADMIN_SESSION_COOKIE,
    OperatorIdentity,
    admin_auth_status,
    is_request_authenticated,
    issue_operator_session_cookie_value,
    revoke_all_operator_sessions,
)
from server.common.config import get_account_auth_config, get_admin_auth_config


router = APIRouter(prefix="/auth", tags=["auth"])

_LOGIN_FAIL_WINDOW_SECONDS = 600.0
_LOGIN_MAX_FAILURES = 10
_LOGIN_LOCKOUT_SECONDS = 600.0
_LOGIN_TRACKED_IPS_MAX = 4096
# shortcut: in-process memory; under WEB_CONCURRENCY=N effective lockout threshold is ~10*N per IP; upgrade to shared store if multi-user or higher worker count
_login_rate_lock = threading.Lock()
_login_failures: OrderedDict[str, deque[float]] = OrderedDict()
_login_lockouts: OrderedDict[str, float] = OrderedDict()


def _is_loopback_ip(host: str) -> bool:
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _client_ip(request: Request) -> str:
    peer = str(getattr(request.client, "host", None) or "").strip()
    if peer and _is_loopback_ip(peer):
        # Production passes through edge nginx -> tunnel -> local nginx; each
        # nginx appends $remote_addr, so the rightmost non-loopback XFF entry
        # is edge-observed and cannot be spoofed by client headers.
        xff = request.headers.get("x-forwarded-for", "")
        if xff:
            for raw in reversed(xff.split(",")):
                candidate = raw.strip()
                if not candidate:
                    continue
                try:
                    parsed = ipaddress.ip_address(candidate)
                except ValueError:
                    continue
                if not parsed.is_loopback:
                    return str(parsed)
    return peer or "unknown"


def _login_lockout_remaining(ip: str, now: float) -> float:
    with _login_rate_lock:
        until = _login_lockouts.get(ip)
        if until is None:
            return 0.0
        if until > now:
            _login_lockouts.move_to_end(ip)
            return until - now
        _login_lockouts.pop(ip, None)
        return 0.0


def _record_login_failure(ip: str, now: float) -> None:
    auth_cfg = get_account_auth_config()
    max_fail = max(3, int(auth_cfg.get("max_failures") or _LOGIN_MAX_FAILURES))
    lock_sec = max(60.0, float(auth_cfg.get("lock_minutes") or (_LOGIN_LOCKOUT_SECONDS / 60.0)) * 60.0)
    cutoff = now - max(lock_sec, _LOGIN_FAIL_WINDOW_SECONDS)
    with _login_rate_lock:
        bucket = _login_failures.get(ip)
        if bucket is None:
            bucket = deque()
            _login_failures[ip] = bucket
        while bucket and bucket[0] < cutoff:
            bucket.popleft()
        bucket.append(now)
        _login_failures.move_to_end(ip)
        while len(_login_failures) > _LOGIN_TRACKED_IPS_MAX:
            _login_failures.popitem(last=False)
        if len(bucket) >= max_fail:
            _login_lockouts[ip] = now + lock_sec
            _login_lockouts.move_to_end(ip)
            while len(_login_lockouts) > _LOGIN_TRACKED_IPS_MAX:
                _login_lockouts.popitem(last=False)
            _login_failures.pop(ip, None)


def _clear_login_failures(ip: str) -> None:
    with _login_rate_lock:
        _login_failures.pop(ip, None)
        _login_lockouts.pop(ip, None)


def reset_login_rate_limiter() -> None:
    """Clear in-process login rate-limit state (used by deterministic tests)."""
    with _login_rate_lock:
        _login_failures.clear()
        _login_lockouts.clear()


def _cookie_secure(request: Request) -> bool:
    configured = get_account_auth_config().get("cookie_secure")
    if configured is not None:
        return bool(configured)
    forwarded_proto = request.headers.get("x-forwarded-proto", "").split(",")[0].strip().lower()
    return forwarded_proto == "https" or request.url.scheme == "https"


def _session_response(request: Request, expected_token: str) -> JSONResponse:
    auth_cfg = get_account_auth_config()
    session_hours = int(auth_cfg.get("session_hours") or 24)
    refresh_after_hours = min(session_hours, int(auth_cfg.get("refresh_after_hours") or 20))
    max_age = max(3600, session_hours * 3600)
    cookie_val, expires_ts = issue_operator_session_cookie_value(
        expected_token,
        max_age_seconds=max_age,
    )
    refresh_ts = max(int(expires_ts - (session_hours - refresh_after_hours) * 3600), int(expires_ts - 3600))
    operator = OperatorIdentity().as_dict()
    response = JSONResponse(
        status_code=200,
        content={
            "status": "ok",
            "authenticated": True,
            "user": operator,
            "operator": operator,
            "session_hours": session_hours,
            "expires_at": datetime.fromtimestamp(expires_ts, tz=timezone.utc).isoformat(),
            "refresh_after": datetime.fromtimestamp(refresh_ts, tz=timezone.utc).isoformat(),
        },
        headers={"Cache-Control": "no-store"},
    )
    response.set_cookie(
        key=ADMIN_SESSION_COOKIE,
        value=cookie_val,
        max_age=max_age,
        httponly=True,
        samesite="lax",
        secure=_cookie_secure(request),
        path="/",
    )
    return response


@router.get("/status")
def auth_status(request: Request):
    status = admin_auth_status()
    authenticated = is_request_authenticated(request)
    operator = status["operator"] if authenticated else None
    session_hours = int(get_account_auth_config().get("session_hours") or 24) if status["enabled"] else 0
    public_status = dict(status)
    if not authenticated:
        public_status["operator"] = None
        public_status["accepted_credentials"] = []
    return {
        "status": "ok",
        "authenticated": authenticated,
        "registration_open": False,
        "user_initialized": True,
        "user_count": 1,
        "session_hours": session_hours,
        "user": operator,
        **public_status,
    }


@router.post("/login")
def login(request: Request, payload: dict[str, object] | None = Body(default=None)):
    config = get_admin_auth_config()
    if not bool(config.get("enabled")):
        operator = OperatorIdentity().as_dict()
        return {
            "status": "ok",
            "authenticated": True,
            "user": operator,
            "operator": operator,
        }
    expected = str(config.get("token") or "")
    if not expected:
        return JSONResponse(
            status_code=503,
            content={
                "status": "error",
                "error": "admin_token_missing",
                "authenticated": False,
                "message": "PROBIGA_ADMIN_TOKEN is required when authentication is enabled.",
            },
            headers={"Cache-Control": "no-store"},
        )
    client_ip = _client_ip(request)
    now = time.monotonic()
    retry_after = _login_lockout_remaining(client_ip, now)
    if retry_after > 0:
        return JSONResponse(
            status_code=429,
            content={
                "status": "error",
                "error": "too_many_login_attempts",
                "authenticated": False,
                "message": "登录失败次数过多，请稍后再试。",
            },
            headers={
                "Cache-Control": "no-store",
                "Retry-After": str(max(1, math.ceil(retry_after))),
            },
        )
    body = payload if isinstance(payload, dict) else {}
    supplied = str(body.get("token") or body.get("password") or "").strip()
    if not supplied or not secrets.compare_digest(supplied, expected):
        _record_login_failure(client_ip, now)
        return JSONResponse(
            status_code=401,
            content={
                "status": "error",
                "error": "invalid_credentials",
                "authenticated": False,
                "message": "令牌无效，请使用配置的 PROBIGA_ADMIN_TOKEN。",
            },
            headers={"Cache-Control": "no-store"},
        )
    _clear_login_failures(client_ip)
    return _session_response(request, expected)


@router.post("/refresh")
def refresh(request: Request):
    config = get_admin_auth_config()
    if not bool(config.get("enabled")):
        operator = OperatorIdentity().as_dict()
        return {"status": "ok", "authenticated": True, "user": operator, "operator": operator}
    expected = str(config.get("token") or "")
    if not expected or not is_request_authenticated(request):
        return JSONResponse(
            status_code=401,
            content={
                "status": "error",
                "error": "admin_token_required",
                "authenticated": False,
                "message": "会话已失效，请重新登录。",
            },
            headers={"Cache-Control": "no-store"},
        )
    return _session_response(request, expected)


@router.post("/logout")
def logout(request: Request):
    if is_request_authenticated(request):
        revoke_all_operator_sessions()
    response = JSONResponse(
        status_code=200,
        content={"status": "ok", "authenticated": False},
        headers={"Cache-Control": "no-store"},
    )
    response.delete_cookie(
        key=ADMIN_SESSION_COOKIE,
        path="/",
        samesite="lax",
        secure=_cookie_secure(request),
    )
    return response
