# -*- coding: utf-8 -*-
"""Single-operator authentication status and optional cookie session exchange."""
from __future__ import annotations

from datetime import datetime, timezone
import secrets

from fastapi import APIRouter, Body, Request
from fastapi.responses import JSONResponse

from server.api.admin_auth import (
    ADMIN_SESSION_COOKIE,
    OperatorIdentity,
    admin_auth_status,
    is_request_authenticated,
    issue_operator_session_cookie_value,
)
from server.common.config import get_account_auth_config, get_admin_auth_config


router = APIRouter(prefix="/auth", tags=["auth"])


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
    operator = status["operator"]
    session_hours = int(get_account_auth_config().get("session_hours") or 24) if status["enabled"] else 0
    return {
        "status": "ok",
        "authenticated": authenticated,
        "registration_open": False,
        "user_initialized": True,
        "user_count": 1,
        "session_hours": session_hours,
        "user": operator if authenticated else None,
        **status,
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
    body = payload if isinstance(payload, dict) else {}
    supplied = str(body.get("token") or body.get("password") or "").strip()
    if not supplied or not secrets.compare_digest(supplied, expected):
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
