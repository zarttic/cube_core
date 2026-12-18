from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import RedirectResponse

from cube_web.services import auth_service, runtime_config
from cube_web.services.access_control import is_admin_role
from cube_web.services.api_errors import detail_code, detail_message, error_response, request_id_from_header
from cube_web.services.partition_microbatch import (
    VerifiedMicrobatchPrincipal,
    configured_capture,
    principal_from_verified_oauth,
)

logger = logging.getLogger(__name__)

PUBLIC_V1_PATHS = {"/v1/partition/schemas/import"}
# Reachable before login so browser errors are still reported; identity is optional there.
OPTIONAL_AUTH_V1_PATHS = {"/v1/client-errors"}


@dataclass(frozen=True)
class Actor:
    username: str
    role: str
    microbatch_principal: VerifiedMicrobatchPrincipal | None = None


def actor_from_payload(payload: dict[str, Any]) -> Actor:
    return Actor(
        username=str(payload.get("username") or payload.get("name") or payload.get("sub") or "authenticated-user"),
        role=str(payload.get("role") or payload.get("role_name") or payload.get("scope") or "普通用户"),
    )


def current_actor(request: Request) -> Actor:
    actor = getattr(request.state, "actor", None)
    if not isinstance(actor, Actor):
        raise HTTPException(status_code=401, detail="Actor identity is required")
    return actor


def require_admin(actor: Actor) -> Actor:
    if not is_admin_role(actor.role):
        raise HTTPException(status_code=403, detail="Administrator role is required")
    return actor


def create_auth_router() -> APIRouter:
    router = APIRouter(prefix="/api", tags=["auth"])

    @router.get("/config")
    def auth_config() -> dict[str, Any]:
        settings = auth_service.auth_settings()
        portal = runtime_config.portal_settings()
        return {
            "client_id": settings.client_id,
            "redirect_uri": settings.redirect_uri,
            "main_system_url": portal.main_system_url or settings.main_system_url,
            "auth_required": settings.required,
            "navigation": _navigation_items(),
        }

    @router.get("/auth/login")
    def auth_login(target: str = "/", redirect_uri: str | None = None) -> RedirectResponse:
        state = auth_service.encode_state(_safe_target_path(target), redirect_uri=redirect_uri)
        return RedirectResponse(
            url=auth_service.get_authorize_url(state=state, redirect_uri=redirect_uri),
            status_code=307,
        )

    @router.get("/callback")
    def auth_callback(code: str, state: str | None = None) -> dict:
        state_payload = auth_service.decode_state(state)
        token_response = auth_service.exchange_code_for_token(code, redirect_uri=state_payload.get("redirect_uri"))
        token = token_response.get("access_token") or token_response.get("token")
        if not token:
            raise HTTPException(status_code=502, detail="Auth service did not return access_token")
        return {
            "access_token": token,
            "token_type": token_response.get("token_type", "bearer"),
            "expires_in": token_response.get("expires_in"),
            "state": state,
        }

    @router.get("/verify")
    def auth_verify(authorization: str | None = Header(default=None)) -> dict:
        token = auth_service.bearer_token(authorization)
        payload = auth_service.verify_access_token(token)
        return {"valid": True, "sub": payload.get("sub")}

    @router.get("/me")
    def auth_me(authorization: str | None = Header(default=None)) -> dict:
        token = auth_service.bearer_token(authorization)
        return auth_service.user_info_from_token(token)

    @router.get("/auth/me")
    def auth_me_alias(authorization: str | None = Header(default=None)) -> dict:
        return auth_me(authorization)

    @router.post("/logout")
    def auth_logout(authorization: str | None = Header(default=None)) -> dict:
        token = auth_service.bearer_token(authorization) if authorization else None
        return auth_service.notify_logout(token)

    @router.post("/auth/logout")
    def auth_logout_alias(authorization: str | None = Header(default=None)) -> dict:
        return auth_logout(authorization)

    @router.get("/auth/verify")
    def auth_verify_alias(authorization: str | None = Header(default=None)) -> dict:
        return auth_verify(authorization)

    return router


def _navigation_items() -> list[dict[str, str]]:
    return runtime_config.navigation_items()


def _safe_target_path(target: str) -> str:
    value = str(target or "/").strip() or "/"
    if not value.startswith("/") or value.startswith("//"):
        return "/"
    return value


async def require_auth_for_api(request: Request, call_next):
    request_id_from_header(request)
    settings = auth_service.auth_settings()
    if request.url.path in PUBLIC_V1_PATHS:
        request.state.actor = Actor(username="system:public-import", role="service")
    elif request.url.path in OPTIONAL_AUTH_V1_PATHS:
        try:
            token = auth_service.bearer_token(request.headers.get("Authorization"))
            request.state.actor = actor_from_payload(auth_service.verify_access_token(token, settings))
        except Exception:
            # Client error reporting must work before login; identity is optional.
            request.state.actor = Actor(username="anonymous", role="anonymous")
    elif settings.required and request.url.path.startswith("/v1/"):
        try:
            token = auth_service.bearer_token(request.headers.get("Authorization"))
            payload = auth_service.verify_access_token(token, settings)
            actor = actor_from_payload(payload)
            capture = configured_capture()
            if capture is not None:
                principal = principal_from_verified_oauth(
                    payload, verified_role=actor.role, profile=capture, now=datetime.now(UTC),
                )
                if principal is not None:
                    actor = replace(actor, microbatch_principal=principal)
            request.state.actor = actor
        except HTTPException as exc:
            if exc.status_code >= 500:
                code = {502: "bad_gateway", 503: "service_unavailable"}.get(exc.status_code, "internal_error")
                message = {
                    502: "上游服务暂时不可用，请稍后重试",
                    503: "服务暂时不可用，请稍后重试",
                }.get(exc.status_code, "服务器内部错误，请稍后重试")
                logger.error(
                    "auth.upstream_failed status=%s path=%s code=%s",
                    exc.status_code,
                    request.url.path,
                    code,
                )
                return error_response(
                    request,
                    status_code=exc.status_code,
                    code=code,
                    message=message,
                    headers=exc.headers,
                )
            logger.warning(
                "auth.denied status=%s path=%s code=%s",
                exc.status_code,
                request.url.path,
                detail_code(exc.status_code, exc.detail),
            )
            return error_response(
                request,
                status_code=exc.status_code,
                code=detail_code(exc.status_code, exc.detail),
                message=detail_message(exc.detail, "认证失败"),
                detail=exc.detail,
                headers=exc.headers,
            )
    else:
        request.state.actor = Actor(username="local-development", role="admin")
    return await call_next(request)
