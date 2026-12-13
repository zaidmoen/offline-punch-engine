"""HTTP API: authentication, sync push/pull, and admin/operations endpoints.

Stage semantics returned to clients (never conflated):
  APPLIED / DUPLICATE  -> authoritative write committed in DynamoDB (durable, idempotent)
  projected (optional) -> row visible in the PostgreSQL projection (Option B only)
  client replication   -> observed by the client when a pull (or PowerSync stream) returns it
"""
from __future__ import annotations

import hmac
import time
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from .auth import AuthService, KeyRing
from .config import Settings
from .domain import MAX_BATCH, Identity, iso
from .projection import Projector
from .reconcile import reconcile, status
from .store import Store, Unauthorized


class PushRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")  # a client-supplied tenant_id is rejected outright
    ops: list[dict[str, Any]] = Field(max_length=MAX_BATCH)


class EnrollRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enrollment_code: str = Field(min_length=8, max_length=128)
    device_label: str = Field(min_length=1, max_length=64)


class RefreshRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    refresh_token: str = Field(min_length=10, max_length=256)


class EnrollmentCodeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tenant_id: str
    location_id: str
    device_kind: str = "kiosk"
    employee_id: str | None = None
    ttl_seconds: int = Field(default=3600, ge=60, le=7 * 24 * 3600)


def create_app(settings: Settings | None = None, store: Store | None = None, keys: KeyRing | None = None,
               projector: Projector | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    store = store or Store(settings)
    keys = keys or KeyRing.from_dir(settings.key_dir)
    if projector is None and settings.projection_dsn:
        projector = Projector(settings.projection_dsn)
    auth = AuthService(settings, store, keys)
    app = FastAPI(title="Offline punch clock POC (synthetic)")
    app.state.store, app.state.auth, app.state.projector = store, auth, projector

    @app.exception_handler(Unauthorized)
    async def _unauthorized(_: Request, exc: Unauthorized):
        return JSONResponse(status_code=401, content={"code": exc.code},
                            headers={"WWW-Authenticate": f'Bearer error="{exc.code}"'})

    def identity(authorization: str | None = Header(default=None)) -> Identity:
        if not authorization or not authorization.startswith("Bearer "):
            raise Unauthorized("token_missing")
        return auth.verify(authorization[7:])

    def admin(x_admin_key: str | None = Header(default=None)) -> None:
        if not x_admin_key or not hmac.compare_digest(x_admin_key, settings.admin_api_key):
            raise HTTPException(403, "admin key required")

    @app.get("/health")
    def health():
        out = {"dynamodb": "unknown", "projection": "disabled"}
        try:
            store.db.describe_table(TableName=settings.table)
            out["dynamodb"] = "ok"
        except Exception:
            out["dynamodb"] = "unavailable"
        if projector:
            try:
                with projector.connect() as conn:
                    conn.execute("SELECT 1")
                out["projection"] = "ok"
            except Exception:
                out["projection"] = "unavailable"
        code = 200 if out["dynamodb"] == "ok" else 503
        return JSONResponse(out, status_code=code)

    @app.get("/.well-known/jwks.json")
    def jwks():
        return keys.jwks()

    # ------------------------------------------------------------------ auth
    @app.post("/v1/auth/enroll", status_code=201)
    def enroll(body: EnrollRequest):
        device_id, tokens = auth.enroll(body.enrollment_code, body.device_label)
        return {"device_id": device_id, **tokens.as_dict()}

    @app.post("/v1/auth/refresh")
    def refresh(body: RefreshRequest):
        return auth.refresh(body.refresh_token).as_dict()

    @app.get("/v1/me")
    def me(ident: Identity = Depends(identity)):
        return ident.__dict__

    # ------------------------------------------------------------------ sync
    @app.post("/v1/sync/push")
    def push(body: PushRequest, ident: Identity = Depends(identity),
             wait_projection_ms: int = Query(default=0, ge=0, le=10000)):
        results = store.push(ident, body.ops)
        if wait_projection_ms and projector:
            pending = {r["punch_id"] for r in results if r["status"] in ("APPLIED", "DUPLICATE")}
            deadline = time.monotonic() + wait_projection_ms / 1000
            seen: set[str] = set()
            while True:
                seen |= projector.is_projected(sorted(pending - seen))
                if seen >= pending or time.monotonic() >= deadline:
                    break
                time.sleep(0.05)
            for r in results:
                if r["status"] in ("APPLIED", "DUPLICATE"):
                    r["projected"] = r["punch_id"] in seen
        return {"results": results, "server_time": iso(store.clock())}

    @app.get("/v1/sync/pull")
    def pull(cursor: int = Query(default=0, ge=0), limit: int = Query(default=200, ge=1, le=500),
             ident: Identity = Depends(identity)):
        return store.pull(ident, cursor, limit)

    # ------------------------------------------------------------------ admin / operations
    @app.post("/v1/admin/enrollment-codes", dependencies=[Depends(admin)], status_code=201)
    def enrollment_code(body: EnrollmentCodeRequest):
        try:
            code = auth.create_enrollment_code(body.tenant_id, body.location_id, body.device_kind,
                                               body.employee_id, body.ttl_seconds)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        return {"enrollment_code": code}

    @app.post("/v1/admin/sessions/{sid}/revoke", dependencies=[Depends(admin)])
    def revoke_session(sid: str):
        auth.revoke_session(sid)
        return {"revoked": sid}

    @app.post("/v1/admin/tenants/{tenant}/devices/{device}/revoke", dependencies=[Depends(admin)])
    def revoke_device(tenant: str, device: str):
        store.set_device_status(tenant, device, "revoked")
        return {"revoked": device}

    @app.get("/v1/admin/projection/status", dependencies=[Depends(admin)])
    def projection_status():
        if not projector:
            raise HTTPException(404, "projection disabled")
        return status(store, projector)

    @app.post("/v1/admin/projection/reconcile", dependencies=[Depends(admin)])
    def projection_reconcile(repair: bool = False):
        if not projector:
            raise HTTPException(404, "projection disabled")
        return reconcile(store, projector, repair=repair)

    return app
