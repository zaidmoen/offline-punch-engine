"""Backend API. Called by the PowerSync SDK's uploadData() for EVERY queued client mutation (not only on conflicts),
by the existing Offline Clock Sync consumer (inbound adapter), and by admin tooling.

Write-result statuses (per op):
  ACCEPTED       committed now (exactly-once business effect)
  DUPLICATE      committed earlier (retry after lost response / concurrent duplicate); same stored result
  QUARANTINED    committed now (or earlier: "replayed": true) as a review record, NOT as attendance: the punch is
                 durably preserved in punch_review_queue (code = reason, review_id). Never retry. Sent only to
                 clients that send `X-Clock-Protocol: 2`; older clients get status REJECTED with the same code
                 plus "stored_for_review": true, which they already handle as permanent (no retry loop).
  REJECTED       permanent: never retry (validation, idempotency-key reuse, capture under another tenant).
                 "stored_for_review": false (or absent) means the server kept NO copy: the device must keep it.
  RETRY          transient contention: retry the same op later
  NOT_ATTEMPTED  an earlier op in the batch asked for RETRY; resend in order
HTTP 401 means refresh credentials; HTTP 503 means the database is unavailable (retry later).
Protocol contract (docs/postgres-powersync/protocol-and-acknowledgements.md):
  request  `X-Clock-Protocol: N` (absent = 1)
  response "protocol": the version THIS response was rendered with = min(N, server max);
           "server_protocol": the server's maximum. A client that requires protocol 2 must refuse (keep its queue)
           when "protocol" is missing or differs, e.g. when talking to a server older than capture support.
"""
from __future__ import annotations

import hmac
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

import psycopg
import psycopg_pool
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from .auth import AuthService, KeyRing, Unauthorized
from .clocks import ClockService, LostResponse
from .config import Settings
from .db import Database
from .domain import MAX_BATCH, Identity, iso
from .inbound import UnknownMessage, apply_message
from .outbox import LogPublisher, RelayThread, SnsPublisher, relay_once

log = logging.getLogger("clockapi")

UPLOAD_PROTOCOL = 2


def client_protocol(header: str | None) -> int:
    try:
        return max(1, int(header)) if header else 1
    except ValueError:
        return 1


def render_result(result: dict, protocol: int) -> dict:
    """Stored results are canonical (QUARANTINED). Protocol-1 clients treat unknown statuses as "retry", which would
    loop forever, so they see QUARANTINED as REJECTED (+ stored_for_review: true): permanent, as before."""
    if protocol >= 2 or result.get("status") != "QUARANTINED":
        return result
    return {**result, "status": "REJECTED"}


class UploadRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")  # a client-supplied tenant_id/location_id is rejected outright
    ops: list[dict[str, Any]] = Field(min_length=1, max_length=MAX_BATCH)


class EnrollRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enrollment_code: str = Field(min_length=8, max_length=128)
    device_label: str = Field(min_length=1, max_length=64)
    # Client-generated, persisted before the first attempt; makes a lost response recoverable (R4). Optional.
    enrollment_request_id: UUID | None = None


class RefreshRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    refresh_token: str = Field(min_length=10, max_length=256)


class EnrollmentCodeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tenant_id: str
    location_id: str
    ttl_seconds: int = Field(default=3600, ge=60, le=7 * 24 * 3600)


class ResolveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    value: datetime


class InboundRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    message_id: str = Field(min_length=1, max_length=128)
    body: dict[str, Any]


def create_app(settings: Settings | None = None, db: Database | None = None, keys: KeyRing | None = None,
               publisher=None) -> FastAPI:
    settings = settings or Settings.from_env()
    db = db or Database(settings.database_url)
    keys = keys or KeyRing.from_dir(settings.key_dir)
    publisher = publisher or (SnsPublisher(settings.sns_topic_arns, endpoint_url=settings.aws_endpoint_url)
                              if settings.sns_topic_arns else LogPublisher())
    auth = AuthService(settings, db, keys)
    clocks = ClockService(settings, db)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        db.open()
        relay = None
        if settings.outbox_relay_interval_seconds > 0:
            relay = RelayThread(db, publisher, settings.outbox_relay_interval_seconds)
            relay.start()
        yield
        if relay:
            relay.stop_event.set()
        db.close()

    app = FastAPI(title="Offline punch clock API (PostgreSQL + PowerSync POC, synthetic)", lifespan=lifespan)
    app.state.db, app.state.auth, app.state.clocks, app.state.publisher = db, auth, clocks, publisher

    @app.exception_handler(Unauthorized)
    async def _unauthorized(_: Request, exc: Unauthorized):
        return JSONResponse(status_code=401, content={"code": exc.code},
                            headers={"WWW-Authenticate": f'Bearer error="{exc.code}"'})

    @app.exception_handler(psycopg.OperationalError)
    @app.exception_handler(psycopg_pool.PoolTimeout)
    async def _db_down(_: Request, exc: Exception):
        log.warning("database unavailable: %s", exc)
        return JSONResponse(status_code=503, content={"code": "database_unavailable"}, headers={"Retry-After": "5"})

    @app.exception_handler(LostResponse)
    async def _lost(_: Request, __: LostResponse):
        return JSONResponse(status_code=503, content={"code": "simulated_lost_response_after_commit"})

    def identity(authorization: str | None = Header(default=None)) -> Identity:
        if not authorization or not authorization.startswith("Bearer "):
            raise Unauthorized("token_missing")
        return auth.verify(authorization[7:])

    def admin(x_admin_key: str | None = Header(default=None)) -> None:
        # Stand-in for IAM-authenticated internal callers (diagram: "Authorization: IAM Based, source: SYSTEM").
        if not x_admin_key or not hmac.compare_digest(x_admin_key, settings.admin_api_key):
            raise HTTPException(403, "admin key required")

    @app.get("/health")
    def health():
        ok = db.ping()
        return JSONResponse({"database": "ok" if ok else "unavailable"}, status_code=200 if ok else 503)

    @app.get("/.well-known/jwks.json")
    def jwks():
        return keys.jwks()

    # ------------------------------------------------------------------ auth
    @app.post("/v1/auth/enroll", status_code=201)
    def enroll(body: EnrollRequest):
        rid = str(body.enrollment_request_id) if body.enrollment_request_id else None
        device_id, tokens = auth.enroll(body.enrollment_code, body.device_label, rid)
        return {"device_id": device_id, **tokens.as_dict()}

    @app.post("/v1/auth/refresh")
    def refresh(body: RefreshRequest):
        return auth.refresh(body.refresh_token).as_dict()

    @app.get("/v1/me")
    def me(ident: Identity = Depends(identity)):
        return ident.__dict__

    # ------------------------------------------------------------------ write path (PowerSync uploadData target)
    @app.post("/v1/clock/upload")
    def upload(body: UploadRequest, ident: Identity = Depends(identity),
               x_debug_fault: str | None = Header(default=None), x_clock_protocol: str | None = Header(default=None)):
        fault = x_debug_fault if settings.fault_injection else None
        protocol = min(client_protocol(x_clock_protocol), UPLOAD_PROTOCOL)   # negotiated, echoed below
        results = clocks.apply_batch(ident, body.ops, fault=fault)
        return {"results": [render_result(r, protocol) for r in results], "server_time": iso(clocks.now()),
                "protocol": protocol, "server_protocol": UPLOAD_PROTOCOL}

    # ------------------------------------------------------------------ internal / admin
    @app.post("/v1/admin/enrollment-codes", dependencies=[Depends(admin)], status_code=201)
    def enrollment_code(body: EnrollmentCodeRequest):
        try:
            return {"enrollment_code": auth.create_enrollment_code(body.tenant_id, body.location_id, body.ttl_seconds)}
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/v1/admin/sessions/{sid}/revoke", dependencies=[Depends(admin)])
    def revoke_session(sid: str):
        if not auth.revoke_session(sid):
            raise HTTPException(404, "session not found")
        return {"revoked": sid}

    @app.post("/v1/admin/tenants/{tenant}/devices/{device}/revoke", dependencies=[Depends(admin)])
    def revoke_device(tenant: str, device: str):
        if not auth.revoke_device(tenant, device):
            raise HTTPException(404, "device not found")
        return {"revoked": device}

    @app.post("/v1/admin/tenants/{tenant}/conflicts/{conflict_id}/resolve", dependencies=[Depends(admin)])
    def resolve(tenant: str, conflict_id: str, body: ResolveRequest):
        try:
            return clocks.resolve_conflict(tenant, conflict_id, body.value)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from exc
        except (ValueError, psycopg.errors.CheckViolation) as exc:
            raise HTTPException(409, str(exc).splitlines()[0]) from exc

    @app.post("/v1/internal/offline-clock-sync", dependencies=[Depends(admin)])
    def inbound(body: InboundRequest):
        try:
            return {"result": apply_message(db, body.message_id, body.body)}
        except (UnknownMessage, KeyError) as exc:
            raise HTTPException(400, f"unsupported message: {exc}") from exc

    @app.post("/v1/admin/outbox/relay", dependencies=[Depends(admin)])
    def relay():
        return {"published": relay_once(db, publisher)}

    @app.get("/v1/admin/tenants/{tenant}/punches", dependencies=[Depends(admin)])
    def punches(tenant: str, ids: str):
        """Verification aid for the demos: authoritative rows for the given punch ids (count proves exactly-once)."""
        wanted = [i for i in ids.split(",") if i][:200]
        with db.connection() as conn:
            found = conn.execute("SELECT id, employee_id, punch_type, outcome, actual_clock_id, device_id FROM punches "
                                 "WHERE tenant_id=%s AND id = ANY(%s)", (tenant, wanted)).fetchall()
            ops = conn.execute("SELECT count(*) AS n FROM processed_ops p JOIN punches x ON x.op_id = p.op_id "
                               "AND x.tenant_id = p.tenant_id WHERE x.id = ANY(%s)", (wanted,)).fetchone()["n"]
        return {"punches": found, "processed_ops": ops}

    @app.get("/v1/admin/tenants/{tenant}/punch-reviews", dependencies=[Depends(admin)])
    def punch_reviews(tenant: str, status: str = "NEEDS_REVIEW", limit: int = 50):
        """Review queue of one tenant (C1). Read-only here: resolution is a later phase."""
        with db.connection() as conn:
            found = conn.execute(
                "SELECT id, device_id, upload_location_id, capture_tenant_id, capture_location_id, capture_device_id, "
                "op_id, punch_id, employee_ref, punch_type, device_seq, device_time, received_at, reason, "
                "review_status FROM punch_review_queue WHERE tenant_id=%s AND review_status=%s "
                "ORDER BY received_at LIMIT %s", (tenant, status, min(limit, 500))).fetchall()
        return {"reviews": found}

    @app.get("/v1/admin/outbox", dependencies=[Depends(admin)])
    def outbox(limit: int = 50):
        with db.connection() as conn:
            rows = conn.execute("SELECT id, topic, message_code, dedup_key, payload, published_at FROM outbox "
                                "ORDER BY id DESC LIMIT %s", (min(limit, 500),)).fetchall()
        return {"messages": rows}

    return app
