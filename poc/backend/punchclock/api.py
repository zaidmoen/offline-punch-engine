"""HTTP adapter: authentication, sync push/pull, change notifications, and operations endpoints.

Stage semantics returned to clients (never conflated):
  APPLIED / DUPLICATE  -> authoritative write committed in DynamoDB (durable, idempotent)
  projected (optional) -> row visible in the PostgreSQL projection (Option B only)
  client replication   -> observed by the client when a pull (or PowerSync stream) returns it

Every request runs inside a W3C trace context (incoming `traceparent` or a new one), echoed in
the `traceparent` response header and attached to every log line and stored on new op records.
"""
from __future__ import annotations

import asyncio
import hmac
import json
import logging
import time
from typing import Any

import jwt
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, Response, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, ConfigDict, Field

from .auth import AuthService, KeyRing
from .config import Settings
from .domain import MAX_BATCH, Identity, iso
from .errors import BackendUnavailable
from .notifications import HubFull, NotificationHub
from .observability import Metrics, Stopwatch, TraceContext, configure_logging, current_trace, log_event
from .projection import Projector
from .ratelimit import RateLimiter
from .reconcile import reconcile, status
from .service import SyncService
from .store import ContentionPolicy, Store, Unauthorized

log = logging.getLogger("punchclock.api")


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


class StoreObserverMetrics:
    def __init__(self, metrics: Metrics):
        self.metrics = metrics

    def contention_retry(self) -> None:
        self.metrics.contention_retries.inc()


def create_app(settings: Settings | None = None, store: Store | None = None, keys: KeyRing | None = None,
               projector: Projector | None = None, metrics: Metrics | None = None,
               hub: NotificationHub | None = None) -> FastAPI:
    configure_logging()
    settings = settings or Settings.from_env()
    metrics = metrics or Metrics()
    contention = ContentionPolicy(settings.contention_max_attempts, settings.contention_base_ms / 1000,
                                  settings.contention_cap_ms / 1000)
    store = store or Store(settings, contention=contention, batch_reads=settings.batch_reads)
    store.observer = store.observer or StoreObserverMetrics(metrics)
    keys = keys or KeyRing.from_dir(settings.key_dir)
    if projector is None and settings.projection_dsn:
        projector = Projector(settings.projection_dsn)
    hub = hub or NotificationHub(settings.sse_max_subscribers, metrics)
    auth = AuthService(settings, store, keys)
    sync = SyncService(store, metrics, hub, projector)
    push_limit = RateLimiter(settings.push_rate_per_second, settings.push_burst)
    pull_limit = RateLimiter(settings.pull_rate_per_second, settings.pull_burst)
    app = FastAPI(title="Offline punch clock POC (synthetic)")
    app.state.store, app.state.auth, app.state.projector = store, auth, projector
    app.state.metrics, app.state.hub, app.state.sync = metrics, hub, sync

    # ------------------------------------------------------------------ cross-cutting middleware
    @app.middleware("http")
    async def trace_and_measure(request: Request, call_next):
        trace = TraceContext.from_header(request.headers.get("traceparent"))
        token = current_trace.set(trace)
        watch = Stopwatch()
        try:
            if request.method in ("POST", "PUT", "PATCH"):
                length = request.headers.get("content-length")
                if "transfer-encoding" in request.headers or (length is not None and not length.isdigit()):
                    # chunked bodies have no declared size to check before reading: refuse them
                    response: Response = JSONResponse({"code": "length_required"}, status_code=411)
                elif length is not None and int(length) > settings.max_body_bytes:
                    response = JSONResponse({"code": "payload_too_large"}, status_code=413)
                else:
                    response = await call_next(request)
            else:
                response = await call_next(request)
            route = getattr(request.scope.get("route"), "path", "unmatched")
            metrics.http_requests.labels(route, request.method, str(response.status_code)).inc()
            if route != "/v1/sync/events":  # streams are long-lived; their duration is not latency
                metrics.http_latency.labels(route).observe(watch.seconds())
            response.headers["traceparent"] = trace.header()
            if route not in ("/health", "/metrics"):
                log_event(log, "http", method=request.method, route=route, status=response.status_code,
                          duration_ms=round(watch.seconds() * 1000, 1))
            return response
        finally:
            current_trace.reset(token)

    @app.exception_handler(Unauthorized)
    async def _unauthorized(_: Request, exc: Unauthorized):
        metrics.auth_failures.labels(exc.code).inc()
        return JSONResponse(status_code=401, content={"code": exc.code},
                            headers={"WWW-Authenticate": f'Bearer error="{exc.code}"'})

    @app.exception_handler(BackendUnavailable)
    async def _unavailable(_: Request, exc: BackendUnavailable):
        metrics.backend_errors.labels(exc.kind).inc()
        return JSONResponse(status_code=503, content={"code": "backend_unavailable", "kind": exc.kind},
                            headers={"Retry-After": str(exc.retry_after_seconds)})

    def bearer_token(authorization: str | None) -> str:
        if not authorization or not authorization.startswith("Bearer "):
            raise Unauthorized("token_missing")
        return authorization[7:]

    def identity(authorization: str | None = Header(default=None)) -> Identity:
        return auth.verify(bearer_token(authorization))

    def admin(x_admin_key: str | None = Header(default=None)) -> None:
        if not x_admin_key or not hmac.compare_digest(x_admin_key, settings.admin_api_key):
            raise HTTPException(403, "admin key required")

    def limited(limiter: RateLimiter, route: str, ident: Identity) -> None:
        wait = limiter.acquire((route, ident.tenant_id, ident.device_id))
        if wait:
            metrics.rate_limited.labels(route).inc()
            raise HTTPException(429, {"code": "rate_limited"},
                                headers={"Retry-After": str(RateLimiter.retry_after(wait))})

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

    @app.get("/metrics")
    def prometheus(authorization: str | None = Header(default=None)):
        if settings.metrics_token and not hmac.compare_digest(authorization or "",
                                                              "Bearer " + settings.metrics_token):
            raise HTTPException(403, "metrics token required")
        return Response(generate_latest(metrics.registry), media_type=CONTENT_TYPE_LATEST)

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
        limited(push_limit, "push", ident)
        trace = current_trace.get() or TraceContext.from_header(None)
        results = sync.push(ident, body.ops, trace, wait_projection_ms)
        return {"results": results, "server_time": iso(store.clock())}

    @app.get("/v1/sync/pull")
    def pull(cursor: int = Query(default=0, ge=0), limit: int = Query(default=200, ge=1, le=500),
             ident: Identity = Depends(identity)):
        limited(pull_limit, "pull", ident)
        return sync.pull(ident, cursor, limit)

    @app.get("/v1/sync/events")
    async def events(request: Request, authorization: str | None = Header(default=None)):
        """Server-Sent Events: `changed` carries only the feed revision. The token is accepted in
        the Authorization header only (never in the URL, which proxies and logs record)."""
        token = bearer_token(authorization)
        ident = await run_in_threadpool(auth.verify, token)
        limited(pull_limit, "events", ident)
        expires_at = jwt.decode(token, options={"verify_signature": False})["exp"]
        head = await run_in_threadpool(store.head_rev, ident.tenant_id, ident.location_id)
        try:
            sub = hub.subscribe(ident, head, asyncio.get_running_loop())
        except HubFull:
            metrics.backend_errors.labels("subscribers_full").inc()
            return JSONResponse({"code": "too_many_subscribers"}, status_code=503, headers={"Retry-After": "30"})
        log_event(log, "subscribe", device_id=ident.device_id, tenant_id=ident.tenant_id,
                  location_id=ident.location_id, head_rev=head)

        def frame(event: str, data: dict, rev: int | None = None) -> str:
            head_line = f"id: {rev}\n" if rev is not None else ""
            return f"{head_line}event: {event}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"

        async def stream():
            try:
                yield f"retry: {settings.sse_reconnect_ms}\n" + frame("hello", {"rev": head}, head)
                while True:
                    if await request.is_disconnected():
                        return
                    if time.time() >= expires_at:
                        yield frame("reauth", {"code": "token_expired"})
                        return
                    timeout = min(settings.sse_heartbeat_seconds, max(0.1, expires_at - time.time()))
                    rev = await sub.next(timeout)
                    if sub.closed_reason:
                        yield frame("closed", {"code": sub.closed_reason})
                        return
                    if rev is None:  # heartbeat: also re-check revocation, like every request does
                        try:
                            await run_in_threadpool(auth.verify, token)
                        except Unauthorized as exc:
                            metrics.auth_failures.labels(exc.code).inc()
                            yield frame("reauth", {"code": exc.code})
                            return
                        yield ": keepalive\n\n"
                        continue
                    folded = sub.take_folded()
                    if folded:
                        metrics.notifications_coalesced.inc(folded)
                    metrics.notifications_sent.inc()
                    yield frame("changed", {"rev": rev}, rev)
            finally:
                hub.unsubscribe(sub)

        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})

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
        hub.disconnect_device(tenant, device, "device_revoked")
        return {"revoked": device}

    @app.get("/v1/admin/tenants/{tenant}/devices/{device}", dependencies=[Depends(admin)])
    def device_diagnostics(tenant: str, device: str):
        d = store.device(tenant, device)
        if not d:
            raise HTTPException(404, "unknown device")
        return {k: d.get(k) for k in ("device_id", "location_id", "device_kind", "status", "last_seq")}

    @app.get("/v1/admin/tenants/{tenant}/ops/{op_id}", dependencies=[Depends(admin)])
    def op_diagnostics(tenant: str, op_id: str):
        """Trace one operation across stages without exposing employee identifiers."""
        op = store.op_record(tenant, op_id)
        if not op:
            return {"op_id": op_id, "stage": "NOT_RECEIVED"}
        result = op["result"]
        out: dict[str, Any] = {"op_id": op_id, "status": result["status"], "code": result.get("code"),
                               "device_id": op.get("device_id"), "received_at": op.get("created_at"),
                               "trace_id": op.get("trace_id"), "rev": result.get("rev"), "stage": "REJECTED"}
        if result["status"] == "APPLIED":
            punch = store.get(f"PUNCH#{tenant}#{result['punch_id']}", "PUNCH")
            location = punch["location_id"] if punch else None
            journal = store.journal_item(tenant, location, result["rev"]) if location else None
            out.update(stage="COMMITTED", location_id=location, journal_present=journal is not None,
                       flags=result.get("flags"))
            if projector:
                try:
                    out["projected"] = bool(projector.is_projected([result["punch_id"]]))
                except Exception:  # noqa: BLE001 - Option B stage is optional; never fail the diagnosis
                    out["projected"], out["projection"] = None, "unavailable"
        return out

    @app.get("/v1/admin/integrity", dependencies=[Depends(admin)])
    def journal_integrity():
        feeds = [store.journal_gaps(t, loc) for t, loc, _ in store.feeds()]
        bad = [f for f in feeds if not f["ok"]]
        metrics.reconcile_mismatches.labels("journal_gap").set(len(bad))
        return {"feeds_checked": len(feeds), "feeds_with_gaps": len(bad), "feeds": bad}

    @app.get("/v1/admin/projection/status", dependencies=[Depends(admin)])
    def projection_status():
        if not projector:
            raise HTTPException(404, "projection disabled")
        return status(store, projector)

    @app.post("/v1/admin/projection/reconcile", dependencies=[Depends(admin)])
    def projection_reconcile(repair: bool = False):
        if not projector:
            raise HTTPException(404, "projection disabled")
        report = reconcile(store, projector, repair=repair)
        for kind in ("missing", "unexpected", "conflicting"):
            metrics.reconcile_mismatches.labels(kind).set(report[f"{kind}_total"])
        return report

    return app
