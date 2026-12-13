"""Device authentication lifecycle: enrollment, short-lived access JWTs, rotating refresh tokens,
revocation and verification.

* Access token: RS256 JWT, `kid` header, 10 min default. Accepted by the write API and (same
  audience / JWKS) by a PowerSync service. Claims carry tenant/org/location/device identity; the
  server never accepts those identifiers from request bodies.
* Refresh token: opaque `<session_id>.<secret>`, only its SHA-256 is stored. Rotated on every use.
  Re-use of an already-rotated token outside a short grace window revokes the whole session
  (stolen-token detection). The grace window tolerates a lost refresh response.
* Revocation: the API checks session and device status on every request. A PowerSync service only
  sees the JWT, so for the sync stream revocation is bounded by the access-token lifetime.
In production the enrollment step is replaced by the company's existing identity provider (see
docs/authentication-flow.md); the rest is unchanged.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from dataclasses import dataclass
from pathlib import Path

import jwt
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from .config import Settings
from .domain import ID_PATTERN, Identity
from .store import Store, Unauthorized, _put, enc

import re

_ID = re.compile(ID_PATTERN)


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


class KeyRing:
    """Signing keys. Newest key signs; all keys are published in the JWKS so rotation is seamless."""

    def __init__(self, keys: list[rsa.RSAPrivateKey]):
        if not keys:
            raise ValueError("at least one key required")
        self.keys = keys
        self.by_kid = {self.kid(k): k for k in keys}

    @staticmethod
    def generate() -> "KeyRing":
        return KeyRing([rsa.generate_private_key(public_exponent=65537, key_size=2048)])

    @staticmethod
    def from_dir(path: str) -> "KeyRing":
        d = Path(path)
        d.mkdir(parents=True, exist_ok=True)
        files = sorted(d.glob("*.pem"))
        if not files:  # local development only: generated, never committed (.gitignore)
            key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            target = d / f"{int(time.time())}.pem"
            target.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                                 serialization.NoEncryption()))
            files = [target]
        keys = [serialization.load_pem_private_key(f.read_bytes(), password=None) for f in files]
        return KeyRing(list(reversed(keys)))  # newest first

    @staticmethod
    def kid(key: rsa.RSAPrivateKey) -> str:
        der = key.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
        return base64.urlsafe_b64encode(hashlib.sha256(der).digest()[:12]).decode().rstrip("=")

    @property
    def signing(self) -> tuple[str, rsa.RSAPrivateKey]:
        return self.kid(self.keys[0]), self.keys[0]

    def jwks(self) -> dict:
        out = []
        for kid, key in self.by_kid.items():
            jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(key.public_key()))
            out.append({**jwk, "kid": kid, "alg": "RS256", "use": "sig"})
        return {"keys": out}


@dataclass(frozen=True)
class TokenPair:
    access_token: str
    refresh_token: str
    expires_in: int
    token_type: str = "Bearer"

    def as_dict(self) -> dict:
        return {"access_token": self.access_token, "refresh_token": self.refresh_token,
                "expires_in": self.expires_in, "token_type": self.token_type}


class AuthService:
    def __init__(self, settings: Settings, store: Store, keys: KeyRing, now=time.time):
        self.s, self.store, self.keys, self.now = settings, store, keys, now

    # ------------------------------------------------------------ enrollment (admin + device)
    def create_enrollment_code(self, tenant: str, location: str, kind: str = "kiosk",
                               employee_id: str | None = None, ttl_seconds: int = 3600) -> str:
        loc = self.store.location(tenant, location)
        if not loc:
            raise ValueError("unknown location")
        if kind not in ("kiosk", "personal") or (kind == "personal") != bool(employee_id):
            raise ValueError("personal devices require exactly one employee")
        code = secrets.token_urlsafe(18)
        self.store.put({"pk": "ENROLL#" + _sha(code), "sk": "ENROLL", "kind": "enrollment", "tenant_id": tenant,
                        "org_id": loc["org_id"], "location_id": location, "device_kind": kind,
                        "employee_id": employee_id, "expires_at": int(self.now()) + ttl_seconds, "used": False})
        return code

    def enroll(self, code: str, device_label: str) -> tuple[str, TokenPair]:
        enrollment = self.store.get("ENROLL#" + _sha(code), "ENROLL")
        now = int(self.now())
        if not enrollment or enrollment["used"] or enrollment["expires_at"] < now:
            raise Unauthorized("enrollment_invalid")
        device_id = "dev_" + secrets.token_hex(8)
        sid, secret = secrets.token_hex(12), secrets.token_urlsafe(32)
        t = self.s.table
        items = [
            {"Update": {"TableName": t, "Key": enc({"pk": enrollment["pk"], "sk": "ENROLL"}),
                        "UpdateExpression": "SET used = :t, device_id = :d",
                        "ConditionExpression": "used = :f AND expires_at >= :now",
                        "ExpressionAttributeValues": enc({":t": True, ":f": False, ":d": device_id, ":now": now})}},
            _put({"pk": f"TENANT#{enrollment['tenant_id']}", "sk": f"DEVICE#{device_id}", "kind": "device",
                  "tenant_id": enrollment["tenant_id"], "org_id": enrollment["org_id"],
                  "location_id": enrollment["location_id"], "device_kind": enrollment["device_kind"],
                  "employee_id": enrollment.get("employee_id"), "label": device_label[:64],
                  "status": "active", "last_seq": 0, "created_at": now}, "attribute_not_exists(pk)", table=t),
            _put(self._session_item(sid, enrollment["tenant_id"], device_id, _sha(secret), now),
                 "attribute_not_exists(pk)", table=t),
        ]
        try:
            self.store.db.transact_write_items(TransactItems=items)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "TransactionCanceledException":
                raise Unauthorized("enrollment_invalid") from exc
            raise
        return device_id, self._tokens(self.store.device(enrollment["tenant_id"], device_id), sid, secret)

    def _session_item(self, sid: str, tenant: str, device: str, current_hash: str, now: int) -> dict:
        return {"pk": f"SESSION#{sid}", "sk": "SESSION", "kind": "session", "tenant_id": tenant, "device_id": device,
                "current_hash": current_hash, "previous_hash": "-", "rotated_at": now, "generation": 1,
                "expires_at": now + self.s.refresh_ttl_seconds, "revoked": False}

    # ------------------------------------------------------------ refresh / revoke
    def refresh(self, refresh_token: str) -> TokenPair:
        sid, _, secret = refresh_token.partition(".")
        if not sid or not secret or not re.fullmatch(r"[0-9a-f]{24}", sid):
            raise Unauthorized("refresh_invalid")
        session = self.store.get(f"SESSION#{sid}", "SESSION")
        now = int(self.now())
        if not session or session["revoked"] or session["expires_at"] < now:
            raise Unauthorized("refresh_invalid")
        presented = _sha(secret)
        if hmac.compare_digest(presented, session["current_hash"]):
            expected = presented
        elif hmac.compare_digest(presented, session["previous_hash"]):
            if now - session["rotated_at"] > self.s.refresh_grace_seconds:
                self.revoke_session(sid, reason="refresh_token_reuse")
                raise Unauthorized("refresh_reused")
            expected = session["current_hash"]  # lost-response retry: rotate again from the newest state
        else:
            raise Unauthorized("refresh_invalid")
        new_secret = secrets.token_urlsafe(32)
        try:
            self.store.db.update_item(
                TableName=self.s.table, Key=enc({"pk": f"SESSION#{sid}", "sk": "SESSION"}),
                UpdateExpression="SET current_hash = :n, previous_hash = :p, rotated_at = :now, generation = generation + :one",
                ConditionExpression="current_hash = :e AND revoked = :f",
                ExpressionAttributeValues=enc({":n": _sha(new_secret), ":p": expected, ":now": now, ":one": 1,
                                               ":e": expected, ":f": False}))
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise Unauthorized("refresh_invalid") from exc  # concurrent refresh; client retries once
            raise
        device = self.store.device(session["tenant_id"], session["device_id"])
        if not device or device["status"] != "active":
            raise Unauthorized("device_revoked")
        return self._tokens(device, sid, new_secret)

    def revoke_session(self, sid: str, reason: str = "admin") -> None:
        self.store.db.update_item(TableName=self.s.table, Key=enc({"pk": f"SESSION#{sid}", "sk": "SESSION"}),
                                  UpdateExpression="SET revoked = :t, revoked_reason = :r",
                                  ConditionExpression="attribute_exists(pk)",
                                  ExpressionAttributeValues=enc({":t": True, ":r": reason}))

    # ------------------------------------------------------------ tokens
    def _tokens(self, device: dict, sid: str, secret: str) -> TokenPair:
        now = int(self.now())
        kid, key = self.keys.signing
        claims = {"iss": self.s.issuer, "aud": self.s.audience, "sub": device["sk"].split("#", 1)[1],
                  "iat": now, "nbf": now - 5, "exp": now + self.s.access_ttl_seconds,
                  "jti": secrets.token_hex(8), "sid": sid, "tenant_id": device["tenant_id"],
                  "org_id": device["org_id"], "location_id": device["location_id"],
                  "device_kind": device["device_kind"]}
        if device.get("employee_id"):
            claims["employee_id"] = device["employee_id"]
        token = jwt.encode(claims, key, algorithm="RS256", headers={"kid": kid})
        return TokenPair(token, f"{sid}.{secret}", self.s.access_ttl_seconds)

    def verify(self, token: str, check_revocation: bool = True) -> Identity:
        try:
            header = jwt.get_unverified_header(token)
            key = self.keys.by_kid.get(header.get("kid", ""))
            if key is None or header.get("alg") != "RS256":
                raise Unauthorized("token_invalid")
            claims = jwt.decode(token, key.public_key(), algorithms=["RS256"], audience=self.s.audience,
                                issuer=self.s.issuer, leeway=30,
                                options={"require": ["exp", "iat", "iss", "aud", "sub", "sid", "tenant_id",
                                                     "org_id", "location_id", "device_kind"]})
        except jwt.ExpiredSignatureError as exc:
            raise Unauthorized("token_expired") from exc
        except jwt.PyJWTError as exc:
            raise Unauthorized("token_invalid") from exc
        ids = [claims["sub"], claims["tenant_id"], claims["org_id"], claims["location_id"], claims["sid"]]
        if not all(isinstance(v, str) and _ID.fullmatch(v) for v in ids) or claims["device_kind"] not in ("kiosk", "personal"):
            raise Unauthorized("token_invalid")
        ident = Identity(claims["tenant_id"], claims["org_id"], claims["location_id"], claims["sub"],
                         claims["device_kind"], claims["sid"], claims.get("employee_id"))
        if check_revocation:
            session = self.store.get(f"SESSION#{ident.session_id}", "SESSION")
            if not session or session["revoked"] or session["device_id"] != ident.device_id \
                    or session["tenant_id"] != ident.tenant_id:
                raise Unauthorized("session_revoked")
            device = self.store.device(ident.tenant_id, ident.device_id)
            if not device or device["status"] != "active" or device["location_id"] != ident.location_id:
                raise Unauthorized("device_revoked")
        return ident
