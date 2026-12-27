"""Device authentication (POC): enrollment, short-lived RS256 access JWTs, rotating refresh tokens, revocation.

Ported from the previous evaluation (poc/backend/punchclock/auth.py) with PostgreSQL storage.

* Access token: RS256 JWT with `kid`, default 10 min. The SAME token is accepted by this API and by the PowerSync
  service (same audience; PowerSync fetches our JWKS). Claims carry tenant/location/device identity; the server
  never takes those identifiers from request bodies.
* Refresh token: opaque `<session_id>.<secret>`; only its SHA-256 is stored; rotated on every use. Re-use of an
  already-rotated token outside a short grace window revokes the whole session (stolen-token detection).
* Revocation: the API checks session and device status on every request. PowerSync only validates the JWT, so a
  revoked device keeps READ access to its own location until the access token expires (bounded by the TTL).

POC vs production: the enrollment-code step stands in for the existing TeamHub login. In production the device
exchanges its identity-provider session for these tokens (the AppSync token exchange in the current diagram is
replaced by this exchange). Everything after token issuance is unchanged. See docs/postgres-powersync/authentication.md.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import secrets
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from .config import Settings
from .db import Database
from .domain import ID_PATTERN, Identity

_ID = re.compile(ID_PATTERN)


class Unauthorized(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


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
        return KeyRing([rsa.generate_private_key(public_exponent=65537, key_size=3072)])

    @staticmethod
    def from_dir(path: str) -> "KeyRing":
        d = Path(path)
        d.mkdir(parents=True, exist_ok=True)
        files = sorted(d.glob("*.pem"))
        if not files:  # local development only: generated on first start, never committed
            key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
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
    replayed: bool = False      # enrollment recovered for the same request (R4); the earlier secret is now invalid

    def as_dict(self) -> dict:
        out = {"access_token": self.access_token, "refresh_token": self.refresh_token,
               "expires_in": self.expires_in, "token_type": self.token_type}
        if self.replayed:
            out["replayed"] = True
        return out


class AuthService:
    def __init__(self, settings: Settings, db: Database, keys: KeyRing, now=time.time):
        self.s, self.db, self.keys, self.now = settings, db, keys, now

    def _ts(self) -> datetime:
        return datetime.fromtimestamp(self.now(), timezone.utc)

    # ------------------------------------------------------------ enrollment
    def create_enrollment_code(self, tenant: str, location: str, ttl_seconds: int = 3600) -> str:
        code = secrets.token_urlsafe(18)
        with self.db.connection() as conn:
            if not conn.execute("SELECT 1 FROM locations WHERE tenant_id=%s AND id=%s", (tenant, location)).fetchone():
                raise ValueError("unknown location")
            conn.execute("INSERT INTO enrollment_codes(code_hash, tenant_id, location_id, expires_at) VALUES (%s,%s,%s,%s)",
                         (_sha(code), tenant, location, self._ts() + timedelta(seconds=ttl_seconds)))
        return code

    def enroll(self, code: str, device_label: str, request_id: str | None = None) -> tuple[str, TokenPair]:
        """Consume a single-use enrollment code.

        R4: when the response to a committed enrollment is lost, the device retries with the SAME `request_id`
        (client-generated, persisted before the first attempt). Within ENROLL_REPLAY_SECONDS, and only while that
        session has never been used (R11: no API request and no refresh with its credentials), the retry gets the
        same device identity with a NEW refresh secret; the secret of the lost response becomes useless. Any other request id, or no id, still gets enrollment_invalid:
        the code is never reusable. Concurrent retries of one request serialize on the code row; the last response
        wins and earlier refresh secrets are invalidated (clients enroll one request at a time).
        """
        device_id = "dev_" + secrets.token_hex(8)
        sid, secret = secrets.token_hex(12), secrets.token_urlsafe(32)
        now = self._ts()
        with self.db.connection() as conn, conn.transaction():
            row = conn.execute(  # single use, enforced by the conditional UPDATE under a row lock
                "UPDATE enrollment_codes SET used_at=%s, device_id=%s, request_id=%s "
                "WHERE code_hash=%s AND used_at IS NULL AND expires_at >= %s RETURNING tenant_id, location_id",
                (now, device_id, request_id, _sha(code), now)).fetchone()
            if not row:
                replay = self._recover_enrollment(conn, code, request_id, now, secret)
                if replay is None:
                    raise Unauthorized("enrollment_invalid")
                rec_device, tenant, location, rec_sid = replay
                return rec_device, self._tokens(rec_device, tenant, location, rec_sid, secret, replayed=True)
            conn.execute("INSERT INTO devices(id, tenant_id, location_id, label) VALUES (%s,%s,%s,%s)",
                         (device_id, row["tenant_id"], row["location_id"], device_label[:64]))
            conn.execute("INSERT INTO device_sessions(id, device_id, tenant_id, current_hash, rotated_at, expires_at) "
                         "VALUES (%s,%s,%s,%s,%s,%s)",
                         (sid, device_id, row["tenant_id"], _sha(secret), now,
                          now + timedelta(seconds=self.s.refresh_ttl_seconds)))
        return device_id, self._tokens(device_id, row["tenant_id"], row["location_id"], sid, secret)

    def _recover_enrollment(self, conn, code: str, request_id: str | None, now: datetime, secret: str):
        """Same request, response lost: re-issue for the identity it created. None = not recoverable."""
        if not request_id:
            return None
        prev = conn.execute("SELECT tenant_id, location_id, device_id, used_at, request_id FROM enrollment_codes "
                            "WHERE code_hash=%s FOR UPDATE", (_sha(code),)).fetchone()
        if (not prev or not prev["request_id"] or not prev["device_id"] or prev["used_at"] is None
                or not hmac.compare_digest(prev["request_id"], request_id)
                or (now - prev["used_at"]).total_seconds() > self.s.enroll_replay_seconds):
            return None
        s = conn.execute("SELECT s.id, s.revoked, s.previous_hash, s.first_used_at, d.status, d.tenant_id, d.location_id "
                         "FROM device_sessions s JOIN devices d ON d.id = s.device_id WHERE s.device_id=%s FOR UPDATE OF s",
                         (prev["device_id"],)).fetchone()
        # R11 eligibility. Enrollment completion is only observable through use: an access token presented to the API
        # or a refresh both set first_used_at. A session that was used is a functioning device: recovering would
        # replace its refresh secret, so it is refused. previous_hash IS NULL alone (never refreshed) is not enough.
        if (not s or s["revoked"] or s["status"] != "active" or s["previous_hash"] is not None
                or s["first_used_at"] is not None):
            return None
        conn.execute("UPDATE device_sessions SET current_hash=%s WHERE id=%s", (_sha(secret), s["id"]))
        return prev["device_id"], s["tenant_id"], s["location_id"], s["id"]   # scope from the authoritative device row

    # ------------------------------------------------------------ refresh / revoke
    def refresh(self, refresh_token: str) -> TokenPair:
        sid, _, secret = refresh_token.partition(".")
        if not secret or not re.fullmatch(r"[0-9a-f]{24}", sid):
            raise Unauthorized("refresh_invalid")
        now = self._ts()
        presented = _sha(secret)
        new_secret = secrets.token_urlsafe(32)
        reuse = False
        with self.db.connection() as conn, conn.transaction():
            s = conn.execute("SELECT s.*, d.status AS device_status, d.location_id FROM device_sessions s "
                             "JOIN devices d ON d.id = s.device_id WHERE s.id=%s FOR UPDATE OF s", (sid,)).fetchone()
            if not s or s["revoked"] or s["expires_at"] < now:
                raise Unauthorized("refresh_invalid")
            grace_retry = False
            if hmac.compare_digest(presented, s["current_hash"]):
                pass
            elif s["previous_hash"] and hmac.compare_digest(presented, s["previous_hash"]):
                if (now - s["rotated_at"]).total_seconds() > self.s.refresh_grace_seconds:
                    conn.execute("UPDATE device_sessions SET revoked=true, revoked_reason='refresh_token_reuse' "
                                 "WHERE id=%s", (sid,))
                    reuse = True  # commit the revocation, then fail
                else:  # lost refresh response: client retried with the old token inside the grace window
                    grace_retry = True
            else:
                raise Unauthorized("refresh_invalid")
            if not reuse:
                if s["device_status"] != "active":
                    raise Unauthorized("device_revoked")
                if grace_retry:  # replace the never-delivered token; keep `previous` and the window anchored
                    conn.execute("UPDATE device_sessions SET current_hash=%s, first_used_at=coalesce(first_used_at, %s) "
                                 "WHERE id=%s", (_sha(new_secret), now, sid))
                else:
                    conn.execute("UPDATE device_sessions SET previous_hash=current_hash, current_hash=%s, rotated_at=%s, "
                                 "first_used_at=coalesce(first_used_at, %s) WHERE id=%s", (_sha(new_secret), now, now, sid))
        if reuse:
            raise Unauthorized("refresh_reused")
        return self._tokens(s["device_id"], s["tenant_id"], s["location_id"], sid, new_secret)

    def revoke_session(self, sid: str, reason: str = "admin") -> bool:
        with self.db.connection() as conn:
            return conn.execute("UPDATE device_sessions SET revoked=true, revoked_reason=%s WHERE id=%s",
                                (reason, sid)).rowcount == 1

    def revoke_device(self, tenant: str, device: str) -> bool:
        with self.db.connection() as conn:
            return conn.execute("UPDATE devices SET status='revoked' WHERE tenant_id=%s AND id=%s",
                                (tenant, device)).rowcount == 1

    # ------------------------------------------------------------ tokens
    def _tokens(self, device_id: str, tenant: str, location: str, sid: str, secret: str,
                replayed: bool = False) -> TokenPair:
        now = int(self.now())
        kid, key = self.keys.signing
        claims = {"iss": self.s.issuer, "aud": self.s.audience, "sub": device_id, "iat": now, "nbf": now - 5,
                  "exp": now + self.s.access_ttl_seconds, "jti": secrets.token_hex(8), "sid": sid,
                  "tenant_id": tenant, "location_id": location}
        token = jwt.encode(claims, key, algorithm="RS256", headers={"kid": kid})
        return TokenPair(token, f"{sid}.{secret}", self.s.access_ttl_seconds, replayed=replayed)

    def verify(self, token: str, check_revocation: bool = True) -> Identity:
        try:
            header = jwt.get_unverified_header(token)
            key = self.keys.by_kid.get(header.get("kid", ""))
            if key is None or header.get("alg") != "RS256":
                raise Unauthorized("token_invalid")
            claims = jwt.decode(token, key.public_key(), algorithms=["RS256"], audience=self.s.audience,
                                issuer=self.s.issuer, leeway=30,
                                options={"require": ["exp", "iat", "iss", "aud", "sub", "sid", "tenant_id",
                                                     "location_id"]})
        except jwt.ExpiredSignatureError as exc:
            raise Unauthorized("token_expired") from exc
        except jwt.PyJWTError as exc:
            raise Unauthorized("token_invalid") from exc
        ids = [claims["sub"], claims["tenant_id"], claims["location_id"], claims["sid"]]
        if not all(isinstance(v, str) and _ID.fullmatch(v) for v in ids):
            raise Unauthorized("token_invalid")
        ident = Identity(claims["tenant_id"], claims["location_id"], claims["sub"], claims["sid"])
        if check_revocation:
            with self.db.connection() as conn:
                row = conn.execute(
                    "SELECT s.revoked, s.device_id, s.tenant_id, s.first_used_at, d.status, d.location_id FROM device_sessions s "
                    "JOIN devices d ON d.id = s.device_id WHERE s.id=%s", (ident.session_id,)).fetchone()
                if not row or row["revoked"] or row["device_id"] != ident.device_id or row["tenant_id"] != ident.tenant_id:
                    raise Unauthorized("session_revoked")
                if row["status"] != "active" or row["location_id"] != ident.location_id:
                    raise Unauthorized("device_revoked")
                if row["first_used_at"] is None:  # R11: at most one write per session lifetime
                    conn.execute("UPDATE device_sessions SET first_used_at=now() WHERE id=%s AND first_used_at IS NULL",
                                 (ident.session_id,))
        return ident
