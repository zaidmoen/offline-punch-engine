"""Authentication lifecycle against DynamoDB Local."""
import time

import jwt
import pytest

from punchclock.auth import AuthService, KeyRing
from punchclock.store import Unauthorized
from conftest import needs_dynamo

pytestmark = needs_dynamo


def code_of(fn):
    with pytest.raises(Unauthorized) as exc:
        fn()
    return exc.value.code


def test_enrollment_issues_scoped_token(enroll):
    device_id, tokens, ident = enroll("tenant-a", "loc-a1")
    assert ident.tenant_id == "tenant-a" and ident.location_id == "loc-a1" and ident.org_id == "org-a1"
    assert ident.device_id == device_id and ident.device_kind == "kiosk"
    header = jwt.get_unverified_header(tokens.access_token)
    assert header["alg"] == "RS256" and header["kid"]
    claims = jwt.decode(tokens.access_token, options={"verify_signature": False})
    assert claims["exp"] - claims["iat"] <= 3600  # PowerSync recommends <= 60 min lifetimes


def test_enrollment_code_is_single_use(auth):
    code = auth.create_enrollment_code("tenant-a", "loc-a1")
    auth.enroll(code, "first")
    assert code_of(lambda: auth.enroll(code, "second")) == "enrollment_invalid"
    assert code_of(lambda: auth.enroll("not-a-real-code", "x")) == "enrollment_invalid"


def test_expired_access_token_and_refresh(settings, store, keys, enroll):
    _, tokens, _ = enroll()
    # A service whose clock was ttl+2min in the past issues a token that is already expired now.
    past = AuthService(settings, store, keys, now=lambda: time.time() - settings.access_ttl_seconds - 120)
    stale = past.refresh(tokens.refresh_token)
    live = AuthService(settings, store, keys)
    assert code_of(lambda: live.verify(stale.access_token)) == "token_expired"
    # The refresh token from that rotation is still valid: offline client recovers without re-enrolling.
    fresh = live.refresh(stale.refresh_token)
    assert live.verify(fresh.access_token).tenant_id == "tenant-a"


def test_forged_and_tampered_tokens_rejected(auth, enroll, keys):
    _, tokens, _ = enroll()
    claims = jwt.decode(tokens.access_token, options={"verify_signature": False})
    other_key = KeyRing.generate()
    kid, _ = keys.signing
    # Same kid, attacker key, tenant switched.
    forged = jwt.encode({**claims, "tenant_id": "tenant-b"}, other_key.signing[1], algorithm="RS256",
                        headers={"kid": kid})
    assert code_of(lambda: auth.verify(forged)) == "token_invalid"
    # alg=none / HS256 confusion
    none = jwt.encode(claims, None, algorithm="none", headers={"kid": kid})
    assert code_of(lambda: auth.verify(none)) == "token_invalid"
    # Payload tampering keeps the old signature
    h, p, s = tokens.access_token.split(".")
    import base64
    import json
    body = json.loads(base64.urlsafe_b64decode(p + "=="))
    body["location_id"] = "loc-a2"
    p2 = base64.urlsafe_b64encode(json.dumps(body).encode()).decode().rstrip("=")
    assert code_of(lambda: auth.verify(f"{h}.{p2}.{s}")) == "token_invalid"
    # Wrong audience
    wrong_aud = jwt.encode({**claims, "aud": "someone-else"}, keys.signing[1], algorithm="RS256", headers={"kid": kid})
    assert code_of(lambda: auth.verify(wrong_aud)) == "token_invalid"


def test_validly_signed_token_for_wrong_location_is_rejected(auth, enroll, keys):
    """Even a correctly signed token whose claims disagree with the server device record is refused."""
    _, tokens, _ = enroll("tenant-a", "loc-a1")
    claims = jwt.decode(tokens.access_token, options={"verify_signature": False})
    kid, key = keys.signing
    moved = jwt.encode({**claims, "location_id": "loc-a2"}, key, algorithm="RS256", headers={"kid": kid})
    assert code_of(lambda: auth.verify(moved)) == "device_revoked"
    other_tenant = jwt.encode({**claims, "tenant_id": "tenant-b"}, key, algorithm="RS256", headers={"kid": kid})
    assert code_of(lambda: auth.verify(other_tenant)) == "session_revoked"


def test_refresh_rotation_and_reuse_detection(settings, store, keys, enroll):
    _, t0, _ = enroll()
    clock = [time.time()]
    svc = AuthService(settings, store, keys, now=lambda: clock[0])
    t1 = svc.refresh(t0.refresh_token)
    assert t1.refresh_token != t0.refresh_token
    # Lost refresh response: the client retries with t0 inside the grace window -> rotates again.
    t2 = svc.refresh(t0.refresh_token)
    # t1 is now stale. Using it after the grace window is treated as theft -> session revoked.
    clock[0] += settings.refresh_grace_seconds + 1
    t3 = svc.refresh(t2.refresh_token)
    clock[0] += settings.refresh_grace_seconds + 1
    assert code_of(lambda: svc.refresh(t2.refresh_token)) == "refresh_reused"
    assert code_of(lambda: svc.refresh(t3.refresh_token)) == "refresh_invalid"  # whole family revoked
    assert code_of(lambda: svc.verify(t1.access_token)) == "session_revoked"  # t1 was issued at real time


def test_session_and_device_revocation(auth, store, enroll):
    _, tokens, ident = enroll()
    auth.revoke_session(ident.session_id)
    assert code_of(lambda: auth.verify(tokens.access_token)) == "session_revoked"
    assert code_of(lambda: auth.refresh(tokens.refresh_token)) == "refresh_invalid"
    _, tokens2, ident2 = enroll()
    store.set_device_status("tenant-a", ident2.device_id, "revoked")
    assert code_of(lambda: auth.verify(tokens2.access_token)) == "device_revoked"
    assert code_of(lambda: auth.refresh(tokens2.refresh_token)) == "device_revoked"


def test_key_rotation_keeps_old_tokens_valid(settings, store, keys, enroll):
    _, tokens, _ = enroll()
    rotated = KeyRing([KeyRing.generate().keys[0], *keys.keys])
    svc = AuthService(settings, store, rotated)
    assert svc.verify(tokens.access_token)  # old kid still published
    assert len(rotated.jwks()["keys"]) == 2


def test_personal_device_requires_employee(auth):
    with pytest.raises(ValueError):
        auth.create_enrollment_code("tenant-a", "loc-a1", "personal", None)
