"""Device authentication against real PostgreSQL."""
import time

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from clockapi.auth import AuthService, Unauthorized
from conftest import needs_pg

pytestmark = needs_pg


def enroll(auth, tenant="tenant-a", location="loc-a1"):
    return auth.enroll(auth.create_enrollment_code(tenant, location), "test")


def test_enrollment_code_is_single_use_and_location_must_exist(auth):
    code = auth.create_enrollment_code("tenant-a", "loc-a1")
    device_id, tokens = auth.enroll(code, "kiosk")
    ident = auth.verify(tokens.access_token)
    assert (ident.tenant_id, ident.location_id, ident.device_id) == ("tenant-a", "loc-a1", device_id)
    with pytest.raises(Unauthorized):
        auth.enroll(code, "second use")
    with pytest.raises(ValueError):
        auth.create_enrollment_code("tenant-a", "loc-b1")  # location of another tenant


def test_refresh_rotates_and_detects_reuse(settings, db, keys):
    clock = [time.time()]
    auth = AuthService(settings, db, keys, now=lambda: clock[0])
    _, t1 = enroll(auth)
    t2 = auth.refresh(t1.refresh_token)
    assert t2.refresh_token != t1.refresh_token
    t2b = auth.refresh(t1.refresh_token)          # lost refresh response: old token inside grace window
    clock[0] += settings.refresh_grace_seconds + 5
    with pytest.raises(Unauthorized) as exc:
        auth.refresh(t1.refresh_token)            # replay long after rotation -> stolen token
    assert exc.value.code == "refresh_reused"
    with pytest.raises(Unauthorized):
        auth.refresh(t2b.refresh_token)           # whole session family revoked
    with pytest.raises(Unauthorized) as exc:
        auth.verify(t2.access_token)
    assert exc.value.code == "session_revoked"


def test_access_token_expiry(settings, db, keys):
    clock = [time.time()]
    auth = AuthService(settings, db, keys, now=lambda: clock[0])
    _, t = enroll(auth)
    clock[0] -= settings.access_ttl_seconds + 120  # issue a token that is already expired (beyond 30 s leeway)
    _, old = enroll(auth)
    with pytest.raises(Unauthorized) as exc:
        auth.verify(old.access_token)
    assert exc.value.code == "token_expired"
    assert auth.verify(t.access_token)


def test_revoked_device_loses_api_access_and_refresh(auth):
    device_id, t = enroll(auth)
    assert auth.revoke_device("tenant-a", device_id)
    for call in (lambda: auth.verify(t.access_token), lambda: auth.refresh(t.refresh_token)):
        with pytest.raises(Unauthorized) as exc:
            call()
        assert exc.value.code == "device_revoked"


def test_forged_and_tampered_tokens(auth):
    _, t = enroll(auth)
    claims = jwt.decode(t.access_token, options={"verify_signature": False})
    kid = jwt.get_unverified_header(t.access_token)["kid"]
    attacker = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    forged = jwt.encode({**claims, "tenant_id": "tenant-b", "location_id": "loc-b1"}, attacker,
                        algorithm="RS256", headers={"kid": kid})
    with pytest.raises(Unauthorized) as exc:
        auth.verify(forged)
    assert exc.value.code == "token_invalid"
    none_alg = jwt.encode({**claims, "tenant_id": "tenant-b"}, None, algorithm="none")
    with pytest.raises(Unauthorized):
        auth.verify(none_alg)
    # A correctly signed token whose tenant does not match the server-side session is refused too.
    kid_, key = auth.keys.signing
    cross = jwt.encode({**claims, "tenant_id": "tenant-b"}, key, algorithm="RS256", headers={"kid": kid_})
    with pytest.raises(Unauthorized) as exc:
        auth.verify(cross)
    assert exc.value.code == "session_revoked"
