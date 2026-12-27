"""R4: recoverable enrollment against real PostgreSQL. STATUS: NOT RUN."""
import threading
import time
import uuid

import pytest

from clockapi.auth import AuthService, Unauthorized
from conftest import needs_pg, rows

pytestmark = needs_pg


def code_for(auth, tenant="tenant-a", location="loc-a1"):
    return auth.create_enrollment_code(tenant, location)


def test_same_request_recovers_lost_response_with_same_identity(auth, db):
    """Invariant: a retry of the SAME request after a lost response yields the same device identity, a fresh secret,
    and the lost secret no longer works. No second device is created."""
    code, rid = code_for(auth), str(uuid.uuid4())
    dev1, lost = auth.enroll(code, "kiosk", rid)                   # committed; response "lost"
    dev2, again = auth.enroll(code, "kiosk", rid)
    assert dev2 == dev1 and again.replayed and not lost.replayed
    assert len(rows(db, "SELECT 1 FROM devices WHERE id=%s", dev1)) == 1
    assert len(rows(db, "SELECT 1 FROM device_sessions WHERE device_id=%s", dev1)) == 1
    with pytest.raises(Unauthorized):
        auth.refresh(lost.refresh_token)                           # the never-delivered secret is dead
    assert auth.verify(auth.refresh(again.refresh_token).access_token).device_id == dev1


@pytest.mark.parametrize("other", [None, "different"])
def test_code_stays_single_use_for_any_other_request(auth, other):
    """Invariant: the code is never reusable: no request id, or another request id, is refused."""
    code = code_for(auth)
    auth.enroll(code, "kiosk", str(uuid.uuid4()))
    with pytest.raises(Unauthorized) as exc:
        auth.enroll(code, "attacker", None if other is None else str(uuid.uuid4()))
    assert exc.value.code == "enrollment_invalid"


def test_legacy_enrollment_without_request_id_is_not_recoverable(auth):
    """Invariant: clients that send no request id keep the previous behaviour exactly."""
    code = code_for(auth)
    auth.enroll(code, "kiosk")
    with pytest.raises(Unauthorized):
        auth.enroll(code, "kiosk")


def test_recovery_window_expires(settings, db, keys):
    """Invariant: recovery is bounded in time (ENROLL_REPLAY_SECONDS)."""
    clock = [time.time()]
    auth = AuthService(settings, db, keys, now=lambda: clock[0])
    code, rid = code_for(auth), str(uuid.uuid4())
    auth.enroll(code, "kiosk", rid)
    clock[0] += settings.enroll_replay_seconds + 1
    with pytest.raises(Unauthorized):
        auth.enroll(code, "kiosk", rid)


def test_no_recovery_once_the_session_was_used(auth):
    """Invariant: after the device refreshed, its tokens were evidently received: nothing to recover, and a replay
    cannot take over a working session."""
    code, rid = code_for(auth), str(uuid.uuid4())
    _, t = auth.enroll(code, "kiosk", rid)
    auth.refresh(t.refresh_token)
    with pytest.raises(Unauthorized):
        auth.enroll(code, "kiosk", rid)


def test_no_recovery_for_a_revoked_device(auth):
    """Invariant: revocation wins over recovery."""
    code, rid = code_for(auth), str(uuid.uuid4())
    dev, _ = auth.enroll(code, "kiosk", rid)
    auth.revoke_device("tenant-a", dev)
    with pytest.raises(Unauthorized):
        auth.enroll(code, "kiosk", rid)


def test_concurrent_retries_of_one_request_create_one_identity(auth, db):
    """Invariant: concurrent retries of one request serialize on the code row: one device, one session, and exactly
    one of the issued refresh secrets (the last committed) remains valid."""
    code, rid = code_for(auth), str(uuid.uuid4())
    out, barrier = [], threading.Barrier(6)

    def go():
        barrier.wait()
        out.append(auth.enroll(code, "kiosk", rid))

    threads = [threading.Thread(target=go) for _ in range(6)]
    [t.start() for t in threads]
    [t.join(15) for t in threads]
    assert len(out) == 6 and len({d for d, _ in out}) == 1 and sum(not t.replayed for _, t in out) == 1
    assert len(rows(db, "SELECT 1 FROM devices WHERE id=%s", out[0][0])) == 1
    valid = 0
    for _, t in out:
        try:
            auth.refresh(t.refresh_token)
            valid += 1
        except Unauthorized:
            pass
    assert valid == 1


def test_concurrent_requests_with_different_ids_get_one_enrollment(auth, db):
    """Invariant: single use under concurrency: exactly one of several different requests enrolls."""
    code = code_for(auth)
    ok, failed, barrier = [], [], threading.Barrier(5)

    def go():
        barrier.wait()
        try:
            ok.append(auth.enroll(code, "kiosk", str(uuid.uuid4())))
        except Unauthorized:
            failed.append(1)

    threads = [threading.Thread(target=go) for _ in range(5)]
    [t.start() for t in threads]
    [t.join(15) for t in threads]
    assert len(ok) == 1 and len(failed) == 4
