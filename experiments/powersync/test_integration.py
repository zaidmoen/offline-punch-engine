import os
import time
from uuid import uuid4
import pytest
from domain import Device
from store import client, submit, get, InvalidCommand, RetryLater
from cdc import connect, project
from api import projected
from local import init
from test_domain import command

pytestmark=pytest.mark.skipif(os.getenv("RUN_POWERSYNC_INTEGRATION")!="1",reason="requires disposable Docker services")

def test_replay_conflict_and_projection_gate():
    init()
    db=client()
    device=Device("demo","location",uuid4().hex)
    first=command()
    receipt=submit(db,device,first)
    assert receipt["status"]=="ACCEPTED"
    assert submit(db,device,first)==receipt
    with pytest.raises(InvalidCommand):
        submit(db,device,first.model_copy(update={"employee_id":"other"}))
    with pytest.raises(InvalidCommand):
        submit(db,Device("other","location",device.device_id),first)
    with pytest.raises(RetryLater):
        submit(db,device,command(seq=3))
    state=get(db,"REC#"+str(first.record_id))
    with connect() as conn:
        assert not projected(conn,receipt)
        project(conn,receipt)
        assert not projected(conn,receipt)
        project(conn,state)
        assert projected(conn,receipt)
    second=command(record_id=first.record_id,seq=2,action="CLOCK_OUT",expected_version=1,
                   wall_time=first.wall_time)
    accepted=submit(db,device,second)
    assert accepted["status"]=="ACCEPTED"
    latest=get(db,"REC#"+str(first.record_id))
    third=command(record_id=first.record_id,seq=3,action="CLOCK_OUT",expected_version=1)
    conflict=submit(db,device,third)
    assert conflict["status"]=="CONFLICT"
    with connect() as conn:
        project(conn,conflict)
        assert not projected(conn,conflict)
        project(conn,latest)
        project(conn,state) # stale replay must not overwrite newer version
        project(conn,accepted)
        project(conn,accepted)
        assert projected(conn,accepted) and projected(conn,conflict)
        assert conn.execute("SELECT version FROM punch_records WHERE id=%s",(str(first.record_id),)).fetchone()==(2,)
