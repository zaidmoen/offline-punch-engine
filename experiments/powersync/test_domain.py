from datetime import datetime, timezone, timedelta
from uuid import uuid4
from domain import Command, decide

def command(**overrides):
    data=dict(id=uuid4(), record_id=uuid4(), employee_id="100",action="CLOCK_IN",
              wall_time=datetime.now(timezone.utc), expected_version=0, seq=1)
    return Command(**(data|overrides))

def test_clock_in():
    status,_,version,change=decide(command(),None)
    assert (status,version)==("ACCEPTED",1)
    assert change["clock_out"] is None

def test_server_wins():
    current={"version":2,"employee_id":"100","clock_in":"2026-12-09T08:00:00+00:00","clock_out":None}
    status,reason,version,change=decide(command(action="CLOCK_OUT",expected_version=1),current)
    assert (status,reason,version,change)==("CONFLICT","version_mismatch",2,None)

def test_clock_out():
    c=command(action="CLOCK_OUT",expected_version=1)
    current={"version":1,"employee_id":"100","clock_in":(c.wall_time-timedelta(hours=1)).isoformat(),"clock_out":None}
    status,_,version,change=decide(c,current)
    assert status=="ACCEPTED" and version==2 and change["clock_out"]==c.wall_time.isoformat()

def test_orphan_and_employee_mismatch():
    assert decide(command(action="CLOCK_OUT"),None)[0]=="REJECTED"
    assert decide(command(),{"version":1,"employee_id":"other"})[1]=="employee_mismatch"
