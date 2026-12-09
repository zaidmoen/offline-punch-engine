import time
from fastapi import FastAPI, Depends, HTTPException
from auth import authenticate
from cdc import connect
from domain import Command, Device
from store import client, submit, InvalidCommand, RetryLater

app=FastAPI(title="Synthetic PowerSync punch POC")

def projected(conn, receipt):
    row=conn.execute("SELECT status,result_version FROM punch_commands WHERE id=%s AND tenant_id=%s AND location_id=%s AND device_id=%s",
                     (receipt["id"],receipt["tenant_id"],receipt["location_id"],receipt["device_id"])).fetchone()
    if not row or row != (receipt["status"],receipt["result_version"]):
        return False
    if receipt["result_version"] == 0: return True
    record=conn.execute("SELECT version FROM punch_records WHERE id=%s AND tenant_id=%s AND location_id=%s",
                        (receipt["record_id"],receipt["tenant_id"],receipt["location_id"])).fetchone()
    return bool(record and record[0]>=receipt["result_version"])

def wait_projection(receipt, timeout=5):
    deadline=time.monotonic()+timeout
    with connect() as conn:
        conn.autocommit=True
        while True:
            if projected(conn,receipt): return True
            if time.monotonic()>=deadline: return False
            time.sleep(0.1)

@app.get("/health")
def health():
    return {"status":"process_up"}

@app.post("/commands")
def upload(command: Command, device: Device=Depends(authenticate)):
    try:
        receipt=submit(client(),device,command)
    except InvalidCommand as exc:
        raise HTTPException(409,str(exc)) from exc
    except RetryLater as exc:
        raise HTTPException(503,str(exc),headers={"Retry-After":"1"}) from exc
    # A DynamoDB commit alone is NOT sufficient for PowerSync's managed checkpoint.
    # Retry the same UUID if the CDC bridge is delayed or the response is lost.
    if not wait_projection(receipt):
        raise HTTPException(503,"committed; waiting for source projection",headers={"Retry-After":"1"})
    return {k:receipt[k] for k in ("id","status","reason","result_version")}
