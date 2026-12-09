import os
import psycopg
from store import decode

RECORD_SQL = """
INSERT INTO punch_records(id,tenant_id,location_id,employee_id,clock_in,clock_out,version)
VALUES (%(id)s,%(tenant_id)s,%(location_id)s,%(employee_id)s,%(clock_in)s,%(clock_out)s,%(version)s)
ON CONFLICT(id) DO UPDATE SET clock_in=excluded.clock_in,clock_out=excluded.clock_out,version=excluded.version
WHERE punch_records.version < excluded.version
AND punch_records.tenant_id=excluded.tenant_id AND punch_records.location_id=excluded.location_id
"""
COMMAND_SQL = """
INSERT INTO punch_commands(id,tenant_id,location_id,device_id,record_id,employee_id,action,wall_time,
expected_version,seq,status,result_version,reason)
VALUES (%(id)s,%(tenant_id)s,%(location_id)s,%(device_id)s,%(record_id)s,%(employee_id)s,%(action)s,%(wall_time)s,
%(expected_version)s,%(seq)s,%(status)s,%(result_version)s,%(reason)s)
ON CONFLICT(id) DO NOTHING
"""
def connect():
    return psycopg.connect(os.environ["PROJECTION_DSN"], connect_timeout=3)

def project(conn, item):
    if item["kind"] == "record":
        conn.execute(RECORD_SQL,item)
    elif item["kind"] == "command":
        conn.execute(COMMAND_SQL,item)
    elif item["kind"] != "sequence":
        raise ValueError("unknown stream item kind")

def apply_record(conn, record):
    if record["eventName"] == "REMOVE":
        raise ValueError("deletion is outside POC contract; investigate")
    if record["eventName"] not in ("INSERT","MODIFY"):
        raise ValueError("unknown stream operation")
    project(conn,decode(record["dynamodb"]["NewImage"]))

def handler(event, context):
    # Enable ReportBatchItemFailures in Lambda event source mapping.
    # Stop at first failure so the remaining records are replayed.
    for record in event["Records"]:
        try:
            with connect() as conn:
                apply_record(conn,record)
        except Exception:
            import logging
            logging.exception("projection failed")
            return {"batchItemFailures":[{"itemIdentifier":record["dynamodb"]["SequenceNumber"]}]}
    return {"batchItemFailures":[]}
