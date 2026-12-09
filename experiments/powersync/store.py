import hashlib
import json
import os
import boto3
from boto3.dynamodb.types import TypeSerializer, TypeDeserializer
from botocore.exceptions import ClientError
from domain import Command, Device, decide

class InvalidCommand(Exception): pass
class RetryLater(Exception): pass

def client():
    return boto3.client("dynamodb", endpoint_url=os.getenv("DYNAMODB_ENDPOINT"))

def table():
    return os.environ.get("PUNCH_TABLE", "punch-poc")

def encode(item):
    return {k: TypeSerializer().serialize(v) for k,v in item.items()}

def decode(item):
    return {k: TypeDeserializer().deserialize(v) for k,v in item.items()}

def get(db, key):
    raw = db.get_item(TableName=table(), Key=encode({"pk":key}), ConsistentRead=True).get("Item")
    return decode(raw) if raw else None

def scope(device):
    return {"tenant_id":device.tenant_id,"location_id":device.location_id}

def submit(db, device: Device, command: Command):
    raw = command.model_dump(mode="json")
    digest = hashlib.sha256(json.dumps(raw,sort_keys=True,separators=(",",":")).encode()).hexdigest()
    owner = {**scope(device),"device_id":device.device_id}
    event_key = "CMD#"+str(command.id)
    record_key = "REC#"+str(command.record_id)
    seq_key = "SEQ#"+"#".join((device.tenant_id,device.location_id,device.device_id))
    def replay(existing):
        if any(existing.get(k)!=v for k,v in owner.items()) or existing["digest"]!=digest:
            raise InvalidCommand("command ID already used")
        return existing
    previous = get(db,event_key)
    if previous:
        return replay(previous)
    sequence = get(db,seq_key)
    if command.seq != (int(sequence["seq"]) if sequence else 0)+1:
        raise RetryLater("sequence gap or stale device; reconcile before retrying")
    current = get(db,record_key)
    if current and any(current.get(k)!=v for k,v in scope(device).items()):
        raise InvalidCommand("record unavailable")
    status,reason,version,change = decide(command,current)
    receipt = {"pk":event_key,"kind":"command",**raw,**owner,"status":status,"reason":reason,
               "result_version":version,"digest":digest}
    absent = "attribute_not_exists(pk)"
    def put(item, condition, values=None, names=None):
        op = {"TableName":table(),"Item":encode(item),"ConditionExpression":condition}
        if values: op["ExpressionAttributeValues"]=encode(values)
        if names: op["ExpressionAttributeNames"]=names
        return {"Put":op}
    ops = [put(receipt,absent)]
    seq_item = {"pk":seq_key,"kind":"sequence",**owner,"seq":command.seq}
    ops.append(put(seq_item,"#s = :old" if sequence else absent,
                   {":old":command.seq-1} if sequence else None, {"#s":"seq"} if sequence else None))
    condition = "#v = :v" if current else absent
    values = {":v":int(current["version"])} if current else None
    names = {"#v":"version"} if current else None
    if change:
        record={"pk":record_key,"kind":"record","id":str(command.record_id),**scope(device),
                "employee_id":command.employee_id,"version":version,**change}
        ops.append(put(record,condition,values,names))
    else:
        check={"TableName":table(),"Key":encode({"pk":record_key}),"ConditionExpression":condition}
        if values: check["ExpressionAttributeValues"]=encode(values)
        if names: check["ExpressionAttributeNames"]=names
        ops.append({"ConditionCheck":check})
    try:
        db.transact_write_items(TransactItems=ops)
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "TransactionCanceledException": raise
        previous = get(db,event_key)
        if previous: return replay(previous)
        raise RetryLater("concurrent write; retry same command") from exc
    return receipt
