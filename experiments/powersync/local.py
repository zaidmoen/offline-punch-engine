"""Disposable DynamoDB Local stream runner. AWS deployments use cdc.handler."""
import os
import time
import boto3
from store import client, table
from cdc import connect, apply_record

def init():
    db=client()
    if table() not in db.list_tables()["TableNames"]:
        db.create_table(TableName=table(),KeySchema=[{"AttributeName":"pk","KeyType":"HASH"}],
                        AttributeDefinitions=[{"AttributeName":"pk","AttributeType":"S"}],
                        BillingMode="PAY_PER_REQUEST",StreamSpecification={"StreamEnabled":True,"StreamViewType":"NEW_IMAGE"})
    db.get_waiter("table_exists").wait(TableName=table())
    return db.describe_table(TableName=table())["Table"]["LatestStreamArn"]

def run():
    arn=init()
    streams=boto3.client("dynamodbstreams",endpoint_url=os.getenv("DYNAMODB_ENDPOINT"))
    iterators={}
    closed=set()
    while True:
        shards=[]
        args={"StreamArn":arn}
        while True:
            response=streams.describe_stream(**args)["StreamDescription"]
            shards.extend(response["Shards"])
            last=response.get("LastEvaluatedShardId")
            if not last: break
            args["ExclusiveStartShardId"]=last
        for shard in shards:
            sid=shard["ShardId"]
            if sid in closed or (shard.get("ParentShardId") and shard["ParentShardId"] not in closed): continue
            if sid not in iterators:
                iterators[sid]=streams.get_shard_iterator(StreamArn=arn,ShardId=sid,ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
            response=streams.get_records(ShardIterator=iterators[sid],Limit=100)
            # Advance only after the entire page is durable. A crash replays retained records.
            with connect() as conn:
                for record in response["Records"]: apply_record(conn,record)
            if response.get("NextShardIterator"):
                iterators[sid]=response["NextShardIterator"]
            else:
                closed.add(sid)
                del iterators[sid]
        time.sleep(0.3)

if __name__=="__main__":
    if not os.getenv("DYNAMODB_ENDPOINT"): raise SystemExit("local endpoint required")
    run()
