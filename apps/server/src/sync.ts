import {createHash,timingSafeEqual} from "node:crypto";
import type {PoolClient} from "pg";
import {canonicalize,projectEmployee,SnapshotSchema,type PunchEvent,type SyncRequest,type SyncResponse,type LogicalRecord} from "@offline/shared";
import {lock} from "./db";
export const hash=(s:string)=>createHash("sha256").update(s).digest();
export function equals(a:Buffer,b:Buffer){return a.length===b.length&&timingSafeEqual(a,b);}
export class ProtocolError extends Error {
  constructor(public status:number,public code:string,public eventId?:string){super(code);}
}
type Inst={installation_id:string;location_id:string;ordinal:string;token_hash:Buffer;retired_at:Date|null;tz:string};
export async function getInstallation(c:PoolClient,id:string,token:string):Promise<Inst>{
  const r=(await c.query<Inst>("SELECT i.*,l.tz FROM installations i JOIN locations l USING(location_id) WHERE installation_id=$1",[id])).rows[0];
  if(!r||r.retired_at||!equals(r.token_hash,hash(token)))throw new ProtocolError(401,"UNAUTHORIZED");
  return r;
}
async function ingest(c:PoolClient,i:Inst,e:PunchEvent):Promise<"ACCEPTED"|"DUPLICATE">{
  const h=hash(canonicalize(e));
  const result=await c.query("INSERT INTO punch_events(event_id,installation_id,installation_ordinal,seq,employee_id,location_id,type,wall_time,payload_hash) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING RETURNING event_id",[e.eventId,i.installation_id,i.ordinal,e.seq,e.employeeId,i.location_id,e.type,new Date(e.wallTime).toISOString(),h]);
  if(result.rowCount)return "ACCEPTED";
  const row=(await c.query<{installation_id:string;seq:number;payload_hash:Buffer}>("SELECT installation_id,seq,payload_hash FROM punch_events WHERE event_id=$1",[e.eventId])).rows[0];
  if(!row)throw new ProtocolError(409,"SEQUENCE_REUSED",e.eventId);
  if(row.installation_id!==i.installation_id||row.seq!==e.seq||!equals(row.payload_hash,h))throw new ProtocolError(422,"PAYLOAD_MISMATCH",e.eventId);
  return "DUPLICATE";
}
type DbRecord={record_id:string;employee_id:string;clock_in:Date|null;clock_out:Date|null;status:LogicalRecord["status"];flags:string[];version:number;business_date:string};
function logical(r:DbRecord):LogicalRecord{return {recordId:r.record_id,employeeId:r.employee_id,clockIn:r.clock_in?.toISOString()??null,clockOut:r.clock_out?.toISOString()??null,status:r.status,flags:r.flags};}
function same(a:LogicalRecord,b:LogicalRecord){return JSON.stringify(a)===JSON.stringify(b);}
async function replay(c:PoolClient,i:Inst,employee:string){
  const source=(await c.query<{event_id:string;seq:number;employee_id:string;type:PunchEvent["type"];wall_time:Date}>("SELECT event_id,seq,employee_id,type,wall_time FROM punch_events WHERE location_id=$1 AND employee_id=$2 ORDER BY installation_ordinal,seq",[i.location_id,employee])).rows;
  const events=source.map(e=>({eventId:e.event_id,seq:e.seq,employeeId:e.employee_id,type:e.type,wallTime:e.wall_time.toISOString()}));
  const known=!!(await c.query("SELECT 1 FROM employees WHERE location_id=$1 AND employee_id=$2",[i.location_id,employee])).rowCount;
  const desired=projectEmployee(events);
  const current=new Map((await c.query<DbRecord>("SELECT *,business_date::text AS business_date FROM attendance_records WHERE location_id=$1 AND employee_id=$2",[i.location_id,employee])).rows.map(r=>[r.record_id,r]));
  for(const r of desired){
    if(!known)r.flags.push("UNKNOWN_EMPLOYEE");
    const old=current.get(r.recordId);
    const day=(await c.query<{day:string}>("SELECT (($1::timestamptz AT TIME ZONE $2)::date)::text AS day",[r.clockIn??r.clockOut,i.tz])).rows[0].day;
    if(!old)await c.query("INSERT INTO attendance_records(record_id,employee_id,location_id,business_date,clock_in,clock_out,status,flags,version) VALUES($1,$2,$3,$4,$5,$6,$7,$8,1)",[r.recordId,employee,i.location_id,day,r.clockIn,r.clockOut,r.status,JSON.stringify(r.flags)]);
    else if(!same(logical(old),r)||old.business_date!==day)await c.query("UPDATE attendance_records SET business_date=$2,clock_in=$3,clock_out=$4,status=$5,flags=$6,version=version+1,updated_at=now() WHERE record_id=$1",[r.recordId,day,r.clockIn,r.clockOut,r.status,JSON.stringify(r.flags)]);
    current.delete(r.recordId);
  }
  for(const id of current.keys())await c.query("DELETE FROM attendance_records WHERE record_id=$1",[id]);
}
async function snapshot(c:PoolClient,i:Inst,now:Date,lookback:number){
  // Single MVCC statement for the window and every projected record.
  const result=await c.query<{day:string;start:Date;end:Date;records:unknown[]}>(`
  WITH local_day AS (SELECT ($1::timestamptz AT TIME ZONE $2)::date AS day),
  w AS (SELECT day,day::timestamp AT TIME ZONE $2 AS start,(day+1)::timestamp AT TIME ZONE $2 AS "end" FROM local_day)
  SELECT w.day::text,w.start,w."end",COALESCE(
    (SELECT jsonb_agg(jsonb_build_object('recordId',a.record_id,'employeeId',a.employee_id,'clockIn',a.clock_in,'clockOut',a.clock_out,'status',a.status,'flags',a.flags,'version',a.version) ORDER BY a.employee_id,a.record_id)
     FROM attendance_records a WHERE a.location_id=$3 AND (a.business_date=w.day OR (a.clock_out IS NULL AND a.clock_in>=w.start-($4::double precision*interval '1 hour')) OR a.clock_out>=w.start)), '[]'::jsonb) AS records FROM w
  `,[now.toISOString(),i.tz,i.location_id,lookback]);
  const w=result.rows[0];
  return SnapshotSchema.parse({locationId:i.location_id,businessDate:w.day,windowStart:w.start.toISOString(),windowEnd:w.end.toISOString(),generatedAt:now.toISOString(),records:w.records.map(value=>{
    const r=value as {clockIn:string|null;clockOut:string|null};
    return {...r,clockIn:r.clockIn?new Date(r.clockIn).toISOString():null,clockOut:r.clockOut?new Date(r.clockOut).toISOString():null};
  })});
}
export async function syncInTransaction(c:PoolClient,request:SyncRequest,token:string,clock:()=>Date,lookback:number):Promise<SyncResponse>{
  // Authenticate before allowing an untrusted caller to acquire an installation lock.
  await getInstallation(c,request.installationId,token);
  await lock(c,"installation",request.installationId);
  const i=await getInstallation(c,request.installationId,token);
  const employees=[...new Set(request.events.map(e=>e.employeeId))].sort();
  for(const emp of employees)await lock(c,"employee",i.location_id,emp);
  const results:SyncResponse["results"]=[];
  for(const e of request.events)results.push({eventId:e.eventId,status:await ingest(c,i,e)});
  for(const emp of employees)await replay(c,i,emp);
  const now=clock();
  return {requestId:request.requestId,serverTime:now.toISOString(),results,snapshot:await snapshot(c,i,now,lookback)};
}
