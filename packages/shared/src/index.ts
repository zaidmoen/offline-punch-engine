import { z } from "zod";
export const MAX_BATCH = 100;
const id = z.string().uuid();
const uuid7 = z.string().regex(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i).transform(s=>s.toLowerCase());
const text = z.string().min(1).max(128);
const time = z.string().datetime({offset:true}).refine(v=>Number.isFinite(Date.parse(v)), "invalid timestamp");
export const PunchTypeSchema = z.enum(["CLOCK_IN","CLOCK_OUT"]);
export const PunchEventSchema = z.object({eventId:uuid7,seq:z.number().int().positive().max(2147483647),employeeId:text,type:PunchTypeSchema,wallTime:time}).strict();
export type PunchEvent = z.infer<typeof PunchEventSchema>;
export type PunchType = PunchEvent["type"];
export const RegistrationSchema = z.object({locationId:text,deviceLabel:text,enrollmentSecret:z.string().min(1).max(256)}).strict();
export const InstallationSchema = z.object({installationId:id,token:z.string().min(1),locationId:text,locationTz:text,serverTime:time});
export type Installation = z.infer<typeof InstallationSchema>;
export const SyncRequestSchema = z.object({requestId:id,installationId:id,events:z.array(PunchEventSchema).max(MAX_BATCH)}).strict().superRefine((v,ctx)=>{
  const ids=new Set<string>();
  let prev=0;
  for(const e of v.events){
    if(e.seq<=prev||ids.has(e.eventId)) ctx.addIssue({code:"custom",message:"events must have distinct IDs and ascending sequences"});
    prev=e.seq; ids.add(e.eventId);
  }
});
export type SyncRequest = z.infer<typeof SyncRequestSchema>;
export const RecordSchema = z.object({recordId:uuid7,employeeId:text,clockIn:time.nullable(),clockOut:time.nullable(),status:z.enum(["OPEN","CLOSED","ORPHAN_OUT"]),flags:z.array(z.string()),version:z.number().int().positive()}).superRefine((r,ctx)=>{
  if(!((r.status==="OPEN"&&r.clockIn&&!r.clockOut)||(r.status==="CLOSED"&&r.clockIn&&r.clockOut)||(r.status==="ORPHAN_OUT"&&!r.clockIn&&r.clockOut))) ctx.addIssue({code:"custom",message:"inconsistent record status"});
});
export type AttendanceRecord = z.infer<typeof RecordSchema>;
export type LogicalRecord = Omit<AttendanceRecord,"version">;
export const SnapshotSchema = z.object({locationId:text,businessDate:z.string().regex(/^\d{4}-\d{2}-\d{2}$/),windowStart:time,windowEnd:time,generatedAt:time,records:z.array(RecordSchema)}).superRefine((s,ctx)=>{
  if(Date.parse(s.windowStart)>=Date.parse(s.windowEnd)||new Set(s.records.map(r=>r.recordId)).size!==s.records.length) ctx.addIssue({code:"custom",message:"invalid snapshot"});
});
export type Snapshot = z.infer<typeof SnapshotSchema>;
export const SyncResponseSchema = z.object({requestId:id,serverTime:time,results:z.array(z.object({eventId:uuid7,status:z.enum(["ACCEPTED","DUPLICATE"])})),snapshot:SnapshotSchema});
export type SyncResponse = z.infer<typeof SyncResponseSchema>;
export function canonicalize(e:PunchEvent):string {
  return JSON.stringify([e.employeeId,e.type,new Date(e.wallTime).toISOString()]);
}
// Input must already be ordered by installation ordinal and sequence.
export function projectEmployee(events:readonly PunchEvent[]):LogicalRecord[]{
  const out:LogicalRecord[]=[]; let open:LogicalRecord|undefined;
  for(const e of events){
    const time=new Date(e.wallTime).toISOString();
    if(e.type==="CLOCK_IN"){
      if(open){open.flags.push("EXTRA_IN:"+e.eventId);continue;}
      open={recordId:e.eventId,employeeId:e.employeeId,clockIn:time,clockOut:null,status:"OPEN",flags:[]};
      out.push(open);
    }else if(open){
      open.clockOut=time;open.status="CLOSED";
      if(Date.parse(time)<Date.parse(open.clockIn!))open.flags.push("CLOCK_ANOMALY");
      open=undefined;
    }else out.push({recordId:e.eventId,employeeId:e.employeeId,clockIn:null,clockOut:time,status:"ORPHAN_OUT",flags:[]});
  }
  return out;
}
