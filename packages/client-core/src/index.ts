import { v4,v7 } from "uuid";
import { InstallationSchema, PunchEventSchema, SyncResponseSchema, MAX_BATCH, type Installation,type PunchEvent,type PunchType,type SyncRequest,type SyncResponse,type AttendanceRecord } from "@offline/shared";
import {first,type LocalStore,type Tx} from "./store";
export * from "./store";export * from "./schema";
type Inst={installation_id:string;token:string;location_id:string;location_tz:string;next_seq:number};
type Batch={request_id:string;attempts:number};
type State={status:"OK"|"BLOCKED";blocked_code:string|null;blocked_event_id:string|null;last_error:string|null;last_success_at:string|null};
const punchSelect="SELECT event_id AS eventId,seq,employee_id AS employeeId,type,wall_time AS wallTime FROM outbox";
async function installation(tx:Tx){const r=await first<Inst>(tx,"SELECT * FROM installation WHERE id=1");if(!r)throw new Error("Tablet is not enrolled");return r;}
export async function enroll(store:LocalStore,input:Installation){
  const i=InstallationSchema.parse(input);
  await store.transaction(async tx=>{
    if(await first(tx,"SELECT id FROM installation"))throw new Error("Already enrolled; do not reset pending events");
    await tx.run("INSERT INTO installation(id,installation_id,token,location_id,location_tz) VALUES(1,?,?,?,?)",i.installationId,i.token,i.locationId,i.locationTz);
  });
}
export async function recordPunch(store:LocalStore,employeeId:string,type:PunchType,now=()=>new Date(),newId=()=>v7()):Promise<PunchEvent>{
  return store.transaction(async tx=>{
    const i=await installation(tx),wallTime=now().toISOString();
    const e=PunchEventSchema.parse({eventId:newId(),seq:i.next_seq,employeeId,type,wallTime});
    await tx.run("INSERT INTO outbox(seq,event_id,employee_id,type,wall_time,created_at) VALUES(?,?,?,?,?,?)",e.seq,e.eventId,e.employeeId,e.type,e.wallTime,wallTime);
    await tx.run("UPDATE installation SET next_seq=next_seq+1 WHERE id=1");
    return e;
  });
}
export async function getOrCreateBatch(store:LocalStore,size=MAX_BATCH){
  if(!Number.isInteger(size)||size<1||size>MAX_BATCH)throw new Error("Invalid batch size");
  return store.transaction(async tx=>{
    const i=await installation(tx);
    const state=await first<State>(tx,"SELECT * FROM sync_state WHERE id=1");
    if(state?.status==="BLOCKED")return null;
    let b=await first<Batch>(tx,"SELECT * FROM active_batch WHERE id=1");
    if(!b){
      b={request_id:v4(),attempts:0};
      await tx.run("INSERT INTO active_batch(id,request_id,created_at) VALUES(1,?,?)",b.request_id,new Date().toISOString());
      await tx.run("INSERT INTO active_batch_member(seq) SELECT seq FROM outbox ORDER BY seq LIMIT ?",size);
    }
    const events=await tx.all<PunchEvent>(punchSelect+" WHERE seq IN(SELECT seq FROM active_batch_member) ORDER BY seq");
    return {request:{requestId:b.request_id,installationId:i.installation_id,events} satisfies SyncRequest,token:i.token,locationId:i.location_id,attempts:b.attempts};
  });
}
export function validateResponse(raw:unknown,request:SyncRequest,locationId:string):SyncResponse|null{
  const p=SyncResponseSchema.safeParse(raw);if(!p.success)return null;
  const r=p.data,ids=new Set(request.events.map(e=>e.eventId));
  if(r.requestId!==request.requestId||r.snapshot.locationId!==locationId||r.results.length!==ids.size)return null;
  for(const a of r.results)if(!ids.delete(a.eventId))return null;
  return ids.size===0?r:null;
}
export async function installResponse(store:LocalStore,raw:unknown){
  return store.transaction(async tx=>{
    const b=await first<Batch>(tx,"SELECT * FROM active_batch WHERE id=1");
    if(!b||typeof raw!=="object"||raw===null||!("requestId" in raw)||raw.requestId!==b.request_id)return "STALE" as const;
    const i=await installation(tx);
    const events=await tx.all<PunchEvent>(punchSelect+" WHERE seq IN(SELECT seq FROM active_batch_member) ORDER BY seq");
    const response=validateResponse(raw,{requestId:b.request_id,installationId:i.installation_id,events},i.location_id);
    if(!response)return "INVALID" as const;
    const s=response.snapshot,now=new Date().toISOString();
    await tx.run("DELETE FROM snapshot_record");
    for(const r of s.records)await tx.run("INSERT INTO snapshot_record VALUES(?,?,?,?,?,?,?)",r.recordId,r.employeeId,r.clockIn,r.clockOut,r.status,JSON.stringify(r.flags),r.version);
    await tx.run("INSERT OR REPLACE INTO snapshot_meta VALUES(1,?,?,?,?,?)",s.businessDate,s.windowStart,s.windowEnd,s.generatedAt,now);
    await tx.run("DELETE FROM active_batch_member");
    for(const e of events)await tx.run("DELETE FROM outbox WHERE seq=?",e.seq);
    await tx.run("DELETE FROM active_batch");
    await tx.run("UPDATE sync_state SET status='OK',blocked_code=NULL,blocked_event_id=NULL,last_error=NULL,last_success_at=? WHERE id=1",now);
    return (await first<{n:number}>(tx,"SELECT COUNT(*) AS n FROM outbox"))!.n?"CONTINUE" as const:"DONE" as const;
  });
}
export interface Transport { sync(request:SyncRequest,token:string):Promise<{status:number;body:unknown}>; }
export function httpTransport(base:string):Transport{
  return {async sync(request,token){
    const ctrl=new AbortController(),timer=setTimeout(()=>ctrl.abort(),15000);
    try{const r=await fetch(base.replace(/\/$/,"")+"/v1/sync",{method:"POST",headers:{"Content-Type":"application/json",Authorization:"Bearer "+token},body:JSON.stringify(request),signal:ctrl.signal});return {status:r.status,body:await r.json().catch(()=>null)};}finally{clearTimeout(timer);}
  }};
}
export const backoff=(attempts:number,random=Math.random)=>Math.floor(random()*Math.min(60000,1000*2**Math.min(16,Math.max(0,attempts))));
export class SyncWorker {
  private running:Promise<void>|null=null;
  private requested=false;
  constructor(private store:LocalStore,private transport:Transport,private size=MAX_BATCH,private sleep=(ms:number)=>new Promise<void>(r=>setTimeout(r,ms)),private onChange=()=>{}){}
  trigger():Promise<void>{
    this.requested=true;
    if(!this.running){this.running=this.run().finally(()=>{this.running=null;if(this.requested)void this.trigger().catch(()=>{});});}
    return this.running;
  }
  private async run(){
    while(this.requested){
      this.requested=false;
      for(;;){
        const b=await getOrCreateBatch(this.store,this.size);if(!b)break;
        let resp:{status:number;body:unknown}|undefined;
        try{resp=await this.transport.sync(b.request,b.token);}catch{}
        if(resp&&[400,401,403,409,422].includes(resp.status)){
          const body=(resp.body??{}) as {code?:string;eventId?:string};
          await this.store.transaction(async tx=>{await tx.run("UPDATE sync_state SET status='BLOCKED',blocked_code=?,blocked_event_id=?,last_error=? WHERE id=1",typeof body.code==="string"?body.code:"HTTP_"+resp!.status,typeof body.eventId==="string"?body.eventId:null,"Permanent sync rejection");});
          this.onChange();break;
        }
        if(resp?.status===200&&validateResponse(resp.body,b.request,b.locationId)){
          const r=await installResponse(this.store,resp.body);this.onChange();
          if(r==="CONTINUE")continue;if(r==="DONE"||r==="STALE")break;
        }
        await this.store.transaction(async tx=>{
          await tx.run("UPDATE active_batch SET attempts=attempts+1 WHERE request_id=?",b.request.requestId);
          await tx.run("UPDATE sync_state SET last_error=? WHERE id=1",resp?"Retryable HTTP/protocol error: "+resp.status:"Network unavailable");
        });
        this.onChange();await this.sleep(backoff(b.attempts));
      }
    }
  }
}
export async function view(store:LocalStore){
  return store.transaction(async tx=>{
    const rows=await tx.all<Omit<AttendanceRecord,"flags">&{flags:string}>("SELECT record_id AS recordId,employee_id AS employeeId,clock_in AS clockIn,clock_out AS clockOut,status,flags,version FROM snapshot_record ORDER BY employee_id,record_id");
    return {records:rows.map(r=>({...r,flags:JSON.parse(r.flags) as string[]})),pending:await tx.all<PunchEvent>(punchSelect+" ORDER BY seq"),state:await first<State>(tx,"SELECT * FROM sync_state WHERE id=1"),enrolled:!!await first(tx,"SELECT id FROM installation WHERE id=1"),meta:await first<{business_date:string;installed_at:string}>(tx,"SELECT * FROM snapshot_meta WHERE id=1")};
  });
}
