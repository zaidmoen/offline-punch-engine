import {afterEach,describe,expect,it} from "vitest";
import {mkdtempSync,rmSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {openNodeStore} from "../adapters/betterSqlite";
import {enroll,recordPunch,getOrCreateBatch,installResponse,view,SyncWorker,validateResponse,backoff,type Transport} from "../src";
import type {SyncRequest,SyncResponse} from "@offline/shared";
const dirs:string[]=[];
const now=()=>new Date("2026-12-03T08:00:00Z");
const installation={installationId:"00000000-0000-4000-8000-000000000001",token:"demo",locationId:"demo",locationTz:"UTC",serverTime:now().toISOString()};
function response(r:SyncRequest):SyncResponse{return {requestId:r.requestId,serverTime:now().toISOString(),results:r.events.map(e=>({eventId:e.eventId,status:"ACCEPTED"})),snapshot:{locationId:"demo",businessDate:"2026-12-03",windowStart:"2026-12-03T00:00:00Z",windowEnd:"2026-12-04T00:00:00Z",generatedAt:now().toISOString(),records:[]}};}
async function setup(){const dir=mkdtempSync(join(tmpdir(),"punch-"));dirs.push(dir);const path=join(dir,"test.sqlite"),store=openNodeStore(path);await enroll(store,installation);return {store,path};}
afterEach(()=>{for(const d of dirs.splice(0))rmSync(d,{recursive:true,force:true});});
describe("persistent offline client",()=>{
  it("recovers exact batch after restart and ignores changed batch size",async()=>{
    const {store,path}=await setup();await recordPunch(store,"100","CLOCK_IN",now);await recordPunch(store,"100","CLOCK_OUT",now);const b=(await getOrCreateBatch(store,1))!;
    await recordPunch(store,"101","CLOCK_IN",now);store.close();
    const recovered=openNodeStore(path);try{expect((await getOrCreateBatch(recovered,100))!.request).toEqual(b.request);expect(await installResponse(recovered,response(b.request))).toBe("CONTINUE");expect((await view(recovered)).pending.map(e=>e.seq)).toEqual([2,3]);}finally{recovered.close();}
  });
  it("serializes concurrent punches and rolls back failed transactions",async()=>{
    const {store}=await setup();try{const e=await Promise.all(Array.from({length:25},()=>recordPunch(store,"100","CLOCK_IN",now)));expect(e.map(x=>x.seq)).toEqual(Array.from({length:25},(_,i)=>i+1));
    await expect(store.transaction(async tx=>{await tx.run("DELETE FROM outbox");throw Error("crash");})).rejects.toThrow("crash");expect((await view(store)).pending).toHaveLength(25);}finally{store.close();}
  });
  it("rejects partial, duplicate, wrong-location and stale acknowledgments",async()=>{
    const {store}=await setup();try{await recordPunch(store,"100","CLOCK_IN",now);await recordPunch(store,"100","CLOCK_OUT",now);const b=(await getOrCreateBatch(store))!,r=response(b.request);
    for(const invalid of [{...r,results:[]},{...r,results:[r.results[0],r.results[0]]},{...r,snapshot:{...r.snapshot,locationId:"wrong"}}]){expect(validateResponse(invalid,b.request,"demo")).toBeNull();expect(await installResponse(store,invalid)).toBe("INVALID");}
    expect(await installResponse(store,{...r,requestId:"00000000-0000-4000-8000-000000000002"})).toBe("STALE");
    expect((await view(store)).pending).toHaveLength(2);
    expect(await installResponse(store,r)).toBe("DONE");expect((await view(store)).pending).toHaveLength(0);}finally{store.close();}
  });
  it("retries identical request on lost response and blocks permanent failures",async()=>{
    const {store}=await setup();try{await recordPunch(store,"100","CLOCK_IN",now);const requests:SyncRequest[]=[];
    const t:Transport={async sync(r){requests.push(r);if(requests.length===1)throw Error("lost response");return {status:200,body:response(r)};}};
    await new SyncWorker(store,t,100,async()=>{}).trigger();expect(requests[0]).toEqual(requests[1]);expect((await view(store)).pending).toHaveLength(0);
    await recordPunch(store,"100","CLOCK_OUT",now);await new SyncWorker(store,{async sync(){return {status:409,body:{code:"SEQUENCE_REUSED"}};}}).trigger();expect((await view(store)).state?.status).toBe("BLOCKED");await recordPunch(store,"101","CLOCK_IN",now);expect((await view(store)).pending).toHaveLength(2);}finally{store.close();}
  });
  it("persists zero-member refresh while a new punch arrives",async()=>{const {store}=await setup();try{const b=(await getOrCreateBatch(store))!;expect(b.request.events).toHaveLength(0);await recordPunch(store,"100","CLOCK_IN",now);expect((await getOrCreateBatch(store))!.request).toEqual(b.request);expect(await installResponse(store,response(b.request))).toBe("CONTINUE");}finally{store.close();}});
  it("bounds backoff",()=>{expect(backoff(999,()=>0.999)).toBeLessThan(60000);expect(backoff(0,()=>0.5)).toBe(500);});
});
