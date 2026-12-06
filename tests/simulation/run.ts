import assert from "node:assert/strict";
import {mkdtempSync,rmSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {openNodeStore} from "@offline/client-core/node";
import {enroll,recordPunch,getOrCreateBatch,installResponse,view,SyncWorker,type Transport} from "@offline/client-core";
import {projectEmployee,type PunchEvent,type SyncResponse} from "@offline/shared";
import {fixture,register,post,snapshot,type Fixture} from "../support/postgres";
function random(seed:number){let x=seed||1;return()=>{x^=x<<13;x^=x>>>17;x^=x<<5;return (x>>>0)/4294967296;};}
async function run(f:Fixture,seed:number){
  const rng=random(seed);await f.reset();const i=await register(f);
  const dir=mkdtempSync(join(tmpdir(),"punch-sim-")),path=join(dir,"tablet.sqlite");
  let store=openNodeStore(path);
  const confirmed:PunchEvent[]=[];const installed=new Set<string>();
  const choose=(n:number)=>Math.floor(rng()*n);
  const punch=async()=>{const e=await recordPunch(store,"100",rng()<.5?"CLOCK_IN":"CLOCK_OUT",()=>new Date(Date.UTC(2026,11,3,7,confirmed.length)));confirmed.push(e);};
  const restart=()=>{store.close();store=openNodeStore(path);};
  async function invariant(){
    const pending=(await view(store)).pending;const journal=(await f.admin.query<{event_id:string}>("SELECT event_id FROM punch_events")).rows;
    const durable=new Set([...pending.map(e=>e.eventId),...journal.map(e=>e.event_id)]);
    for(const e of confirmed)assert(durable.has(e.eventId),"I1: missing confirmed observation");
    for(const e of pending)assert(!installed.has(e.eventId),"X: installed observation still pending");
    // Confirm actual local projection against the history known at the last atomic installation.
    const local=(await view(store)).records.map(({version,...r})=>r);
    const expected=projectEmployee(confirmed.filter(e=>installed.has(e.eventId)));
    assert.deepEqual(local.sort((a,b)=>a.recordId.localeCompare(b.recordId)),expected.sort((a,b)=>a.recordId.localeCompare(b.recordId)),"X: local snapshot mismatch");
  }
  try{
    await enroll(store,i);
    for(let step=0;step<20;step++){
      if(choose(3)===0){await punch();await invariant();continue;}
      const b=(await getOrCreateBatch(store,1+choose(4)))!;
      if(choose(4)===0){restart();assert.deepEqual((await getOrCreateBatch(store,1))!.request,b.request);}
      if(choose(3)===0){await punch();await invariant();}
      if(choose(4)===0){await invariant();continue;} // drop request
      const result=await post(f,b.request,b.token);assert.equal(result.status,200);
      if(choose(4)===0){restart();await invariant();continue;} // drop response after server commit
      if(choose(4)===0){const dup=await post(f,b.request,b.token);assert.equal(dup.status,200);assert((dup.body as SyncResponse).results.every(r=>r.status==="DUPLICATE"));}
      if(choose(4)===0){await new Promise(r=>setTimeout(r,2));}
      if(choose(4)===0){const bad={...(result.body as SyncResponse),requestId:"00000000-0000-4000-8000-000000000000"};assert.equal(await installResponse(store,bad),"STALE");}
      const outcome=await installResponse(store,result.body);assert(["CONTINUE","DONE"].includes(outcome));for(const e of b.request.events)installed.add(e.eventId);
      await invariant();
    }
    const transport:Transport={async sync(req,token){return post(f,req,token);}};
    await new SyncWorker(store,transport,3,async()=>{}).trigger();
    const v=await view(store);assert.equal(v.pending.length,0);assert.deepEqual(v.records,(await snapshot(f,i)).snapshot.records,"I5: convergence");
    assert.equal((await f.admin.query("SELECT COUNT(*)::int AS n FROM punch_events")).rows[0].n,confirmed.length,"I2: exact journal cardinality");
  }finally{store.close();rmSync(dir,{recursive:true,force:true});}
}
async function main(){
  const at=process.argv.indexOf("--runs"),runs=at>=0?Number(process.argv[at+1]):20;
  const seedAt=process.argv.indexOf("--seed"),start=seedAt>=0?Number(process.argv[seedAt+1]):1;
  if(!Number.isSafeInteger(runs)||runs<1||!Number.isSafeInteger(start)||start<1)throw Error("Invalid runs or seed");
  const f=await fixture();try{
    for(let n=0;n<runs;n++){const seed=start+n;try{await run(f,seed);}catch(e){console.error("Failed seed",seed);throw e;}if((n+1)%100===0)console.log("Completed",n+1);}
    console.log("Verified simulation runs:",runs);
  }finally{await f.close();}
}
main().catch(e=>{console.error(e);process.exitCode=1;});
