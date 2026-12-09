import {afterAll,beforeAll,beforeEach,describe,expect,it} from "vitest";
import {randomUUID} from "node:crypto";
import {fixture,register,post,snapshot,type Fixture} from "../../../tests/support/postgres";
import type {Installation,PunchEvent,SyncRequest,SyncResponse} from "@offline/shared";
let f:Fixture;
const event=(n:number,type:PunchEvent["type"],employeeId="100"):PunchEvent=>({eventId:"00000000-0000-7000-8000-"+String(n).padStart(12,"0"),seq:n,employeeId,type,wallTime:type==="CLOCK_IN"?"2026-12-03T08:00:00+02:00":"2026-12-03T16:00:00+02:00"});
const request=(i:Installation,events:PunchEvent[]):SyncRequest=>({requestId:randomUUID(),installationId:i.installationId,events});
beforeAll(async()=>{f=await fixture();},120000);
beforeEach(async()=>{await f.reset();});
afterAll(async()=>{await f?.close();},30000);
describe("PostgreSQL sync protocol",()=>{
  it("retries a committed batch without double-applying or incrementing version",async()=>{
    const i=await register(f);const a=await post(f,request(i,[event(1,"CLOCK_IN")]),i.token);expect(a.status).toBe(200);
    const q=request(i,[event(2,"CLOCK_OUT")]);const b=await post(f,q,i.token);const c=await post(f,q,i.token);
    expect(b.status).toBe(200);expect(c.status).toBe(200);const body=c.body as SyncResponse;
    expect(body.results[0].status).toBe("DUPLICATE");expect(body.snapshot.records[0]).toMatchObject({status:"CLOSED",version:2});
    expect((await f.admin.query("SELECT COUNT(*)::int AS n FROM punch_events")).rows[0].n).toBe(2);
  });
  it("serializes concurrent duplicates",async()=>{
    const i=await register(f),q=request(i,[event(1,"CLOCK_IN")]);
    const r=await Promise.all([post(f,q,i.token),post(f,q,i.token)]);expect(r.map(x=>x.status)).toEqual([200,200]);expect(r.map(x=>(x.body as SyncResponse).results[0].status).sort()).toEqual(["ACCEPTED","DUPLICATE"]);expect((await snapshot(f,i)).snapshot.records[0].version).toBe(1);
  });
  it("rolls back entire batch for payload mismatch and sequence reuse",async()=>{
    const i=await register(f);await post(f,request(i,[event(2,"CLOCK_IN")]),i.token);
    const bad=await post(f,request(i,[event(1,"CLOCK_IN"),{...event(2,"CLOCK_OUT")}]),i.token);expect(bad.status).toBe(422);
    expect((await f.admin.query("SELECT COUNT(*)::int AS n FROM punch_events")).rows[0].n).toBe(1);
    const collision=await post(f,request(i,[{...event(3,"CLOCK_OUT"),seq:2}]),i.token);expect(collision.status).toBe(409);
  });
  it("scopes employees, locks and snapshots by location",async()=>{
    const a=await register(f),b=await register(f,"demo-2");
    const results=await Promise.all([post(f,request(a,[event(1,"CLOCK_IN")]),a.token),post(f,request(b,[event(2,"CLOCK_OUT")]),b.token)]);
    expect(results.map(x=>x.status)).toEqual([200,200]);expect((await snapshot(f,a)).snapshot.records[0].status).toBe("OPEN");expect((await snapshot(f,b)).snapshot.records[0].status).toBe("ORPHAN_OUT");
  });
  it("replays in installation ordinal order even if arrival is reversed",async()=>{
    const a=await register(f),b=await register(f);await post(f,request(b,[event(2,"CLOCK_OUT")]),b.token);await post(f,request(a,[event(1,"CLOCK_IN")]),a.token);
    const r=(await snapshot(f,a)).snapshot.records;expect(r).toHaveLength(1);expect(r[0]).toMatchObject({status:"CLOSED",recordId:event(1,"CLOCK_IN").eventId});
  });
  it("serializes concurrent events for the same employee across installations",async()=>{
    const a=await register(f),b=await register(f);
    const r=await Promise.all([post(f,request(a,[event(1,"CLOCK_IN")]),a.token),post(f,request(b,[event(2,"CLOCK_OUT")]),b.token)]);
    expect(r.map(x=>x.status)).toEqual([200,200]);expect((await snapshot(f,a)).snapshot.records).toMatchObject([{status:"CLOSED",recordId:event(1,"CLOCK_IN").eventId}]);
  });
  it("preserves unknown employees and denies journal mutation",async()=>{
    const i=await register(f);const r=await post(f,request(i,[event(1,"CLOCK_IN","unknown")]),i.token);expect(r.status).toBe(200);expect((r.body as SyncResponse).snapshot.records[0].flags).toContain("UNKNOWN_EMPLOYEE");
    await expect(f.pool.query("UPDATE punch_events SET seq=9")).rejects.toMatchObject({code:"42501"});await expect(f.pool.query("DELETE FROM punch_events")).rejects.toMatchObject({code:"42501"});
  });
  it("rejects mismatched installation credentials",async()=>{const a=await register(f),b=await register(f);expect((await post(f,request(a,[event(1,"CLOCK_IN")]),b.token)).status).toBe(401);});
});
