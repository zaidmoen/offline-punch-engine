import {describe,it,expect} from "vitest";
import fc from "fast-check";
import {projectEmployee,type PunchEvent,canonicalize} from "../src";
const event=(seq:number,type:PunchEvent["type"],hour=8):PunchEvent=>({eventId:"00000000-0000-7000-8000-"+String(seq).padStart(12,"0"),seq,employeeId:"100",type,wallTime:new Date(Date.UTC(2026,11,3,hour)).toISOString()});
describe("deterministic attendance FSM",()=>{
  it("keeps duplicate clock-ins and orphan clock-outs observable",()=>{
    const events=[event(1,"CLOCK_IN"),event(2,"CLOCK_IN",9),event(3,"CLOCK_OUT",16),event(4,"CLOCK_OUT",17)];
    const r=projectEmployee(events);
    expect(r).toHaveLength(2);expect(r[0]).toMatchObject({recordId:events[0].eventId,status:"CLOSED",clockIn:events[0].wallTime,clockOut:events[2].wallTime,flags:["EXTRA_IN:"+events[1].eventId]});expect(r[1].status).toBe("ORPHAN_OUT");
  });
  it("flags negative duration without losing observations",()=>{expect(projectEmployee([event(1,"CLOCK_IN",16),event(2,"CLOCK_OUT",8)])[0].flags).toContain("CLOCK_ANOMALY");});
  it("canonicalizes equivalent offsets",()=>{const e=event(1,"CLOCK_IN");expect(canonicalize(e)).toBe(canonicalize({...e,wallTime:"2026-12-03T10:00:00+02:00"}));});
  it("is total, deterministic and preserves input",()=>{
    fc.assert(fc.property(fc.array(fc.constantFrom("CLOCK_IN" as const,"CLOCK_OUT" as const),{maxLength:200}),types=>{
      const events=types.map((type,i)=>event(i+1,type)),copy=JSON.stringify(events),a=projectEmployee(events);
      expect(a).toEqual(projectEmployee(events));expect(JSON.stringify(events)).toBe(copy);expect(a.filter(r=>r.status==="OPEN").length).toBeLessThanOrEqual(1);expect(new Set(a.map(r=>r.recordId)).size).toBe(a.length);
    }),{numRuns:500});
  });
});
