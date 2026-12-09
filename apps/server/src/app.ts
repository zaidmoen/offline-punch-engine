import Fastify from "fastify";
import {randomBytes,randomUUID} from "node:crypto";
import type {Pool} from "pg";
import {RegistrationSchema,SyncRequestSchema,PunchEventSchema} from "@offline/shared";
import {transaction} from "./db";
import {equals,hash,ProtocolError,syncInTransaction} from "./sync";
export function buildApp(pool:Pool,options:{clock?:()=>Date;lookbackHours?:number;logger?:boolean}={}){
  const app=Fastify({logger:options.logger??false,bodyLimit:256*1024});
  const clock=options.clock??(()=>new Date()),lookback=options.lookbackHours??24;
  if(!Number.isFinite(lookback)||lookback<0)throw new Error("Invalid lookback");
  app.get("/health",async()=>{await pool.query("SELECT 1");return {ok:true};});
  app.setErrorHandler((err,_req,reply)=>{
    if(err instanceof ProtocolError)return reply.code(err.status).send({code:err.code,...(err.eventId?{eventId:err.eventId}:{})});
    const status=(err as {statusCode?:number}).statusCode;
    if(status&&status<500)return reply.code(status).send({code:"INVALID_HTTP_REQUEST"});
    app.log.error(err);return reply.code(500).send({code:"INTERNAL_ERROR"});
  });
  app.post("/v1/installations",async(req,reply)=>{
    const p=RegistrationSchema.safeParse(req.body);if(!p.success)throw new ProtocolError(400,"INVALID_ENVELOPE");
    const b=p.data;
    const result=await transaction(pool,async c=>{
      const loc=(await c.query<{tz:string;enrollment_secret_hash:Buffer}>("SELECT tz,enrollment_secret_hash FROM locations WHERE location_id=$1",[b.locationId])).rows[0];
      if(!loc||!equals(loc.enrollment_secret_hash,hash(b.enrollmentSecret)))throw new ProtocolError(401,"UNAUTHORIZED");
      const installationId=randomUUID(),token=randomBytes(32).toString("base64url");
      await c.query("INSERT INTO installations(installation_id,location_id,token_hash) VALUES($1,$2,$3)",[installationId,b.locationId,hash(token)]);
      return {installationId,token,locationId:b.locationId,locationTz:loc.tz,serverTime:clock().toISOString()};
    });
    return reply.code(201).send(result);
  });
  app.post("/v1/sync",async(req,reply)=>{
    const token=req.headers.authorization?.match(/^Bearer (\S+)$/)?.[1];
    if(!token)throw new ProtocolError(401,"UNAUTHORIZED");
    const p=SyncRequestSchema.safeParse(req.body);
    if(!p.success){
      const raw=req.body as {events?:unknown[]}|null;
      if(Array.isArray(raw?.events)){
        for(const e of raw.events)if(!PunchEventSchema.safeParse(e).success)throw new ProtocolError(422,"INVALID_EVENT");
      }
      throw new ProtocolError(400,"INVALID_ENVELOPE");
    }
    const response=await transaction(pool,c=>syncInTransaction(c,p.data,token,clock,lookback));
    return reply.code(200).send(response);
  });
  return app;
}
