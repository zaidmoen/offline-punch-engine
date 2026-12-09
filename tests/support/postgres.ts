import {PostgreSqlContainer} from "@testcontainers/postgresql";
import pg from "pg";
import {readFileSync} from "node:fs";
import {buildApp} from "@offline/server";
import type {Installation,SyncRequest,SyncResponse} from "@offline/shared";
const {Pool}=pg;
export const clock=()=>new Date("2026-12-03T14:00:00Z");
export async function fixture(){
  const container=await new PostgreSqlContainer("postgres:16").withDatabase("punch").withUsername("punch_admin").withPassword("punch_demo_admin_password").start();
  const admin=new Pool({connectionString:container.getConnectionUri()});
  try{
    for(const name of ["001_init.sql","002_demo.sql"])await admin.query(readFileSync(new URL("../../apps/server/migrations/"+name,import.meta.url),"utf8"));
    const url=new URL(container.getConnectionUri());url.username="punch_app";url.password="punch_demo_app_password";
    const pool=new Pool({connectionString:url.toString()});
    const app=buildApp(pool,{clock});
    await app.ready();
    return {admin,pool,app,async reset(){await admin.query("TRUNCATE attendance_records,punch_events,installations RESTART IDENTITY");},async close(){await app.close();await pool.end();await admin.end();await container.stop();}};
  }catch(e){await admin.end();await container.stop();throw e;}
}
export type Fixture=Awaited<ReturnType<typeof fixture>>;
export async function register(f:Fixture,locationId="demo"):Promise<Installation>{
  const r=await f.app.inject({method:"POST",url:"/v1/installations",payload:{locationId,deviceLabel:"test",enrollmentSecret:"demo-enrollment"}});
  if(r.statusCode!==201)throw Error(r.body);return r.json();
}
export async function post(f:Fixture,request:SyncRequest,token:string){
  const r=await f.app.inject({method:"POST",url:"/v1/sync",headers:{authorization:"Bearer "+token},payload:request});return {status:r.statusCode,body:r.json() as unknown};
}
export async function snapshot(f:Fixture,installation:Installation):Promise<SyncResponse>{
  const {randomUUID}=await import("node:crypto");
  const r=await post(f,{requestId:randomUUID(),installationId:installation.installationId,events:[]},installation.token);
  if(r.status!==200)throw Error(JSON.stringify(r.body));return r.body as SyncResponse;
}
