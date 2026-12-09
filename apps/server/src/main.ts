import pg from "pg";
import {buildApp} from "./app";
const {Pool}=pg;
async function main(){
  if(!process.env.DATABASE_URL)throw new Error("DATABASE_URL is required");
  const pool=new Pool({connectionString:process.env.DATABASE_URL});
  const app=buildApp(pool,{logger:true,lookbackHours:Number(process.env.OPEN_LOOKBACK_HOURS??24)});
  const close=async()=>{await app.close();await pool.end();};
  process.once("SIGTERM",()=>void close());process.once("SIGINT",()=>void close());
  try{await app.listen({host:process.env.HOST??"127.0.0.1",port:Number(process.env.PORT??3000)});}catch(e){await close();throw e;}
}
main().catch(e=>{console.error(e);process.exitCode=1;});
