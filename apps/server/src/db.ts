import type {Pool,PoolClient} from "pg";
export async function transaction<T>(pool:Pool,fn:(client:PoolClient)=>Promise<T>):Promise<T>{
  const c=await pool.connect();let discard=false;
  try{
    await c.query("BEGIN ISOLATION LEVEL READ COMMITTED");
    const value=await fn(c);await c.query("COMMIT");return value;
  }catch(e){try{await c.query("ROLLBACK");}catch{discard=true;}throw e;}finally{c.release(discard);}
}
export async function lock(c:PoolClient,namespace:string,...parts:string[]){
  await c.query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))",[JSON.stringify([namespace,...parts])]);
}
