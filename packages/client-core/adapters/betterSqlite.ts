import Database from "better-sqlite3";
import {Serial,type LocalStore,type Tx,type Value} from "../src/store";
import {pragmas,schema} from "../src/schema";
export function openNodeStore(path:string):LocalStore&{close():void}{
  const db=new Database(path);db.exec(pragmas);db.exec(schema);const serial=new Serial();
  const tx:Tx={async run(sql:string,...args:Value[]){db.prepare(sql).run(...args);},async all<T>(sql:string,...args:Value[]){return db.prepare(sql).all(...args) as T[];}};
  return {transaction(fn){return serial.run(async()=>{db.exec("BEGIN IMMEDIATE");try{const value=await fn(tx);db.exec("COMMIT");return value;}catch(e){if(db.inTransaction)db.exec("ROLLBACK");throw e;}});},close(){db.close();}};
}
