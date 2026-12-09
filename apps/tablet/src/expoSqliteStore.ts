import * as SQLite from "expo-sqlite";
import {Serial,pragmas,schema,type LocalStore,type Tx,type Value} from "@offline/client-core";
export async function openTabletStore():Promise<LocalStore>{
  const db=await SQLite.openDatabaseAsync("punch.sqlite");
  await db.execAsync(pragmas);
  await db.execAsync(schema);
  const serial=new Serial();
  const tx:Tx={async run(sql:string,...args:Value[]){await db.runAsync(sql,...args);},async all<T>(sql:string,...args:Value[]){return db.getAllAsync<T>(sql,...args);}};
  return {transaction(fn){return serial.run(async()=>{
    await db.execAsync("BEGIN IMMEDIATE");
    try{const result=await fn(tx);await db.execAsync("COMMIT");return result;}catch(e){try{await db.execAsync("ROLLBACK");}catch{}throw e;}
  });}};
}
