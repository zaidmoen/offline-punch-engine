import {openNodeStore} from "../../adapters/betterSqlite";
import {enroll,recordPunch,getOrCreateBatch} from "../../src";
async function main(){
 const store=openNodeStore(process.argv[2]);
 await enroll(store,{installationId:"00000000-0000-4000-8000-000000000001",token:"demo",locationId:"demo",locationTz:"UTC",serverTime:"2026-12-03T08:00:00Z"});
 await recordPunch(store,"100","CLOCK_IN");
 const b=await getOrCreateBatch(store);
 console.log("READY "+b!.request.requestId);
 setInterval(()=>{},1000);
}
main().catch(e=>{console.error(e);process.exitCode=1;});
