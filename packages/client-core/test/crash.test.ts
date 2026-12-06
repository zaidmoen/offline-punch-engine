import {it,expect} from "vitest";
import {spawn} from "node:child_process";
import {mkdtempSync,rmSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {openNodeStore} from "../adapters/betterSqlite";
import {getOrCreateBatch,view} from "../src";
it("recovers a committed punch and active batch after abrupt process termination",async()=>{
  const dir=mkdtempSync(join(tmpdir(),"punch-kill-")),path=join(dir,"punch.sqlite");
  try{
    const child=spawn(process.execPath,["--import","tsx",new URL("./fixtures/crash-child.ts",import.meta.url).pathname,path],{stdio:["ignore","pipe","pipe"]});
    let stderr="";
    child.stderr.on("data",d=>{stderr+=String(d);});
    const exit=new Promise<{code:number|null;signal:NodeJS.Signals|null}>((resolve,reject)=>{child.once("error",reject);child.once("exit",(code,signal)=>resolve({code,signal}));});
    let output="";
    child.stdout.on("data",d=>{output+=String(d);if(output.includes("READY"))child.kill("SIGKILL");});
    const timer=setTimeout(()=>child.kill("SIGKILL"),10000);
    const done=await exit.finally(()=>clearTimeout(timer));
    expect(output,stderr).toContain("READY");expect(done.signal).toBe("SIGKILL");
    const store=openNodeStore(path);
    try{const b=await getOrCreateBatch(store);expect(b?.request.events).toHaveLength(1);expect(b?.request.requestId).toBe(output.match(/READY ([^\s]+)/)?.[1]);expect((await view(store)).pending[0].seq).toBe(1);}
    finally{store.close();}
  }finally{rmSync(dir,{recursive:true,force:true});}
},15000);
