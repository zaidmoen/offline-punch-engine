export type Value=string|number|null;
export interface Tx {
  run(sql:string,...args:Value[]):Promise<void>;
  all<T>(sql:string,...args:Value[]):Promise<T[]>;
}
export interface LocalStore { transaction<T>(fn:(tx:Tx)=>Promise<T>):Promise<T>; }
export async function first<T>(tx:Tx,sql:string,...args:Value[]):Promise<T|undefined>{return (await tx.all<T>(sql,...args))[0];}
// Serializes reads as well as writes, preventing unrelated queries from entering an open transaction.
export class Serial {
  private tail:Promise<unknown>=Promise.resolve();
  run<T>(fn:()=>Promise<T>):Promise<T>{
    const task=this.tail.then(fn,fn);this.tail=task.catch(()=>{});return task;
  }
}
