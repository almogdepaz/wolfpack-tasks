import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";
import type { TaskCore } from "./task-core";
import { wolfpackLocalHeaders } from "./wolfpack-local-auth";

export interface ContinuationOptions { fetch?: typeof fetch; baseUrl?: string; callerSession?: string }
interface Binding { id: string; item: string; bound: boolean; reported?: boolean; consumed?: boolean; error?: string; work?: Promise<void>; consumeRequested?: boolean; generation: number }
/** Task IDs and verbs define stable UUIDs, including retries after an uncertain response. */
function opId(taskId: string, verb: string): string {
 const bytes = createHash("sha256").update(JSON.stringify([taskId, verb])).digest().subarray(0,16);
 bytes[6] = (bytes[6]! & 15) | 80; bytes[8] = (bytes[8]! & 63) | 128;
 const h = bytes.toString("hex"); return `${h.slice(0,8)}-${h.slice(8,12)}-${h.slice(12,16)}-${h.slice(16,20)}-${h.slice(20)}`;
}
/** Best-effort RAM-only continuation bookkeeping, separate from task lifecycle authority. */
export function createTaskContinuation(options: ContinuationOptions = {}) {
 const bindings = new Map<string, Binding>();
 let generation=0;
 let lifetime=new AbortController();
 function current(b:Binding) { if(b.generation !== generation) throw new Error("CONTINUATION_RETIRED"); }
 // At most four HTTP exchanges; one coalesced work chain per bound task.
 let active = 0;
 const waiters: (()=>void)[] = [];
 async function exchange(url:string, init:RequestInit) {
  const signal=AbortSignal.any([lifetime.signal,AbortSignal.timeout(2000)]);
  if (active >= 4) await new Promise<void>(resolve=>waiters.push(resolve));
  else active++;
  try {
   signal.throwIfAborted();
   let abort:()=>void=()=>{};
   const aborted=new Promise<never>((_,reject)=>{abort=()=>reject(signal.reason);signal.addEventListener("abort",abort,{once:true});});
   try {
    return await Promise.race([(async()=>{
     const response=await (options.fetch ?? fetch)(url,{...init,signal});
     if(!response.ok)throw new Error(`CONTINUATION_HTTP_${response.status}`);
     return await response.json();
    })(),aborted]);
   } finally {signal.removeEventListener("abort",abort);} 
  } finally { const next = waiters.shift(); if (next) next(); else active--; }
 }
 function schedule(core:TaskCore, taskId:string, b:Binding, consume=false):Promise<void> {
  b.consumeRequested ||= consume;
  if (b.work) return b.work;
  b.work = (async()=>{ do { if(b.generation !== generation) break; const consume = b.consumeRequested; b.consumeRequested=false; await update(core,taskId,consume); } while(b.consumeRequested); })().finally(()=>{delete b.work;});
  return b.work;
 }
 async function foreground(core:TaskCore, taskId:string, b:Binding, consume=false) {
  let timer:ReturnType<typeof setTimeout> | undefined;
  const budget = new Promise<void>(resolve=>{timer=setTimeout(resolve,2000);});
  try { await Promise.race([schedule(core,taskId,b,consume),budget]); return status(b); }
  finally { clearTimeout(timer); }
 }
 async function request(verb:string, body:Record<string,unknown>) {
  const callerSession = options.callerSession ?? process.env.WOLFPACK_SESSION_ID;
  if (!callerSession) throw new Error("CONTINUATION_SESSION_REQUIRED");
  const port = process.env.WOLFPACK_PORT ?? "18790";
  if (!options.baseUrl && (!/^\d+$/.test(port) || +port < 1 || +port > 65535)) throw new Error("CONTINUATION_PORT_INVALID");
  const url = new URL(`/api/continuations/v1/${verb}`,options.baseUrl ?? `http://127.0.0.1:${port}`).href;
  const value = await exchange(url, {method:"POST",headers:wolfpackLocalHeaders(url,{"content-type":"application/json"}),body:JSON.stringify({...body,callerSession})}) as {ok?:boolean};
  if (value.ok !== true) throw new Error("CONTINUATION_INVALID_RESPONSE");
  return value;
 }
 function status(b:Binding) { return {bound:b.bound,...(b.work && {pending:true}),...(b.reported !== undefined && {reported:b.reported}),...(b.consumed !== undefined && {consumed:b.consumed}),...(b.error && {error:b.error})}; }
 async function update(core:TaskCore, taskId:string, consume=false) {
  const b = bindings.get(taskId); if (!b) return undefined;
  try {
   current(b);
   const base = {id:b.id,itemId:b.item};
   if (!b.bound) { await request("bind",{...base,taskId,opId:opId(taskId,"bind")}); current(b); b.bound=true; }
   const task = core.getTask(taskId);
   if (task && task.status !== "active" && !b.reported) {
    b.reported=false;
    const event = task.events.find(e=>e.type === `task.${task.status}`);
    const result = event?.payload.result as Record<string,unknown> | undefined;
    const ref = result?.continuationResultRef;
    await request("report",{...base,opId:opId(taskId,"report"),status:task.status === "completed" ? "completed" : "failed",...(typeof ref === "string" && isAbsolute(ref) && {resultRef:ref})}); current(b); b.reported=true;
   }
   if (consume && !b.consumed) {
    b.consumed=false;
    // Read the current digest: a child can enrich a presence-only plugin report.
    const callerSession = options.callerSession ?? process.env.WOLFPACK_SESSION_ID;
    const url = new URL("/api/continuations/v1/get",options.baseUrl ?? `http://127.0.0.1:${process.env.WOLFPACK_PORT ?? "18790"}`); url.searchParams.set("id",b.id);
    const view = await exchange(url.href,{headers:wolfpackLocalHeaders(url.href)}) as {record:{items:{id:string;outcome?:{status:string;digest?:string}}[]}};
    current(b);
    const outcome = view.record.items.find(i=>i.id === b.item)?.outcome;
    if (!outcome) throw new Error("CONTINUATION_OUTCOME_MISSING");
    await request("consume",{...base,status:outcome.status,...(outcome.digest !== undefined && {digest:outcome.digest}),callerSession,opId:opId(taskId,"consume")}); current(b); b.consumed=true;
   }
   delete b.error;
  } catch (error) {
   if(b.generation !== generation) return undefined;
   const message = error instanceof Error ? error.message : "";
   b.error = /^CONTINUATION_[A-Z_0-9]{1,64}$/.test(message) ? message : "CONTINUATION_UNAVAILABLE";
   console.error("wolfpack-tasks: continuation",{taskId,...status(b)});
  }
  return status(b);
 }
 return {
  bind(core:TaskCore,taskId:string,target:{id:string;item:string}) { const b:Binding={...target,bound:false,generation}; bindings.set(taskId,b); return foreground(core,taskId,b); },
  consume(core:TaskCore,taskId:string) { const b=bindings.get(taskId); return b ? foreground(core,taskId,b,true) : undefined; },
  hasBindings() { return bindings.size > 0; },
  has(taskId:string) { return bindings.has(taskId); },
  refresh(core:TaskCore) { for (const [id,b] of bindings) if (!b.reported && !b.error && !b.work) void schedule(core,id,b); },
  status(taskId:string) { const b = bindings.get(taskId); return b ? status(b) : undefined; },
  clear() { generation++; lifetime.abort(); lifetime=new AbortController(); bindings.clear(); },
 };
}
