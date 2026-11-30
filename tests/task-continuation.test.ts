import { expect, test } from "bun:test";
import { createAgentTaskRuntime } from "../src/agent-task-runtime";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";

test("runtime binds only opted-in sends and consumes after canonical terminal", async () => {
 const relay = createInMemoryTaskRelay("memory");
 const core = createTaskCore({endpoint:{relay:"memory",id:"parent"},relay,store:createTaskStore()});
 const child = createTaskCore({endpoint:{relay:"memory",id:"child"},relay,store:createTaskStore()});
 await core.connect(); await child.connect();
 const calls: any[] = [];
 const request = async (_url: any, init: any) => { const body = init?.body ? JSON.parse(init.body) : {}; calls.push(body); return Response.json({ok:true,record:{items:[{id:"review",outcome:{status:"completed"}}]},result:{duplicate:true}}); };
 const runtime = createAgentTaskRuntime({sendMessage(){},appendEntry(){}},core,undefined,{fetch:request as typeof fetch,callerSession:"owner",baseUrl:"http://127.0.0.1:12345"});
 const invoke = async (name:string, params:any) => (await runtime.tools.find(t=>t.name===name)!.execute("call",params,undefined,undefined,{} as any)).details as any;
 const plain = await invoke("agent_task_send",{to:child.endpoint,task:"plain"});
 expect(plain.continuation).toBeUndefined(); expect(calls).toHaveLength(0);
 const sent = await invoke("agent_task_send",{to:child.endpoint,task:"bound",continuation:{id:"record",item:"review"}});
 expect(sent.continuation).toMatchObject({bound:true}); expect(calls[0]).toMatchObject({callerSession:"owner",taskId:sent.taskId,itemId:"review"});
 await child.receive(); await child.submitIntent({taskId:sent.taskId,type:"task.completed",payload:{summary:"done",result:{continuationResultRef:"/tmp/result.md"}}}); await core.receive();
 const ack = await invoke("agent_task_ack",{taskId:sent.taskId});
 expect(ack.continuation).toMatchObject({bound:true,reported:true,consumed:true});
 expect(calls.find(c=>c.resultRef)).toMatchObject({status:"completed",resultRef:"/tmp/result.md"});
 const count = calls.length; await invoke("agent_task_ack",{taskId:sent.taskId}); expect(calls.length).toBe(count);
});
