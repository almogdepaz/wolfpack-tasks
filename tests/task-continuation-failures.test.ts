import { expect, test } from "bun:test";
import { createAgentTaskRuntime } from "../src/agent-task-runtime";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";

for (const failure of [404, 503, "network"] as const)
	test(`report ${failure} cannot fail ACK or canonical terminal`, async () => {
		const relay = createInMemoryTaskRelay("memory");
		const core = createTaskCore({ endpoint: { relay: "memory", id: "parent" }, relay, store: createTaskStore() });
		const child = createTaskCore({ endpoint: { relay: "memory", id: "child" }, relay, store: createTaskStore() });
		await core.connect();
		await child.connect();
		const reports: Record<string, unknown>[] = [];
		const http = async (url: any, init: any) => {
			if (String(url).endsWith("/report")) {
				reports.push(JSON.parse(init.body));
				if (failure === "network") throw new Error("secret network detail");
				return new Response("older server", { status: failure });
			}
			return Response.json({ ok: true, result: { duplicate: true } });
		};
		const runtime = createAgentTaskRuntime({ sendMessage() {}, appendEntry() {} }, core, undefined, {
			fetch: http as typeof fetch,
			callerSession: "owner",
			baseUrl: "http://127.0.0.1:12345",
		});
		const invoke = async (name: string, params: any) =>
			(await runtime.tools.find((t) => t.name === name)!.execute("call", params, undefined, undefined, {} as any)).details as any;
		const sent = await invoke("agent_task_send", {
			to: child.endpoint,
			task: "assignment",
			continuation: { id: "record", item: "review" },
		});
		await child.receive();
		await child.submitIntent({ taskId: sent.taskId, type: "task.completed", payload: { summary: "done" } });
		await core.receive();
		const ack = await invoke("agent_task_ack", { taskId: sent.taskId });
		expect(ack.error).toBeUndefined();
		expect(core.getTask(sent.taskId)!.status).toBe("completed");
		expect(ack.continuation).toMatchObject({
			bound: true,
			reported: false,
			error: failure === "network" ? "CONTINUATION_UNAVAILABLE" : `CONTINUATION_HTTP_${failure}`,
		});
		await invoke("agent_task_ack", { taskId: sent.taskId });
		expect(reports).toHaveLength(2);
		expect(reports[0]!.opId).toBe(reports[1]!.opId);
	});

for (const status of ["completed", "failed", "cancelled"] as const)
	test(`terminal before bind maps ${status}; relative artifact is presence-only`, async () => {
		const relay = createInMemoryTaskRelay("memory");
		const core = createTaskCore({ endpoint: { relay: "memory", id: "parent" }, relay, store: createTaskStore() });
		const child = createTaskCore({ endpoint: { relay: "memory", id: "child" }, relay, store: createTaskStore() });
		await core.connect();
		await child.connect();
		const original = core.createTask.bind(core);
		const racing = {
			...core,
			async createTask(...args: Parameters<typeof core.createTask>) {
				const sent = await original(...args);
				await child.receive();
				await child.submitIntent({
					taskId: sent.taskId,
					type: `task.${status}`,
					payload: { summary: "done", result: { continuationResultRef: "relative.md" } },
				});
				await core.receive();
				return sent;
			},
		};
		const calls: any[] = [];
		const http = async (_url: any, init: any) => {
			calls.push(JSON.parse(init.body));
			return Response.json({ ok: true, result: { duplicate: true } });
		};
		const runtime = createAgentTaskRuntime({ sendMessage() {}, appendEntry() {} }, racing, undefined, {
			fetch: http as typeof fetch,
			callerSession: "owner",
			baseUrl: "http://127.0.0.1:12345",
		});
		const result = await runtime.tools
			.find((t) => t.name === "agent_task_send")!
			.execute(
				"call",
				{ to: child.endpoint, task: "assignment", continuation: { id: "record", item: "review" } },
				undefined,
				undefined,
				{} as any,
			);
		expect(result.content[0]!.text).toContain('"bound":true');
		expect(result.details).toMatchObject({ continuation: { bound: true, reported: true } });
		expect(calls).toHaveLength(2);
		expect(calls[1]).toMatchObject({ status: status === "completed" ? "completed" : "failed" });
		expect(calls[1].resultRef).toBeUndefined();
	});
