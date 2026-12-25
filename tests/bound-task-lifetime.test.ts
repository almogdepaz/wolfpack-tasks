import { expect, test } from "bun:test";
import { createAgentTaskRuntime, type AgentTaskRuntimeContext } from "../src/agent-task-runtime";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";

const context: AgentTaskRuntimeContext = {
	isIdle: () => false, hasPendingMessages: () => false,
	sessionManager: { getEntries: () => [] },
	ui: { setStatus() {}, notify() {}, theme: { fg: (_, text) => text } },
};

test.each([false, true])("an accepted send retiring before bind retains its ID and never binds a stale task (reopened: %s)", async (reopen) => {
	const relay = createInMemoryTaskRelay("memory");
	const make = (id: string) => createTaskCore({ endpoint: { relay: relay.id, id }, relay, store: createTaskStore() });
	const origin = make("origin"), child = make("child"), fresh = make("fresh");
	await child.connect();
	const accepted = Promise.withResolvers<string>();
	const resume = Promise.withResolvers<void>();
	const requests: string[] = [];
	let first = true;
	const runtime = createAgentTaskRuntime({ sendMessage() {}, appendEntry() {} }, undefined, async () => {
		if (!first) return fresh;
		first = false;
		return {
			...origin,
			async createTask(...args) {
				const sent = await origin.createTask(...args);
				accepted.resolve(sent.taskId);
				await resume.promise;
				return sent;
			},
		};
	}, {
		callerSession: "owner", baseUrl: "http://127.0.0.1:1",
		fetch: (async (url: string) => { requests.push(url); return Response.json({ ok: true }); }) as typeof fetch,
	});
	const invoke = (name: string, params: Record<string, unknown>) =>
		runtime.tools.find(t => t.name === name)!.execute("call", params, undefined, undefined, context);
	try {
		await runtime.lifecycle.session_start({}, context);
		const pending = invoke("agent_task_send", { to: child.endpoint, task: "review", continuation: { id: "plan", item: "review" } });
		const taskId = await accepted.promise;
		await runtime.lifecycle.session_shutdown();
		if (reopen) await runtime.lifecycle.session_start({}, context);
		resume.resolve();
		const sent = await pending;
		await child.receive();
		expect(child.getTask(taskId)?.status).toBe("active");
		expect(sent.details).toEqual({ taskId, continuation: { bound: false, error: "CONTINUATION_RETIRED" } });
		expect(requests).toEqual([]);
		if (!reopen) await runtime.lifecycle.session_start({}, context);
		for (const name of ["agent_task_status", "agent_task_ack"]) {
			expect((await invoke(name, { taskId })).details).toMatchObject({ error: { code: "UNKNOWN_TASK", retryable: false } });
		}
		expect(fresh.listTasks()).toEqual([]);
	} finally {
		resume.resolve();
		await runtime.lifecycle.session_shutdown();
	}
});
