import { expect, test } from "bun:test";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { registerAgentTaskTools } from "../src/extension";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";

interface Tool {
	name: string;
	execute(id: string, args: unknown): Promise<{ details: unknown }>;
}

async function fixture() {
	const relay = createInMemoryTaskRelay("memory");
	const store = createTaskStore();
	const worker = createTaskCore({ endpoint: { relay: relay.id, id: "worker" }, relay, store });
	const peer = createTaskCore({ endpoint: { relay: relay.id, id: "peer" }, relay, store: createTaskStore() });
	await worker.connect();
	await peer.connect();
	const tools = new Map<string, Tool>();
	const events = new Set<string>();
	const previous = process.env.WOLFPACK_TASK_WORKER;
	process.env.WOLFPACK_TASK_WORKER = "1";
	try {
		registerAgentTaskTools({
			on(event: string) { events.add(event); },
			appendEntry() { undefined; },
			registerTool(tool: Tool) { tools.set(tool.name, tool); },
		} as unknown as ExtensionAPI, worker);
	} finally {
		if (previous === undefined) delete process.env.WOLFPACK_TASK_WORKER;
		else process.env.WOLFPACK_TASK_WORKER = previous;
	}
	const call = async (name: string, args: unknown) => (await tools.get(name)!.execute("call", args)).details;
	return { worker, store, peer, events, call };
}

test("an unassigned Pi worker does not intercept ordinary tool calls", async () => {
	const { events } = await fixture();
	expect(events.has("tool_call")).toBe(false);
});

test.each([false, true])("a Pi worker can originate an independent task (assigned: %s)", async assigned => {
	const { worker, peer, call } = await fixture();
	if (assigned) {
		const { taskId } = await peer.createTask({ target: worker.endpoint, task: "incoming", timeoutMs: 60_000 });
		await worker.receive();
		expect(worker.getTask(taskId)?.status).toBe("active");
	}
	const sent = await call("agent_task_send", { to: peer.endpoint, task: "outgoing" });
	expect(sent).toEqual({ taskId: expect.any(String) });
	await peer.receive();
	expect(peer.getTask((sent as { taskId: string }).taskId)).toMatchObject({ origin: worker.endpoint, task: "outgoing" });
});

test("an unrelated task in local history does not permit a message or completion", async () => {
	const { worker, store, peer, call } = await fixture();
	const taskId = "unrelated";
	store.putTask({
		taskId, protocolVersion: "pi-tasks/v2", origin: peer.endpoint, target: { relay: peer.endpoint.relay, id: "other" },
		task: "for someone else", status: "active", createdAt: Date.now(), expiresAt: Date.now() + 60_000,
	});
	const denied = { error: { code: "NOT_PARTICIPANT", retryable: false } };
	expect(await call("agent_task_message", { taskId, type: "question", message: "hello" })).toMatchObject(denied);
	expect(await call("agent_task_done", { taskId, status: "completed", summary: "done" })).toMatchObject(denied);
	expect(worker.getTask(taskId)?.status).toBe("active");
	expect(store.outbox("pending")).toEqual([]);
});

test("direct self-send is rejected before creating a task, even without resolution", async () => {
	const { worker, call } = await fixture();
	expect(await call("agent_task_send", { to: { ...worker.endpoint }, task: "self" })).toMatchObject({ error: { code: "TASK_TARGET_SELF", retryable: false } });
	expect(worker.listTasks()).toEqual([]);
});
