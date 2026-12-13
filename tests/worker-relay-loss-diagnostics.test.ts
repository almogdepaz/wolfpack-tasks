import { expect, test } from "bun:test";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { registerAgentTaskTools } from "../src/extension";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { TaskProtocolError } from "../src/task-protocol";

const ORIGIN = { relay: "memory", id: "origin" };
const WORKER = { relay: "memory", id: "worker" };
const FRESH = { relay: "memory", id: "fresh-worker" };

async function fixture(taskIds: readonly string[]) {
	const relay = createInMemoryTaskRelay("memory");
	const workerStore = createTaskStore(), freshStore = createTaskStore();
	const worker = createTaskCore({ endpoint: WORKER, relay, store: workerStore });
	const fresh = createTaskCore({ endpoint: FRESH, relay, store: freshStore });
	await worker.connect();
	for (const taskId of taskIds) {
		workerStore.putTask({ taskId, protocolVersion: "pi-tasks/v2", origin: ORIGIN, target: WORKER, task: "private assignment body", status: "active", createdAt: Date.now(), expiresAt: Date.now() + 60_000 });
	}
	const entries: unknown[] = [];
	const messages: any[] = [], events: Record<string, (...args: any[]) => any> = {};
	let connectionError: string | undefined, factoryCalls = 0;
	const context = { isIdle: () => true, hasPendingMessages: () => false, sessionManager: { getEntries: () => entries }, ui: {
		setStatus() {}, notify() {}, theme: { fg: (_color: string, text: string) => text },
	} };
	registerAgentTaskTools({
		on: (name: string, handler: (...args: any[]) => any) => { events[name] = handler; }, registerTool() {},
		sendMessage(message: any) { messages.push(message); entries.push({ type: "custom_message", ...message }); }, appendEntry() {},
	} as unknown as ExtensionAPI, undefined, async () => {
		factoryCalls++;
		if (factoryCalls === 1) return { ...worker, async connect() {
			if (connectionError) throw new TaskProtocolError(connectionError, "fixture connection failure", { retryable: false });
			await worker.connect();
		}, async close() { workerStore.close(); } };
		await fresh.connect();
		return { ...fresh, async close() { freshStore.close(); } };
	});
	await events.session_start!({}, context);
	return {
		fresh, messages, workerStore,
		async fail(code: string) { connectionError = code; await events.agent_settled!({}, context); },
		async close() { await events.session_shutdown!({}, context); workerStore.close(); freshStore.close(); },
	};
}

test.each(["RELAY_RESET", "RELAY_REBIND_REQUIRED"])("confirmed %s records local failures without restoring lost assignments", async code => {
	const f = await fixture(["lost-assignment"]);
	try {
		const record = f.workerStore.getTask("lost-assignment")!;
		f.workerStore.putTask({ ...record, taskId: "completed-assignment", status: "completed" });
		await f.fail(code);
		expect(f.fresh.listTasks()).toEqual([]);
		const loss = f.messages.find(message => message.customType === "pi-tasks-relay-loss" && message.details.taskId === "lost-assignment");
		expect(loss.details).toMatchObject({ taskId: "lost-assignment", status: "failed", remoteOutcome: "unknown", error: { code: "RELAY_STATE_LOST" } });
		expect(loss.content).toContain("Parent/coordinator");
		expect(loss.content).toContain("new explicit assignment");
		expect(loss.content).not.toContain("private assignment body");
		expect(f.messages.some(message => message.details.taskId === "completed-assignment")).toBe(false);
	} finally { await f.close(); }
});

test.each(["RELAY_UNAVAILABLE", "RELAY_AUTH_REQUIRED", "RELAY_CAPACITY", "ABORTED", "RELAY_PROFILE_REQUIRED", "INVALID_RESPONSE"])("%s does not discard or label a current assignment as lost", async code => {
	const f = await fixture(["retained-assignment"]);
	try {
		await f.fail(code);
		expect(f.workerStore.getTask("retained-assignment")?.status).toBe("active");
		expect(f.messages.filter(message => message.customType === "pi-tasks-relay-loss")).toEqual([]);
	} finally { await f.close(); }
});

test.each(["RELAY_UNAVAILABLE", "RELAY_AUTH_REQUIRED", "RELAY_CAPACITY", "ABORTED", "RELAY_PROFILE_REQUIRED", "INVALID_RESPONSE", "RELAY_RESET"])("no task failure record after %s without lost assignments", async code => {
	const f = await fixture([]);
	try {
		await f.fail(code);
		expect(f.messages.filter(message => message.customType === "pi-tasks-relay-loss")).toEqual([]);
	} finally { await f.close(); }
});
