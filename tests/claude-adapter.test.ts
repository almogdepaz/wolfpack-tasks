import { afterEach, describe, expect, test } from "bun:test";
import { readFileSync, statSync } from "node:fs";
import { join } from "node:path";

import { CLAUDE_PLUGIN } from "../src/claude/constants";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore } from "../src/task-core";
import type { TaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { TaskProtocolError } from "../src/task-protocol";
import { runTaskRelayConformance } from "../src/task-relay-conformance";
import { SESSION_ID, sequence, startHarness, waitFor, wolfpackEnv } from "./claude-harness";
import type { Harness } from "./claude-harness";

const META_KEY = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
const noCommands = async (): Promise<never> => { throw new Error("unexpected command"); };
const harnesses: Harness[] = [];
/** The relay behind every claude-path test below; the claude adapter adds no relay of its own. */
const claudePathRelay = () => createInMemoryTaskRelay("memory");

describe("claude adapter path relay conformance", () => {
	runTaskRelayConformance(claudePathRelay);
});

afterEach(async () => {
	for (const harness of harnesses.splice(0)) await harness.server.shutdown();
	delete process.env.WOLFPACK_TASK_WORKER;
});

async function fixture(options: { worker?: boolean; env?: Record<string, string | undefined> } = {}) {
	if (options.worker) process.env.WOLFPACK_TASK_WORKER = "1";
	const relay = claudePathRelay();
	const origin = createTaskCore({ endpoint: { relay: "memory", id: "parent" }, relay, store: createTaskStore(), ids: sequence("parent") });
	const worker = createTaskCore({ endpoint: { relay: "memory", id: "worker" }, relay, store: createTaskStore(), ids: sequence("worker") });
	await origin.connect();
	await worker.connect();
	const env = options.env ?? wolfpackEnv();
	const harness = startHarness({ env, core: worker, runCommand: noCommands });
	harnesses.push(harness);
	await harness.initialize("2025-11-25");
	await harness.notify("notifications/initialized");
	return { relay, origin, worker, harness, env };
}

const pointers = (harness: Harness) => harness.notifications(CLAUDE_PLUGIN.channelMethod);

async function assign(origin: TaskCore, worker: TaskCore, harness: Harness, task: string): Promise<string> {
	const { taskId } = await origin.createTask({ target: worker.endpoint, task, timeoutMs: 60_000 });
	await harness.hook({ event: "stop" });
	return taskId;
}

test("task mail emits one pointer until agent_task_inbox returns it", async () => {
	const { origin, worker, harness } = await fixture();
	const first = await assign(origin, worker, harness, "first assignment body");
	await waitFor(() => pointers(harness).length === 1);
	const [pointer] = pointers(harness) as { params: { content: string; meta: Record<string, unknown> } }[];
	expect(pointer!.params.content).toBe(CLAUDE_PLUGIN.pointer);
	expect(pointer!.params.content).not.toContain("first assignment body");
	for (const [key, value] of Object.entries(pointer!.params.meta)) {
		expect(key).toMatch(META_KEY);
		expect(typeof value).toBe("string");
	}
	expect(pointer!.params.meta.task_id).toBe(first);

	await assign(origin, worker, harness, "second assignment body");
	await new Promise((resolve) => setTimeout(resolve, 50));
	expect(pointers(harness)).toHaveLength(1);

	const inbox = await harness.callTool("agent_task_inbox");
	expect(inbox.isError).toBeUndefined();
	const text = inbox.content.map((part) => part.text).join("\n");
	expect(text).toContain("first assignment body");
	expect(text).toContain("second assignment body");

	await assign(origin, worker, harness, "third assignment body");
	await waitFor(() => pointers(harness).length === 2);

	// The origin learns the wake was accepted only after the inbox returned the assignment.
	await waitFor(async () => {
		await origin.receive();
		return origin.getTask(first)!.events.some((event) => event.type === "task.delivery_receipt" && event.payload.stage === "wake_accepted");
	});
});

test("an inbox result returns each assignment once", async () => {
	const { origin, worker, harness } = await fixture();
	await assign(origin, worker, harness, "only once body");
	await waitFor(() => pointers(harness).length === 1);
	const first = await harness.callTool("agent_task_inbox");
	const second = await harness.callTool("agent_task_inbox");
	expect(first.content.map((part) => part.text).join("\n").match(/## task assignment\ntask:/g)).toHaveLength(1);
	expect(second.content.map((part) => part.text).join("\n")).not.toContain("## task assignment\ntask:");
	expect(first.structuredContent).toMatchObject({ tasks: [{ status: "active" }] });
});

test("the inbox stays compact with long task histories and preserves delivered and active assignment text", async () => {
	const { origin, worker, harness } = await fixture();
	const historical: string[] = [];
	for (let task = 0; task < 12; task++) {
		const taskId = await assign(origin, worker, harness, `historical assignment ${task}`);
		await harness.callTool("agent_task_inbox");
		for (let event = 0; event < 8; event++) {
			await worker.submitIntent({ taskId, type: "task.information", payload: { message: "history detail ".repeat(80) } });
		}
		await origin.receive();
		await harness.callTool("agent_task_done", { taskId, status: "completed", summary: "historical task complete" });
		await origin.receive();
		await origin.acknowledgeParent(taskId);
		await harness.callTool("agent_task_inbox");
		historical.push(taskId);
	}
	const active = await assign(origin, worker, harness, "active assignment must remain visible");
	const inbox = await harness.callTool("agent_task_inbox");
	expect(inbox.isError).toBeUndefined();
	expect(inbox.structuredContent?.delivered).toEqual(expect.arrayContaining([expect.stringContaining("active assignment must remain visible")]));
	expect(Buffer.byteLength(JSON.stringify(inbox))).toBeLessThan(16_384);
	expect(inbox.structuredContent?.tasks).toEqual([{ taskId: active, status: "active" }]);
	const all = await harness.callTool("agent_task_inbox", { all: true });
	expect(all.structuredContent?.tasks).toEqual([
		...historical.map((taskId) => ({ taskId, status: "completed" })),
		{ taskId: active, status: "active" },
	]);
	const again = await harness.callTool("agent_task_inbox");
	expect(again.content.map((part) => part.text).join("\n")).toContain("active assignment must remain visible");
	// Status omits the event history too; the receiver reads its task messages in task mail.
	const status = await harness.callTool("agent_task_status", { taskId: historical[0] });
	expect(JSON.stringify(status)).not.toContain("history detail ");
	expect(status.structuredContent).toMatchObject({ taskId: historical[0], status: "completed", messageCount: 8, terminal: { type: "task.completed" } });
	expect(Buffer.byteLength(JSON.stringify(status))).toBeLessThan(4_096);
});

test("a worker completion echo requests no Claude pointer", async () => {
	const { relay, origin, worker, harness } = await fixture({ worker: true });
	const taskId = await assign(origin, worker, harness, "complete without an echo turn");
	await waitFor(() => pointers(harness).length === 1);
	await harness.callTool("agent_task_inbox");
	const done = await harness.callTool("agent_task_done", { taskId, status: "completed", summary: "done" });
	expect(done.isError).toBeUndefined();
	await origin.receive();
	await harness.hook({ event: "stop" });
	// Stop starts an asynchronous refresh: wait for archival/ACK or an erroneous pointer, not just intake.
	await waitFor(async () => pointers(harness).length > 1 || (await relay.receive({ endpoint: worker.endpoint, cursor: "0", limit: 100 })).deliveries.length === 0);
	expect(worker.getTask(taskId)?.status).toBe("completed");
	expect(pointers(harness)).toHaveLength(1);
	const inbox = await harness.callTool("agent_task_inbox");
	expect(inbox.content.map(part => part.text).join("\n")).not.toContain("## task completed");

	// External information remains actionable even though the worker has closed its task.
	await origin.submitIntent({ taskId, type: "task.information", payload: { message: "parent follow-up remains visible" } });
	await harness.hook({ event: "stop" });
	await waitFor(() => pointers(harness).length === 2);
	const followUp = await harness.callTool("agent_task_inbox");
	expect(followUp.content.map(part => part.text).join("\n")).toContain("parent follow-up remains visible");
});

test("an origin archives worker progress without a Claude pointer and requests one for a worker question", async () => {
	const relay = claudePathRelay();
	const origin = createTaskCore({ endpoint: { relay: "memory", id: "parent" }, relay, store: createTaskStore(), ids: sequence("parent") });
	const worker = createTaskCore({ endpoint: { relay: "memory", id: "worker" }, relay, store: createTaskStore(), ids: sequence("worker") });
	await origin.connect(); await worker.connect();
	const harness = startHarness({ env: wolfpackEnv(), core: origin, runCommand: noCommands });
	harnesses.push(harness);
	await harness.initialize("2025-11-25");
	await harness.notify("notifications/initialized");
	const { taskId } = await origin.createTask({ target: worker.endpoint, task: "assigned work", timeoutMs: 60_000 });
	await worker.receive();

	await worker.submitIntent({ taskId, type: "task.information", payload: { message: "worker progress stays archived" } });
	await harness.hook({ event: "stop" });
	// Wait for archival/ACK or an erroneous pointer, not just intake.
	await waitFor(async () => pointers(harness).length > 0 || (await relay.receive({ endpoint: origin.endpoint, cursor: "0", limit: 100 })).deliveries.length === 0);
	expect(pointers(harness)).toHaveLength(0);
	const quiet = await harness.callTool("agent_task_inbox");
	expect(quiet.content.map(part => part.text).join("\n")).not.toContain("worker progress stays archived");
	// Progress is read explicitly through a status message page. The text is shared with Pi, whose model reads only
	// tool content, so the message text goes there once and the structured page carries metadata only.
	const status = await harness.callTool("agent_task_status", { taskId });
	expect(JSON.stringify(status)).not.toContain("worker progress stays archived");
	expect(status.content.map(part => part.text).join("\n")).toContain("- messages: 1");
	const page = await harness.callTool("agent_task_status", { taskId, messageLimit: 5 });
	expect(page.content.map(part => part.text).join("\n")).toContain("worker progress stays archived");
	expect(JSON.stringify(page.structuredContent)).not.toContain("worker progress stays archived");

	await worker.submitIntent({ taskId, type: "task.question", payload: { message: "which branch should I use?" } });
	await harness.hook({ event: "stop" });
	await waitFor(() => pointers(harness).length === 1);
	expect((pointers(harness)[0] as { params: { meta: Record<string, unknown> } }).params.meta.task_id).toBe(taskId);
	const asked = (await harness.callTool("agent_task_inbox")).content.map(part => part.text).join("\n");
	expect(asked).toContain("which branch should I use?");
	expect(asked).not.toContain("worker progress stays archived");
});

test("the status file records the wake mode and protocol version", async () => {
	const { env } = await fixture();
	const path = join(env.WOLFPACK_DIR!, "wolfpack-tasks", "claude", `${SESSION_ID}.json`);
	const status = JSON.parse(readFileSync(path, "utf8")) as Record<string, unknown>;
	expect(status).toMatchObject({ sessionId: SESSION_ID, sessionName: "claude-worker", wake: "channel", protocolVersion: "2025-11-25", clientProtocolVersion: "2025-11-25", statusFailures: 0, wakeStalledAt: null });
	expect(typeof status.startedAt).toBe("number");
	expect(statSync(path).mode & 0o777).toBe(0o600);
});

test.each([false, true])("a Claude worker can originate a task (assigned: %s)", async assigned => {
	const { origin, worker, harness } = await fixture({ worker: true });
	if (assigned) {
		const taskId = await assign(origin, worker, harness, "incoming assignment");
		await waitFor(() => pointers(harness).length === 1);
		await harness.callTool("agent_task_inbox");
		expect(worker.getTask(taskId)?.status).toBe("active");
	}
	const sent = await harness.callTool("agent_task_send", { to: origin.endpoint, task: "independent task" });
	expect(sent.isError).toBeUndefined();
	const taskId = sent.structuredContent!.taskId as string;
	await origin.receive();
	expect(origin.getTask(taskId)).toMatchObject({ origin: worker.endpoint, task: "independent task" });
	expect((await harness.callTool("agent_task_cancel", { taskId })).isError).toBeUndefined();
	expect((await harness.callTool("agent_task_ack", { taskId })).isError).toBeUndefined();
});

test("a Claude worker can report only on known tasks and cannot ACK the assignment it received", async () => {
	const { origin, worker, harness } = await fixture({ worker: true });
	const taskId = await assign(origin, worker, harness, "report on this task");
	await waitFor(() => pointers(harness).length === 1);
	await harness.callTool("agent_task_inbox");
	for (const [name, params] of [
		["agent_task_message", { type: "question", message: "hello" }],
		["agent_task_done", { status: "completed", summary: "done" }],
	] as const) {
		const unknown = await harness.callTool(name, { taskId: "unknown", ...params });
		expect(unknown.structuredContent).toMatchObject({ error: { code: "UNKNOWN_TASK" } });
		expect((await harness.callTool(name, { taskId, ...params })).isError).toBeUndefined();
	}
	await origin.receive();
	expect(origin.getTask(taskId)?.status).toBe("completed");
	expect((await harness.callTool("agent_task_ack", { taskId })).structuredContent).toMatchObject({ error: { code: "NOT_ORIGIN" } });
});

/** A worker whose first core fails `connect` on demand; the rebind returns a fresh endpoint. */
async function relayLossFixture(options: { active?: boolean } = {}) {
	process.env.WOLFPACK_TASK_WORKER = "1";
	const relay = claudePathRelay();
	const origin = createTaskCore({ endpoint: { relay: "memory", id: "parent" }, relay, store: createTaskStore(), ids: sequence("parent") });
	const worker = createTaskCore({ endpoint: { relay: "memory", id: "worker" }, relay, store: createTaskStore(), ids: sequence("worker") });
	const fresh = createTaskCore({ endpoint: { relay: "memory", id: "fresh-worker" }, relay, store: createTaskStore(), ids: sequence("fresh") });
	await origin.connect();
	let connectionError: string | undefined;
	let factoryCalls = 0;
	const env = wolfpackEnv();
	const harness = startHarness({
		env, runCommand: noCommands,
		async createCore() {
			factoryCalls++;
			if (factoryCalls === 1) {
				await worker.connect();
				return { ...worker, async connect() {
					if (connectionError) throw new TaskProtocolError(connectionError, "fixture connection failure", { retryable: false });
					await worker.connect();
				} };
			}
			await fresh.connect();
			return fresh;
		},
	});
	harnesses.push(harness);
	await harness.initialize("2025-11-25");
	await harness.notify("notifications/initialized");
	const assignment = options.active === false ? undefined : await origin.createTask({ target: worker.endpoint, task: "assignment before the reset", timeoutMs: 60_000 });
	const lost = assignment?.taskId;
	if (assignment) {
		await harness.hook({ event: "stop" });
		await waitFor(() => pointers(harness).length === 1);
		expect((await harness.callTool("agent_task_inbox")).content.map((part) => part.text).join("\n")).toContain("assignment before the reset");
	}
	return {
		origin, fresh, harness, lost, env,
		factoryCalls: () => factoryCalls,
		async reset() {
			connectionError = "RELAY_RESET";
			await harness.hook({ event: "stop" });
			await waitFor(() => factoryCalls === 2);
			await new Promise((resolve) => setTimeout(resolve, 50));
		},
	};
}

test("idle Claude relay loss binds a fresh endpoint without replay, task failure, or a parent wake", async () => {
	const { harness, origin, fresh, reset, factoryCalls } = await relayLossFixture({ active: false });
	await reset();
	expect(factoryCalls()).toBe(2);
	expect(pointers(harness)).toHaveLength(0);
	expect(fresh.listTasks()).toEqual([]);
	const inbox = (await harness.callTool("agent_task_inbox")).content.map((part) => part.text).join("\n");
	expect(inbox).toContain("No active tasks required local failure records.");
	expect(inbox).not.toContain("task failed locally");
	const { taskId } = await origin.createTask({ target: fresh.endpoint, task: "explicit new assignment", timeoutMs: 60_000 });
	await harness.hook({ event: "stop" });
	await waitFor(() => pointers(harness).length === 1);
	const next = (await harness.callTool("agent_task_inbox")).content.map((part) => part.text).join("\n");
	expect(next).toContain(taskId);
	expect(next).toContain("explicit new assignment");
});

test("a relay-loss note waits for the next inbox result and requests no pointer", async () => {
	const { harness, lost, reset } = await relayLossFixture();
	if (!lost) throw new Error("fixture assignment missing");
	await reset();
	expect(pointers(harness)).toHaveLength(1);
	const inbox = (await harness.callTool("agent_task_inbox")).content.map((part) => part.text).join("\n");
	expect(inbox).toContain("Relay state was lost");
	expect(inbox).toContain(lost);
});

test("a buffered relay-loss note does not suppress the wake for a later assignment", async () => {
	const { origin, fresh, harness, lost, reset } = await relayLossFixture();
	if (!lost) throw new Error("fixture assignment missing");
	await reset();
	const { taskId: next } = await origin.createTask({ target: fresh.endpoint, task: "assignment after the reset", timeoutMs: 60_000 });
	await harness.hook({ event: "stop" });
	await waitFor(() => pointers(harness).some((pointer) => (pointer as { params: { meta: Record<string, string> } }).params.meta.task_id === next));
	const inbox = (await harness.callTool("agent_task_inbox")).content.map((part) => part.text).join("\n");
	expect(inbox).toContain("Relay state was lost");
	expect(inbox).toContain(lost);
	expect(inbox).toContain("assignment after the reset");
});
