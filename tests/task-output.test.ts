import { afterEach, expect, test } from "bun:test";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

import { registerAgentTaskTools } from "../src/extension";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore, type TaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { sequence, startHarness, wolfpackEnv } from "./claude-harness";

const shutdown: Array<() => Promise<void>> = [];
afterEach(async () => { for (const close of shutdown.splice(0)) await close(); });

async function pair() {
	const relay = createInMemoryTaskRelay("memory");
	const core = (id: string) => createTaskCore({ endpoint: { relay: relay.id, id }, relay, store: createTaskStore(), ids: sequence(id) });
	const local = core("local"), peer = core("peer");
	await local.connect();
	await peer.connect();
	return { local, peer };
}

type Result = { content: readonly { text: string }[]; details: unknown };
type Tool = { name: string; execute(id: string, params: unknown, signal: AbortSignal, update: undefined, context: unknown): Promise<Result> };
const text = (result: Pick<Result, "content">) => result.content.map(part => part.text).join("\n");

async function client(name: "Pi" | "Claude", core: TaskCore) {
	if (name === "Claude") {
		const harness = startHarness({ env: wolfpackEnv(), core, runCommand: async () => { throw new Error("unexpected command"); } });
		shutdown.push(() => harness.server.shutdown());
		await harness.initialize();
		await harness.notify("notifications/initialized");
		return async (tool: string, params = {}) => {
			const result = await harness.callTool(tool, params);
			expect(result.isError).toBeUndefined();
			return { text: text(result), details: result.structuredContent };
		};
	}
	const tools = new Map<string, Tool>();
	const events: Record<string, (event: unknown, ctx: unknown) => Promise<void>> = {};
	const entries: unknown[] = [];
	const delivered: { content: string; details: unknown }[] = [];
	const ctx = {
		isIdle: () => true, hasPendingMessages: () => false, sessionManager: { getEntries: () => entries },
		ui: { notify() {}, setStatus() {}, theme: { fg: (_color: string, message: string) => message } },
	};
	registerAgentTaskTools({
		on(event: string, handler: typeof events[string]) { events[event] = handler; },
		registerTool(tool: Tool) { tools.set(tool.name, tool); },
		appendEntry(customType: string, data: unknown) { entries.push({ type: "custom", customType, data }); },
		sendMessage(message: { display: boolean; content: string; details: unknown }) {
			entries.push({ type: "custom_message", ...message });
			if (message.display) delivered.push(message);
		},
	} as unknown as ExtensionAPI, core);
	shutdown.push(() => events.session_shutdown!({}, ctx));
	await events.session_start!({}, ctx);
	return async (tool: string, params = {}) => {
		const result = await tools.get(tool)!.execute("call", params, new AbortController().signal, undefined, ctx);
		const mail = delivered.splice(0);
		expect(JSON.stringify(mail.map(message => message.details))).not.toContain("HINT:");
		return { text: [...mail.map(message => message.content), text(result)].join("\n"), details: result.details };
	};
}

for (const name of ["Pi", "Claude"] as const) {
	test(`${name}: default inbox excludes ACKed and received terminals but retains active and unacknowledged origin tasks`, async () => {
		const { local, peer } = await pair();
		const send = async (from: TaskCore, to: TaskCore) => (await from.createTask({ target: to.endpoint, task: "work", timeoutMs: 60_000 })).taskId;
		const old = await send(local, peer), pending = await send(local, peer), active = await send(local, peer);
		const incoming = await send(peer, local);
		await local.receive();
		await peer.receive();
		for (const taskId of [old, pending]) await peer.submitIntent({ taskId, type: "task.completed", payload: { summary: "done" } });
		await local.receive();
		await local.acknowledgeParent(old);
		await peer.submitIntent({ taskId: incoming, type: "task.cancelled", payload: {} });
		const call = await client(name, local);
		const inbox = await call("agent_task_inbox");
		const tasks = name === "Pi" ? [local.getTask(pending), local.getTask(active)]
			: [{ taskId: pending, status: "completed" }, { taskId: active, status: "active" }];
		expect(inbox.details).toEqual(expect.objectContaining({ tasks }));
		expect(inbox.text).toContain("## task cancelled");
		if (name === "Claude") expect(inbox.details).toMatchObject({ delivered: expect.arrayContaining([expect.stringContaining("## task cancelled")]) });
		const all = await call("agent_task_inbox", { all: true });
		expect(all.details).toEqual({ tasks: name === "Pi" ? local.listTasks() : local.listTasks().map(({ taskId, status }) => ({ taskId, status })) });
		expect(all.text).not.toContain("HINT:");
	});

	test(`${name}: history hint appears only when records were filtered`, async () => {
		const { local, peer } = await pair();
		const { taskId } = await local.createTask({ target: peer.endpoint, task: "old", timeoutMs: 60_000 });
		await local.submitIntent({ taskId, type: "task.cancelled", payload: {} });
		await local.acknowledgeParent(taskId);
		const call = await client(name, local);
		const inbox = await call("agent_task_inbox");
		expect(inbox.text.match(/^HINT:.*all: true.*$/gm)).toHaveLength(1);
		expect(inbox.text).not.toContain("agent_task_ack");
		expect(inbox.details).toMatchObject({ tasks: [] });
		expect((await call("agent_task_inbox", { all: true })).text).not.toContain("HINT:");
	});

	test(`${name}: assignment hint and status opt-in preserve the delivered body`, async () => {
		const { local, peer } = await pair();
		const { taskId } = await peer.createTask({ target: local.endpoint, task: "inspect this document", timeoutMs: 60_000 });
		const call = await client(name, local);
		const inbox = await call("agent_task_inbox");
		expect(inbox.text.match(/^HINT:.*agent_task_message.*one.*agent_task_done.*$/gm)).toHaveLength(1);
		expect(inbox.text).toContain("inspect this document");
		if (name === "Claude") expect(inbox.details).toMatchObject({ delivered: [expect.stringMatching(/inspect this document$/)] });
		expect(JSON.stringify(inbox.details)).not.toContain("HINT:");
		const plain = await call("agent_task_status", { taskId });
		expect(JSON.stringify(plain)).not.toContain("inspect this document");
		const full = await call("agent_task_status", { taskId, includeTask: true });
		expect(full.details).toMatchObject({ task: "inspect this document" });
		expect(full.text).toContain("inspect this document");
	});

	test(`${name}: origin status does not repeat assignment unless requested`, async () => {
		const { local, peer } = await pair();
		const { taskId } = await local.createTask({ target: peer.endpoint, task: "full origin text", timeoutMs: 60_000 });
		const call = await client(name, local);
		expect(JSON.stringify(await call("agent_task_status", { taskId }))).not.toContain("full origin text");
		const full = await call("agent_task_status", { taskId, includeTask: true });
		expect(full.details).toMatchObject({ task: "full origin text" });
		expect(full.text).toContain("full origin text");
	});

	for (const type of ["task.question", "task.completed"] as const) {
		test(`${name}: ${type} shows one HINT in model-visible inbox text and none in structured output`, async () => {
			const { local, peer } = await pair();
			const { taskId } = await local.createTask({ target: peer.endpoint, task: "work", timeoutMs: 60_000 });
			await peer.receive();
			await peer.submitIntent({ taskId, type, payload: type === "task.question" ? { message: "which file?" } : { summary: "finished" } });
			const call = await client(name, local);
			const mail = await call("agent_task_inbox");
			expect(mail.text).toContain(type === "task.question" ? "which file?" : "finished");
			expect(mail.text.match(/^HINT:.*$/gm)).toHaveLength(1);
			expect(mail.text).toMatch(type === "task.question" ? /^HINT:.*agent_task_message.*answer/m : /^HINT:.*verify.*agent_task_ack\(\{ taskId \}\)/im);
			expect(JSON.stringify(mail.details)).not.toContain("HINT:");
			expect((await call("agent_task_inbox")).text).not.toContain("HINT:");
		});
	}
}
