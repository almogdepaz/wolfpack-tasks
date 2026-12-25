import { expect, test } from "bun:test";
import { createAgentTaskRuntime } from "../src/agent-task-runtime";
import { createTaskContinuation } from "../src/task-continuation";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";

test("a binding only takes the record and item IDs from the caller", async () => {
	const relay = createInMemoryTaskRelay("memory");
	const core = createTaskCore({ endpoint: { relay: "memory", id: "origin" }, relay, store: createTaskStore() });
	const child = createTaskCore({ endpoint: { relay: "memory", id: "worker" }, relay, store: createTaskStore() });
	await core.connect();
	await child.connect();
	const { taskId } = await core.createTask({ target: child.endpoint, task: "review", timeoutMs: 10000 });
	const http = Object.assign(async () => Response.json({ ok: true }), { preconnect: fetch.preconnect });
	const binding = createTaskContinuation({ fetch: http, callerSession: "owner", baseUrl: "http://127.0.0.1:1" });
	const target = { id: "record", item: "review", reported: true, consumed: true };
	expect(await binding.bind(core, taskId, target)).toEqual({ bound: true });
});

test("runtime binds only opted-in sends and consumes after canonical terminal", async () => {
	const relay = createInMemoryTaskRelay("memory");
	const core = createTaskCore({ endpoint: { relay: "memory", id: "parent" }, relay, store: createTaskStore() });
	const child = createTaskCore({ endpoint: { relay: "memory", id: "child" }, relay, store: createTaskStore() });
	await core.connect();
	await child.connect();
	const calls: any[] = [];
	const digest = "a".repeat(64);
	const request = async (url: string, init: any) => {
		const body = init?.body ? JSON.parse(init.body) : {};
		calls.push(body);
		const report = calls.find((c) => c.resultRef);
		const outcome = report ? { by: "owner", status: "completed", resultRef: report.resultRef, digest } : null;
		// A valid duplicate can reflect an earlier consume with a different operation ID.
		const consumed = url.endsWith("/consume") ? { status: "completed", digest, opId: "prior" } : null;
		return Response.json({
			ok: true,
			record: {
				id: "record",
				owner: { sessionId: "owner" },
				revision: 3,
				decisions: [],
				items: [{ id: "review", taskId: calls[0].taskId, outcome, consumed }],
			},
			result: { duplicate: true },
		});
	};
	const runtime = createAgentTaskRuntime({ sendMessage() {}, appendEntry() {} }, core, undefined, {
		fetch: request as typeof fetch,
		callerSession: "owner",
		baseUrl: "http://127.0.0.1:12345",
	});
	const invoke = async (name: string, params: any) =>
		(await runtime.tools.find((t) => t.name === name)!.execute("call", params, undefined, undefined, {} as any)).details as any;
	const plain = await invoke("agent_task_send", { to: child.endpoint, task: "plain" });
	expect(plain.continuation).toBeUndefined();
	expect(calls).toHaveLength(0);
	const sent = await invoke("agent_task_send", { to: child.endpoint, task: "bound", continuation: { id: "record", item: "review" } });
	expect(sent.continuation).toMatchObject({ bound: true });
	expect(calls[0]).toMatchObject({ callerSession: "owner", taskId: sent.taskId, itemId: "review" });
	await child.receive();
	await child.submitIntent({
		taskId: sent.taskId,
		type: "task.completed",
		payload: { summary: "done", result: { continuationResultRef: "/tmp/result.md" } },
	});
	await core.receive();
	const ack = await invoke("agent_task_ack", { taskId: sent.taskId });
	expect(ack.continuation).toMatchObject({ bound: true, reported: true, consumed: true });
	expect(calls.find((c) => c.resultRef)).toMatchObject({ status: "completed", resultRef: "/tmp/result.md" });
	expect(calls.at(-1)).toMatchObject({ status: "completed", digest, expectRevision: 3 });
	const count = calls.length;
	await invoke("agent_task_ack", { taskId: sent.taskId });
	expect(calls.length).toBe(count);
});

const preReadChanges = ["record", "owner", "task", "item", "status", "path", "digest", "presence", "conflict", "unrelated conflict"];
const responseChanges = ["consumed status", "consumed digest", "returned path", "returned task", "older record"];
for (const change of [...preReadChanges, ...responseChanges]) {
	test(`ACK rechecks the recognized child artifact: ${change} changed`, async () => {
		const relay = createInMemoryTaskRelay("memory");
		const endpoint = (id: string) => createTaskCore({ endpoint: { relay: "memory", id }, relay, store: createTaskStore() });
		const core = endpoint("parent"),
			child = endpoint("worker");
		await core.connect();
		await child.connect();
		const resultRef = "/other/result.md";
		const { taskId } = await core.createTask({ target: child.endpoint, task: "review", timeoutMs: 10000 });
		await child.receive();
		await child.submitIntent({
			taskId,
			type: "task.completed",
			payload: { summary: "done", result: { continuationResultRef: resultRef } },
		});
		await core.receive();
		const outcome = { by: "child", status: "completed", resultRef, digest: "a".repeat(64) };
		const item = { id: "review", taskId, childSessionId: "child", outcome };
		const decisions: unknown[] = [];
		const record = { id: "record", owner: { sessionId: "owner" }, revision: 3, decisions, items: [item] };
		const mutations: string[] = [];
		const http = (async (url: string, init: RequestInit) => {
			if (init.method === "POST") mutations.push(new URL(url).pathname.split("/").at(-1)!);
			if (url.endsWith("/consume")) {
				const consumed = { status: "completed", digest: outcome.digest };
				if (change === "consumed status") consumed.status = "failed";
				if (change === "consumed digest") consumed.digest = "b".repeat(64);
				if (change === "returned path") outcome.resultRef = "/other/different.md";
				if (change === "returned task") item.taskId = "other";
				if (change === "older record") record.revision--;
				return Response.json({ ok: true, record: { ...record, items: [{ ...item, consumed }] } });
			}
			return Response.json({ ok: true, record });
		}) as typeof fetch;
		const binding = createTaskContinuation({ fetch: http, callerSession: "owner", baseUrl: "http://127.0.0.1:12345" });
		expect(await binding.bind(core, taskId, { id: "record", item: "review" })).toEqual({ bound: true, reported: true });
		switch (change) {
			case "record":
				record.id = "other";
				break;
			case "owner":
				record.owner.sessionId = "other";
				break;
			case "task":
				item.taskId = "other";
				break;
			case "item":
				item.id = "other";
				break;
			case "status":
				outcome.status = "failed";
				break;
			case "path":
				outcome.resultRef = "/other/different.md";
				break;
			case "digest":
				outcome.digest = "b".repeat(64);
				break;
			case "presence":
				Object.assign(outcome, { resultRef: undefined, digest: undefined });
				break;
			case "conflict":
			case "unrelated conflict":
				decisions.push({ reason: "conflicting_outcome", scope: { kind: "item", id: change === "conflict" ? item.id : "other" } });
				break;
		}
		await core.acknowledgeParent(taskId);
		const ack = await binding.consume(core, taskId);
		if (change === "unrelated conflict") {
			expect(ack).toEqual({ bound: true, reported: true, consumed: true });
			expect(mutations).toEqual(["bind", "consume"]);
		} else {
			expect(ack?.error).toBeDefined();
			expect(ack?.consumed).toBe(false);
			expect(mutations).toEqual(responseChanges.includes(change) ? ["bind", "consume"] : ["bind"]);
		}
	});
}
