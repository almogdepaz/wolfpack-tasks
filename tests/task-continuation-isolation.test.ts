import { expect, test } from "bun:test";
import { createAgentTaskRuntime } from "../src/agent-task-runtime";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";

export async function fixture(http: typeof fetch) {
	const relay = createInMemoryTaskRelay("memory");
	const core = createTaskCore({ endpoint: { relay: "memory", id: "parent" }, relay, store: createTaskStore() });
	const child = createTaskCore({ endpoint: { relay: "memory", id: "child" }, relay, store: createTaskStore() });
	await core.connect();
	await child.connect();
	const runtime = createAgentTaskRuntime({ sendMessage() {}, appendEntry() {} }, core, undefined, {
		fetch: http,
		callerSession: "owner",
		baseUrl: "http://127.0.0.1:12345",
	});
	const invoke = async (name: string, params: any) =>
		(await runtime.tools.find((t) => t.name === name)!.execute("call", params, undefined, undefined, {} as any)).details as any;
	const send = (bound = true) =>
		invoke("agent_task_send", { to: child.endpoint, task: "assignment", ...(bound && { continuation: { id: "record", item: "review" } }) });
	const finish = async (id: string) => {
		await child.receive();
		await child.submitIntent({ taskId: id, type: "task.completed", payload: { summary: "done" } });
		await core.receive();
	};
	const context = {
		isIdle: () => false,
		hasPendingMessages: () => false,
		sessionManager: { getEntries: () => [] },
		ui: { setStatus() {}, notify() {}, theme: { fg: (_c: string, t: string) => t } },
	};
	return { core, child, runtime, invoke, send, finish, context };
}
const fast = async (p: Promise<unknown>) =>
	await Promise.race([
		p,
		Bun.sleep(150).then(() => {
			throw new Error("continuation delayed task lifecycle");
		}),
	]);
test("unbound ACK bypasses failing bound tasks; concurrent core requests are capped", async () => {
	let active = 0,
		max = 0;
	const http = (async (_u: any, init: any) => {
		active++;
		max = Math.max(max, active);
		try {
			await new Promise((_, reject) => init.signal.addEventListener("abort", () => reject(init.signal.reason), { once: true }));
		} finally {
			active--;
		}
		return Response.json({ ok: true });
	}) as typeof fetch;
	const h = await fixture(http);
	const plain = await h.send(false);
	await h.finish(plain.taskId);
	const sends = Array.from({ length: 6 }, () => h.send());
	try {
		await Bun.sleep(20);
		const ack: any = await fast(h.invoke("agent_task_ack", { taskId: plain.taskId }));
		expect(ack.continuation).toBeUndefined();
		expect(max).toBe(4);
	} finally {
		await Promise.all(sends);
		await h.runtime.lifecycle.session_shutdown();
	}
}, 10000);
test("terminal refresh never awaits multi-item reporting; eventual report and consume respect one foreground budget", async () => {
	let slow = false;
	const verbs: string[] = [];
	let firstTask: string | undefined;
	const http = (async (url: any, init: any) => {
		const verb = String(url).split("/").at(-1)!.split("?")[0]!;
		verbs.push(verb);
		if (verb === "bind") firstTask ??= JSON.parse(init.body).taskId;
		if (slow) await Bun.sleep(900);
		return Response.json({
			ok: true,
			record: {
				id: "record",
				owner: { sessionId: "owner" },
				revision: 3,
				decisions: [],
				items: [
					{
						id: "review",
						taskId: firstTask,
						outcome: { by: "owner", status: "completed" },
						consumed: verb === "consume" ? { status: "completed" } : null,
					},
				],
			},
		});
	}) as typeof fetch;
	const h = await fixture(http);
	const a = await h.send(),
		b = await h.send();
	await h.finish(a.taskId);
	await h.finish(b.taskId);
	slow = true;
	try {
		await fast(h.runtime.lifecycle.session_start({}, h.context));
		await fast(h.runtime.lifecycle.agent_settled({}, h.context));
		const start = performance.now();
		const ack = await h.invoke("agent_task_ack", { taskId: a.taskId });
		expect(performance.now() - start).toBeLessThan(2200);
		expect(ack.continuation.pending).toBe(true);
		await Bun.sleep(1100);
		const status = await h.invoke("agent_task_status", { taskId: a.taskId });
		expect(status.continuation).toMatchObject({ bound: true, reported: true, consumed: true });
		expect(status.continuation.pending).toBeUndefined();
		expect(h.core.getTask(a.taskId)!.status).toBe("completed");
		expect(verbs.filter((v) => v === "report")).toHaveLength(2);
	} finally {
		await h.runtime.lifecycle.session_shutdown();
	}
}, 10000);
