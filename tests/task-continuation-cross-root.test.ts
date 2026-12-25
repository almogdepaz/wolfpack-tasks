import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createAgentTaskRuntime } from "../src/agent-task-runtime";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";

const checkout = process.env.PI_TASKS_CONTINUATION_CORE;
// The full broker fixture puts every session under one project. Use the same
// HTTP handlers and store with two distinct session roots instead.
async function fixture(http: typeof fetch = fetch) {
	const { ContinuationGateway } = await import(join(checkout!, "src/continuation/gateway.ts"));
	const { ContinuationStore } = await import(join(checkout!, "src/continuation/store.ts"));
	const { createContinuationRoutes } = await import(join(checkout!, "src/server/continuation-routes.ts"));
	const root = realpathSync(mkdtempSync(join(tmpdir(), "continuation-roots-")));
	const owner = crypto.randomUUID(),
		child = crypto.randomUUID();
	const sessions = new Map<string, { sessionId: string; projectPath: string; alive: boolean }>(
		[owner, child].map((sessionId) => {
			const projectPath = join(root, sessionId);
			mkdirSync(projectPath);
			return [sessionId, { sessionId, projectPath, alive: true }] as const;
		}),
	);
	const gateway = new ContinuationGateway({
		store: new ContinuationStore(join(root, "records")),
		session: (id: string) => sessions.get(id),
	});
	const routes = createContinuationRoutes({ continuationGateway: gateway });
	const server = createServer((req, res) => routes[`${req.method} ${req.url!.split("?")[0]}`](req, res));
	const relay = createInMemoryTaskRelay("memory");
	const endpoint = (id: string) => createTaskCore({ endpoint: { relay: "memory", id }, relay, store: createTaskStore() });
	const origin = endpoint("parent"),
		worker = endpoint("worker");
	await origin.connect();
	await worker.connect();
	server.listen(0, "127.0.0.1");
	await once(server, "listening");
	const address = server.address();
	if (!address || typeof address === "string") throw new Error("missing loopback address");
	const runtime = createAgentTaskRuntime({ sendMessage() {}, appendEntry() {} }, origin, undefined, {
		callerSession: owner,
		fetch: http,
		baseUrl: `http://127.0.0.1:${address.port}`,
	});
	const invoke = async (name: string, params: any) =>
		(await runtime.tools.find((t) => t.name === name)!.execute("call", params, undefined, undefined, {} as any)).details as any;
	async function close() {
		await runtime.lifecycle.session_shutdown();
		server.close();
		rmSync(root, { recursive: true, force: true });
	}
	return { root, owner, child, gateway, origin, worker, invoke, close };
}

test.skipIf(!checkout)("real core: ACK reconciles only the matching child-root outcome", async () => {
	const { root, owner, child, gateway, origin, worker, invoke, close } = await fixture();
	try {
		const childRef = join(root, child, "result.md"),
			ownerRef = join(root, owner, "result.md");
		writeFileSync(childRef, "reviewed");
		writeFileSync(ownerRef, "reviewed");
		symlinkSync(join(root, owner), join(root, "alias"), "dir");
		const digest = createHash("sha256").update("reviewed").digest("hex");
		const items = ["review", "missing", "conflict", "mismatch", "owner"].map((id) => ({ id, childSessionId: child }));
		const {
			record: { id },
		} = await gateway.execute("create", { callerSession: owner, opId: crypto.randomUUID(), goal: "review", items });
		for (const { id: item } of items) {
			const { taskId, continuation } = await invoke("agent_task_send", { to: worker.endpoint, task: item, continuation: { id, item } });
			expect(continuation).toEqual({ bound: true });
			await worker.receive();
			const report = (callerSession: string, status: string) =>
				gateway.execute("report", { id, itemId: item, callerSession, opId: crypto.randomUUID(), status, resultRef: childRef });
			if (item !== "missing" && item !== "owner") await report(child, "completed");
			if (item === "review")
				await expect(report(owner, "completed")).rejects.toMatchObject({ status: 400, code: "CONTINUATION_ARTIFACT_INVALID" });
			if (item === "conflict")
				await expect(report(child, "failed")).rejects.toMatchObject({ status: 409, code: "CONTINUATION_CONFLICTING_OUTCOME" });
			// Same bytes at a different path must not be substituted for the child's report.
			const ref = item === "owner" ? join(root, "alias", "result.md") : item === "mismatch" ? ownerRef : childRef;
			await worker.submitIntent({ taskId, type: "task.completed", payload: { summary: "done", result: { continuationResultRef: ref } } });
			await origin.receive();
			const ack = await invoke("agent_task_ack", { taskId });
			expect(ack.error).toBeUndefined();
			expect(origin.getTask(taskId)!.events.some((e) => e.type === "task.parent_acknowledged")).toBe(true);
			const read = async () => (await gateway.get(id)).record.items.find((i: { id: string }) => i.id === item);
			const current = await read();
			if (item === "review" || item === "owner") {
				expect(ack.continuation).toEqual({ bound: true, reported: true, consumed: true });
				expect(current.outcome).toMatchObject({
					by: item === "review" ? "child" : "owner",
					status: "completed",
					resultRef: realpathSync(ref),
					digest,
				});
				expect(current.consumed).toMatchObject({ status: "completed", digest });
				await invoke("agent_task_ack", { taskId });
				expect(await read()).toEqual(current);
			} else {
				expect(ack.continuation.error).toBeDefined();
				expect(current.consumed).toBeNull();
				if (item === "missing") expect(current.outcome).toBeNull();
			}
		}
	} finally {
		await close();
	}
});

for (const reset of [false, true]) {
	test.skipIf(!checkout)(`real core: lost consume response, replay after human reset: ${reset}`, async () => {
		const attempts: string[] = [];
		const http = (async (url: string, init: RequestInit) => {
			const response = await fetch(url, init);
			if (url.endsWith("/consume") && response.ok) {
				attempts.push(JSON.parse(String(init.body)).opId);
				if (attempts.length === 1) {
					await response.arrayBuffer();
					throw new Error("lost response after commit");
				}
			}
			return response;
		}) as typeof fetch;
		const { owner, child, gateway, origin, worker, invoke, close } = await fixture(http);
		try {
			const item = "review";
			const {
				record: { id },
			} = await gateway.execute("create", {
				callerSession: owner,
				opId: crypto.randomUUID(),
				goal: "review",
				items: [{ id: item, childSessionId: child }],
			});
			const { taskId } = await invoke("agent_task_send", { to: worker.endpoint, task: item, continuation: { id, item } });
			await worker.receive();
			await worker.submitIntent({ taskId, type: "task.completed", payload: { summary: "done" } });
			await origin.receive();
			const ack = () => invoke("agent_task_ack", { taskId });
			const read = async () => (await gateway.get(id)).record.items[0];
			expect((await ack()).continuation).toMatchObject({ consumed: false, error: "CONTINUATION_UNAVAILABLE" });
			const committed = await read();
			expect(committed.consumed).toMatchObject({ status: "completed", opId: attempts[0] });
			if (reset) {
				await expect(
					gateway.execute("report", { id, itemId: item, callerSession: child, opId: crypto.randomUUID(), status: "failed" }),
				).rejects.toMatchObject({ code: "CONTINUATION_CONFLICTING_OUTCOME" });
				const decisionId = (await gateway.get(id)).record.decisions[0].id;
				await gateway.execute("decide", {
					id,
					callerSession: null,
					opId: crypto.randomUUID(),
					decisionId,
					action: "accept",
					reportIndex: 0,
				});
				expect((await read()).outcome).toEqual(committed.outcome);
				expect((await read()).consumed).toBeNull();
			} else {
				// A newer revision alone does not invalidate a still-current consumption.
				await gateway.execute("add", { id, callerSession: owner, opId: crypto.randomUUID(), items: [{ id: "other" }] });
			}
			const retry = await ack();
			expect(retry.error).toBeUndefined();
			expect(attempts).toEqual([committed.consumed.opId, committed.consumed.opId]);
			expect((await read()).consumed).toEqual(reset ? null : committed.consumed);
			expect(origin.getTask(taskId)!.events.filter((e) => e.type === "task.parent_acknowledged")).toHaveLength(1);
			const expected = reset ? { consumed: false, error: "CONTINUATION_CONSUME_UNCONFIRMED" } : { consumed: true };
			expect(retry.continuation).toMatchObject(expected);
			expect((await invoke("agent_task_status", { taskId })).continuation).toMatchObject(expected);
		} finally {
			await close();
		}
	});
}
