import { expect, test } from "bun:test";
import { createAgentTaskRuntime } from "../src/agent-task-runtime";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";

for (const failure of ["bind", "consume", undefined])
	test(`deadline terminal and ${failure ?? "successful consume"} preserve lifecycle`, async () => {
		let now = Date.now();
		const relay = createInMemoryTaskRelay("memory");
		const core = createTaskCore({
			endpoint: { relay: "memory", id: "parent" },
			relay,
			store: createTaskStore(),
			clock: { now: () => now },
		});
		const child = createTaskCore({ endpoint: { relay: "memory", id: "child" }, relay, store: createTaskStore() });
		await core.connect();
		await child.connect();
		const calls: { verb: string; body: any }[] = [];
		const http = (async (url: any, init: any) => {
			const verb = new URL(String(url)).pathname.split("/").at(-1)!;
			const body = init.body ? JSON.parse(init.body) : {};
			calls.push({ verb, body });
			return verb === failure
				? new Response(null, { status: 503 })
				: Response.json({
						ok: true,
						record: {
							id: "record",
							owner: { sessionId: "owner" },
							revision: 3,
							decisions: [],
							items: [
								{
									id: "review",
									taskId: calls[0]!.body.taskId,
									outcome: { by: "owner", status: "failed" },
									consumed: verb === "consume" ? { status: "failed" } : null,
								},
							],
						},
					});
		}) as typeof fetch;
		const runtime = createAgentTaskRuntime({ sendMessage() {}, appendEntry() {} }, core, undefined, {
			fetch: http,
			callerSession: "owner",
		});
		const invoke = async (name: string, params: any) =>
			(await runtime.tools.find((t) => t.name === name)!.execute("call", params, undefined, undefined, {} as any)).details as any;
		const sent = await invoke("agent_task_send", {
			to: child.endpoint,
			task: "expires",
			timeoutMs: 1000,
			continuation: { id: "record", item: "review" },
		});
		expect(sent.error).toBeUndefined();
		if (failure === "bind") expect(sent.continuation).toMatchObject({ bound: false, error: "CONTINUATION_HTTP_503" });
		now += 1001;
		await core.evaluateTimeouts();
		expect(core.getTask(sent.taskId)!.status).toBe("timed_out");
		const ack = await invoke("agent_task_ack", { taskId: sent.taskId });
		expect(ack.error).toBeUndefined();
		expect(core.getTask(sent.taskId)!.status).toBe("timed_out");
		if (failure) expect(ack.continuation.error).toBe("CONTINUATION_HTTP_503");
		else expect(ack.continuation.consumed).toBe(true);
		if (failure !== "bind") expect(calls.find((c) => c.verb === "report")!.body.status).toBe("failed");
		if (failure === "consume") {
			expect(ack.continuation.consumed).toBe(false);
			await invoke("agent_task_ack", { taskId: sent.taskId });
			const attempts = calls.filter((c) => c.verb === "consume");
			expect(attempts).toHaveLength(2);
			expect(attempts[0]!.body.opId).toBe(attempts[1]!.body.opId);
		}
		await runtime.lifecycle.session_shutdown();
	});
