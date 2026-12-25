import { expect, test } from "bun:test";
import { createAgentTaskRuntime } from "../src/agent-task-runtime";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { TaskProtocolError } from "../src/task-protocol";

test("relay replacement fences late continuation completions and retires old bindings", async () => {
	const relay = createInMemoryTaskRelay("memory");
	const make = (id: string) => createTaskCore({ endpoint: { relay: "memory", id }, relay, store: createTaskStore() });
	const old = make("old"),
		fresh = make("fresh"),
		child = make("child");
	await old.connect();
	await fresh.connect();
	await child.connect();
	let lost = false,
		rebound = false,
		oldReads = 0,
		staleReads = 0;
	const original = old.getTask.bind(old),
		freshGet = fresh.getTask.bind(fresh);
	old.getTask = (id) => {
		oldReads++;
		return original(id);
	};
	fresh.getTask = (id) => {
		if (original(id)) staleReads++;
		return freshGet(id);
	};
	let release!: () => void,
		entered = false;
	const held = new Promise<void>((r) => (release = r));
	const http = (async (_url: any) => {
		if (!entered) {
			entered = true;
			await held;
		}
		return Response.json({ ok: true });
	}) as typeof fetch;
	const runtime = createAgentTaskRuntime(
		{ sendMessage() {}, appendEntry() {} },
		undefined,
		async (_signal, rebind) => {
			rebound ||= !!rebind;
			return rebind
				? fresh
				: {
						...old,
						async connect() {
							if (lost) throw new TaskProtocolError("RELAY_RESET", "reset");
							await old.connect();
						},
						async close() {},
					};
		},
		{ fetch: http, callerSession: "owner" },
	);
	const ctx = {
		isIdle: () => false,
		hasPendingMessages: () => false,
		sessionManager: { getEntries: () => [] },
		ui: { setStatus() {}, notify() {}, theme: { fg: (_c: string, t: string) => t } },
	};
	const send = () =>
		runtime.tools
			.find((t) => t.name === "agent_task_send")!
			.execute(
				"call",
				{ to: child.endpoint, task: "assignment", continuation: { id: "record", item: "review" } },
				undefined,
				undefined,
				ctx,
			);
	await runtime.lifecycle.session_start({}, ctx);
	const pending = send();
	while (!entered) await Bun.sleep(1);
	lost = true;
	await runtime.lifecycle.agent_settled({}, ctx);
	expect(rebound).toBe(true);
	const before = oldReads;
	release();
	expect((await pending).details).toEqual({
		taskId: expect.any(String),
		continuation: { bound: false, error: "CONTINUATION_RETIRED" },
	});
	await runtime.lifecycle.agent_settled({}, ctx);
	await runtime.lifecycle.agent_settled({}, ctx);
	expect(oldReads).toBe(before);
	expect(staleReads).toBe(0);
	expect((await send()).details).toMatchObject({ continuation: { bound: true } });
	await runtime.lifecycle.session_shutdown();
});
