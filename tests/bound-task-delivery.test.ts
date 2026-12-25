import { expect, test } from "bun:test";
import { createAgentTaskRuntime, type AgentTaskRuntimeContext } from "../src/agent-task-runtime";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore } from "../src/task-core";
import { TaskProtocolError } from "../src/task-protocol";
import { createTaskStore } from "../src/task-store";

async function fixture() {
	const relay = createInMemoryTaskRelay("memory");
	const make = (id: string) => createTaskCore({ endpoint: { relay: relay.id, id }, relay, store: createTaskStore() });
	const parent = make("parent"),
		child = make("child");
	await parent.connect();
	await child.connect();
	const item = {
		id: "item",
		taskId: "",
		outcome: null as null | { status: string; by: string },
		consumed: null as null | { status: string; opId: string },
	};
	const record = { id: "plan", revision: 1, owner: { sessionId: "owner" }, decisions: [], items: [item] };
	const calls: string[] = [];
	const http = async (url: string, init: RequestInit) => {
		const verb = new URL(url).pathname.split("/").at(-1)!;
		const body = init.body ? JSON.parse(String(init.body)) : {};
		calls.push(verb);
		if (verb === "bind") item.taskId = body.taskId;
		if (verb === "report") item.outcome = { status: body.status, by: "owner" };
		if (verb === "consume") item.consumed = { status: body.status, opId: body.opId };
		if (verb !== "get") record.revision++;
		return Response.json({ ok: true, record, result: { revision: record.revision } });
	};
	const runtime = createAgentTaskRuntime({ sendMessage() {}, appendEntry() {} }, parent, undefined, {
		fetch: http as typeof fetch,
		callerSession: "owner",
		baseUrl: "http://127.0.0.1:1",
	});
	const invoke = async (name: string, args: Record<string, unknown>) => {
		const result = await runtime.tools
			.find((t) => t.name === name)!
			.execute("call", args, undefined, undefined, {} as AgentTaskRuntimeContext);
		const details = result.details as {
			taskId: string;
			error?: { code: string };
			continuation?: { bound: boolean; consumed?: boolean; error?: string };
		};
		return { ...details, text: result.content[0]!.text };
	};
	const send = () => invoke("agent_task_send", { to: child.endpoint, task: "review", continuation: { id: record.id, item: item.id } });
	const finish = async (taskId: string) => {
		await child.receive();
		await child.submitIntent({ taskId, type: "task.completed", payload: { summary: "reviewed" } });
		await parent.receive();
	};
	const ack = (taskId: string) => invoke("agent_task_ack", { taskId });
	return { relay, parent, child, item, calls, send, finish, ack, shutdown: runtime.lifecycle.session_shutdown };
}

test("an admitted assignment keeps its binding through an outbox repair without a second send", async () => {
	const h = await fixture();
	h.relay.failNextSend();
	const sent = await h.send();
	expect(sent.error).toMatchObject({ code: "TASK_ERROR", retryable: true });
	expect(h.parent.getTask(sent.taskId)?.status).toBe("active");
	await h.parent.flushOutbox();
	await h.finish(sent.taskId);
	const ack = await h.ack(sent.taskId);
	expect(h.parent.listTasks()).toHaveLength(1);
	expect(h.child.listTasks()).toHaveLength(1);
	expect(sent.continuation).toMatchObject({ bound: true });
	expect(sent.text).toContain(sent.taskId);
	expect(sent.text).not.toContain("task accepted");
	expect(h.item.taskId).toBe(sent.taskId);
	expect(ack.continuation?.consumed).toBe(true);
});

test("late binding observes a canonical origin ACK while the relay reply was pending", async () => {
	const h = await fixture();
	const send = h.relay.send.bind(h.relay);
	const accepted = Promise.withResolvers<string>();
	const release = Promise.withResolvers<void>();
	h.relay.send = async (envelope) => {
		const reply = await send(envelope);
		if (envelope.kind === "assignment") {
			accepted.resolve(envelope.taskId);
			await release.promise;
		}
		return reply;
	};
	const pending = h.send();
	const taskId = await accepted.promise;
	try {
		await h.child.receive();
		await h.child.submitIntent({ taskId, type: "task.completed", payload: { summary: "reviewed" } });
		// The lifecycle intakes a page before it repairs outstanding deliveries.
		await h.parent.intakeInbox();
		const ack = h.ack(taskId);
		// Both flushes can now wait on the first in-flight envelope.
		await new Promise<void>(resolve => setImmediate(resolve));
		expect(h.parent.getTask(taskId)?.events.at(-1)?.type).toBe("task.parent_acknowledged");
		expect(h.calls).toEqual([]);
		release.resolve();
		expect((await ack).error).toBeUndefined();
	} finally {
		release.resolve();
	}
	expect((await pending).continuation).toMatchObject({ bound: true, reported: true, consumed: true });
	expect(h.calls.filter((c) => c === "consume")).toHaveLength(1);
});

test("retirement after local admission preserves the delivery error and never starts a late bind", async () => {
	const h = await fixture();
	h.relay.send = async () => {
		await h.shutdown();
		throw new TaskProtocolError("RELAY_UNAVAILABLE", "disconnected");
	};
	const result = await h.send();
	expect(h.parent.getTask(result.taskId)?.status).toBe("active");
	expect(result.error?.code).toBe("RELAY_UNAVAILABLE");
	expect(result.continuation).toEqual({ bound: false, error: "CONTINUATION_RETIRED" });
	expect(h.calls).toEqual([]);
});

test("a lookup failure cannot attach a Plan to an unrelated existing task", async () => {
	const h = await fixture();
	const { taskId } = await h.parent.createTask({ target: h.child.endpoint, task: "review", timeoutMs: 60000 });
	h.relay.resolve = async () => {
		throw new TaskProtocolError("RELAY_UNAVAILABLE", "lookup failed", { details: { taskId } });
	};
	expect((await h.send()).error?.code).toBe("RELAY_UNAVAILABLE");
	expect(h.calls).toEqual([]);
});

for (const failure of ["transient", "blocked"] as const) {
	test(`a locally recorded ACK consumes the confirmed result despite ${failure} delivery failure`, async () => {
		const h = await fixture();
		const { taskId } = await h.send();
		expect((await h.ack(taskId)).error?.code).toBe("TASK_NOT_TERMINAL");
		expect(h.calls).toEqual(["bind"]);
		await h.finish(taskId);
		if (failure === "transient") h.relay.failNextSend();
		else
			h.relay.send = async () => {
				throw new TaskProtocolError("TARGET_NOT_REGISTERED", "gone", { retryable: false });
			};
		const result = await h.ack(taskId);
		expect(result.error?.code).toBe(failure === "transient" ? "TASK_ERROR" : "TARGET_NOT_REGISTERED");
		expect(h.parent.getTask(taskId)!.events.at(-1)?.type).toBe("task.parent_acknowledged");
		expect(result.continuation?.consumed).toBe(true);
		expect(result.text).toContain("origin ACK recorded");
		expect(result.text).toContain(taskId);
		if (failure === "transient") await h.parent.flushOutbox();
		await h.ack(taskId);
		expect(h.parent.getTask(taskId)!.events.filter((e) => e.type === "task.parent_acknowledged")).toHaveLength(1);
		expect(h.calls.filter((c) => c === "consume")).toHaveLength(1);
	});
}
