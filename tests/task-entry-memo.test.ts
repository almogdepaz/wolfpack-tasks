import { expect, test } from "bun:test";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore } from "../src/task-core";
import { deliverTaskInbox, taskEntryEvidence, type TaskEventDetails } from "../src/task-inbox";
import { createTaskStore } from "../src/task-store";
import { createTaskWorkScope } from "../src/task-work-scope";

const origin = { relay: "memory", id: "origin" }, worker = { relay: "memory", id: "worker" };

/** A long-lived session whose entry array counts element reads; Pi returns a fresh copy of the same entry objects per call. */
function countedSession(prefix: number) {
	const entries: unknown[] = Array.from({ length: prefix }, (_, index) => index % 2
		? { type: "custom_message", customType: "pi-tasks-event", details: { taskId: `old-${index}`, eventId: `old-event-${index}` } }
		: { type: "message", message: { role: "user", content: `turn ${index}` } });
	const counter = { reads: 0 };
	const counted = (items: unknown[]) => new Proxy(items, { get(target, property, receiver) { if (typeof property === "string" && /^\d+$/.test(property)) counter.reads++; return Reflect.get(target, property, receiver); } });
	const sessionManager = { getEntries: () => counted([...entries]) };
	const pi = {
		sendMessage(message: { customType: string; details: TaskEventDetails }) { entries.push({ type: "custom_message", ...message }); },
		appendEntry(customType: string, data: unknown) { entries.push({ type: "custom", customType, data }); },
	};
	return { entries, counter, sessionManager, pi, context: { isIdle: () => true, hasPendingMessages: () => false, sessionManager } };
}

test("a 10k-entry session is scanned once, not once per delivery", async () => {
	const relay = createInMemoryTaskRelay("memory"), originStore = createTaskStore(), workerStore = createTaskStore();
	const parent = createTaskCore({ endpoint: origin, relay, store: originStore });
	const child = createTaskCore({ endpoint: worker, relay, store: workerStore });
	try {
		await parent.connect(); await child.connect();
		const ui = countedSession(10_000);
		const deliver = () => { const work = createTaskWorkScope(undefined, "phased"); return deliverTaskInbox(ui.pi, child, ui.context, work.signal, work); };
		// Index the existing prefix once.
		taskEntryEvidence(ui.sessionManager);
		ui.counter.reads = 0;
		const before = ui.entries.length;
		for (let index = 0; index < 5; index++) {
			await parent.createTask({ target: worker, task: `assignment ${index}`, timeoutMs: 60_000 });
			expect(await deliver()).toBeUndefined();
			taskEntryEvidence(ui.sessionManager);
		}
		// Five assignments: an event, a wake and a relay cursor entry each.
		expect(ui.entries.slice(before).map(entry => (entry as { customType: string }).customType)).toEqual(Array.from({ length: 5 }, () => ["pi-tasks-event", "pi-tasks-wake", "pi-tasks-relay-cursor"]).flat());
		expect(ui.counter.reads).toBeLessThan(1_000);
	} finally { originStore.close(); workerStore.close(); }
});

test("a session whose entries were rewritten rather than appended is rescanned", async () => {
	const relay = createInMemoryTaskRelay("memory"), originStore = createTaskStore(), workerStore = createTaskStore();
	const parent = createTaskCore({ endpoint: origin, relay, store: originStore });
	const child = createTaskCore({ endpoint: worker, relay, store: workerStore });
	try {
		await parent.connect(); await child.connect();
		const ui = countedSession(10);
		const { taskId } = await parent.createTask({ target: worker, task: "assigned", timeoutMs: 60_000 });
		const work = createTaskWorkScope(undefined, "phased");
		expect(await deliverTaskInbox(ui.pi, child, ui.context, work.signal, work)).toBeUndefined();
		expect(taskEntryEvidence(ui.sessionManager).incorporated.has(taskId)).toBe(true);
		// Same length and a new last entry: the assignment evidence is gone from the rewritten session.
		const assignment = ui.entries.findIndex(entry => (entry as { customType?: string; details?: { taskId?: string } }).customType === "pi-tasks-event" && !(entry as { details: { taskId: string } }).details.taskId.startsWith("old-"));
		ui.entries.splice(assignment, 1); ui.entries.push({ type: "message", message: { role: "user", content: "rewritten" } });
		expect(taskEntryEvidence(ui.sessionManager).incorporated.has(taskId)).toBe(false);
	} finally { originStore.close(); workerStore.close(); }
});
