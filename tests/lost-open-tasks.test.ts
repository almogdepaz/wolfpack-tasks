import { afterEach, beforeEach, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createFauxCore, fauxAssistantMessage } from "@earendil-works/pi-ai";
import { createAgentSession, DefaultResourceLoader, ModelRuntime, SessionManager, type ExtensionAPI } from "@earendil-works/pi-coding-agent";

import { createConfiguredTaskCore } from "../src/configured-task-core";
import { ACTIVE_POLL_MS, IDLE_POLL_MS, registerAgentTaskTools } from "../src/extension";
import { createAgentTaskRuntime } from "../src/agent-task-runtime";
import type { CommandRunner } from "../src/wolfpack-command";
import { startHarness, waitFor, wolfpackEnv } from "./claude-harness";

const RELAY = "wolfpack-pi-tasks-v2", PROFILE = "volatile-v1";
const OWN_SESSION = "10000000-0000-4000-8000-000000000001";
const uuid = (prefix: string, value: number) => `${prefix}0000000-0000-4000-8000-${String(value).padStart(12, "0")}`;
const worker = (value: number) => ({ relay: RELAY, id: uuid("a", value) });
const child = (value: number) => uuid("c", value);
const ASSIGNMENT = "secret assignment text";

const savedSession = process.env.WOLFPACK_SESSION_ID, savedName = process.env.WOLFPACK_SESSION_NAME;
const cleanups: Array<() => Promise<unknown>> = [];
beforeEach(() => { process.env.WOLFPACK_SESSION_ID = OWN_SESSION; process.env.WOLFPACK_SESSION_NAME = "parent"; });
afterEach(async () => {
	for (const cleanup of cleanups.splice(0)) await cleanup();
	if (savedSession === undefined) delete process.env.WOLFPACK_SESSION_ID; else process.env.WOLFPACK_SESSION_ID = savedSession;
	if (savedName === undefined) delete process.env.WOLFPACK_SESSION_NAME; else process.env.WOLFPACK_SESSION_NAME = savedName;
});

type Item = { cursor: string; target: string; envelope: Record<string, unknown> & { envelopeId: string } };
/** A local relay with server mailbox semantics: every endpoint lifetime gets a fresh endpoint. */
function createRelay() {
	const items: Item[] = [];
	const sends: Array<Record<string, any>> = [];
	let connects = 0, seq = 0, epoch = 1;
	const relay = {
		items, sends, endpoint: { relay: RELAY, id: "" },
		connectError: undefined as string | undefined, sendError: undefined as string | undefined, hangSends: false,
		onConnect: undefined as (() => void) | undefined, holdReceive: undefined as Promise<void> | undefined,
		reset() { epoch++; },
		push(envelope: Record<string, unknown> & { envelopeId: string }) {
			items.push({ cursor: String(++seq), target: relay.endpoint.id, envelope: { protocolVersion: 2, target: relay.endpoint, createdAt: new Date().toISOString(), ...envelope } });
		},
		childEvent(childSessionId: string, payload: Record<string, unknown> = {}) {
			const eventId = `${childSessionId}:boot:${seq + 1}`;
			relay.push({ envelopeId: `wolfpack.child_event:${eventId}`, source: { relay: RELAY, id: uuid("e", 1) }, payload: {
				kind: "wolfpack.child_event/v1", eventId, bootId: "boot", seq: seq + 1, childSessionId, childName: "worker-a", parentSessionId: OWN_SESSION,
				event: "done", state: "done", observedAt: new Date().toISOString(), ...payload,
			} });
		},
		terminal(taskId: string, source: { relay: string; id: string }, type: "task.completed" | "task.failed") {
			relay.push({ envelopeId: crypto.randomUUID(), source, payload: { taskId, kind: "intent", payload: { intentId: crypto.randomUUID(), taskId, type, payload: { summary: "finished" } } } });
		},
		fetch: Object.assign(async (_url: unknown, init?: RequestInit) => {
			const body = JSON.parse(String(init?.body));
			const epochId = uuid("0", epoch);
			const reply = (value: unknown) => Response.json({ ok: true, profile: PROFILE, epoch: epochId, value });
			const refuse = (code: string) => Response.json({ ok: false, profile: PROFILE, epoch: epochId, error: { code, message: code, retryable: false } });
			if (body.epoch !== undefined && body.epoch !== epochId) return refuse("RELAY_RESET");
			switch (body.operation) {
				case "connect":
					if (relay.connectError) return refuse(relay.connectError);
					if (body.epoch === undefined) { relay.endpoint = { relay: RELAY, id: uuid("b", ++connects) }; relay.onConnect?.(); }
					return reply({ kind: "connected", endpoint: relay.endpoint, leaseExpiresAt: new Date(Date.now() + 60_000).toISOString() });
				case "resolve": return reply({ kind: "resolved", endpoint: body.target });
				case "send":
					sends.push(body.envelope);
					if (relay.hangSends) return new Promise<Response>((_, reject) => init?.signal?.addEventListener("abort", () => reject(new Error("aborted"))));
					if (relay.sendError) return refuse(relay.sendError);
					return reply({ kind: "accepted", envelopeId: body.envelope.envelopeId, acceptanceId: crypto.randomUUID(), duplicate: false, forwarding: "local" });
				case "acknowledge": {
					const index = items.findIndex(item => item.envelope.envelopeId === body.envelopeId);
					if (index >= 0) items.splice(index, 1);
					return reply({ kind: "acknowledged", duplicate: index < 0 });
				}
				case "receive": {
					await relay.holdReceive;
					const waiting = items.filter(item => item.target === body.endpoint.id && BigInt(item.cursor) > BigInt(body.cursor)), page = waiting.slice(0, body.limit);
					return reply({ kind: "page", deliveries: page.map(({ cursor, envelope }) => ({ cursor, envelope })), nextCursor: page.at(-1)?.cursor ?? body.cursor, hasMore: waiting.length > page.length });
				}
				default: return reply({ kind: "disconnected" });
			}
		}, { preconnect: fetch.preconnect }) as typeof fetch,
	};
	return relay;
}

/** `wolfpack session status` for the listed child sessions; every other session is unknown. */
function sessionStatus(endpoints: ReadonlyMap<string, { relay: string; id: string }>) {
	const lookups: string[] = [];
	const run: CommandRunner = async argv => {
		const session = argv[3]!;
		lookups.push(session);
		const endpoint = endpoints.get(session);
		if (!endpoint) return { exitCode: 1, stderr: "", stdout: JSON.stringify({ ok: false, error: { code: "SESSION_NOT_FOUND" } }) };
		return { exitCode: 0, stderr: "", stdout: JSON.stringify({ ok: true, selector: session, sessionId: session, session: "worker-a", state: "active",
			terminal: { exists: true, alive: true, status: "ready" }, taskEndpoint: endpoint,
			taskTransport: { profile: PROFILE, epoch: uuid("0", 1), endpoint, leaseExpiresAt: new Date(Date.now() + 60_000).toISOString() } }) };
	};
	return { lookups, run };
}

interface Sent { readonly customType: string; readonly content: string; readonly display: boolean; readonly details: any; readonly wake: boolean }
interface ToolResult { readonly content: readonly { readonly text: string }[]; readonly details: any }

/** One extension lifetime over a session history that outlives it. */
async function startParent(relay: ReturnType<typeof createRelay>, history: SessionManager, run: CommandRunner = sessionStatus(new Map()).run, idleAtStart = true, startup: { mode?: string; discover?: boolean } = {}) {
	const sent: Sent[] = [];
	const handlers: Record<string, (event: unknown, context: unknown) => Promise<unknown>> = {};
	const tools: Record<string, { execute(id: string, params: unknown, signal: AbortSignal | undefined, update: undefined, context: unknown): Promise<ToolResult> }> = {};
	registerAgentTaskTools({
		on(name: string, handler: (event: unknown, context: unknown) => Promise<unknown>) { handlers[name] = handler; },
		registerTool(tool: { name: string }) { tools[tool.name] = tool as never; },
		sendMessage(message: Omit<Sent, "wake">, options: { triggerTurn: boolean }) {
			sent.push({ ...message, wake: options.triggerTurn });
			history.appendCustomMessageEntry(message.customType, message.content, message.display, message.details);
		},
		appendEntry(customType: string, data: unknown) { history.appendCustomEntry(customType, data); },
	} as unknown as ExtensionAPI, undefined, (signal, rebind) => createConfiguredTaskCore({ sessionName: "parent", baseUrl: "http://127.0.0.1:1", fetch: relay.fetch, rebind }, signal), run);
	let idle = idleAtStart, stopped = false;
	const context = {
		mode: startup.mode ?? "tui", isIdle: () => idle, hasPendingMessages: () => false, sessionManager: history,
		ui: { setStatus() { undefined; }, notify() { undefined; }, theme: { fg: (_color: string, text: string) => text } },
	};
	const parent = {
		sent,
		notices: () => sent.filter(message => message.customType === "pi-tasks-lost"),
		childEvents: () => sent.filter(message => message.customType === "pi-tasks-child-events"),
		wakes: () => sent.filter(message => message.wake),
		setIdle(value: boolean) { idle = value; },
		call: (name: string, params: Record<string, unknown>) => tools[name]!.execute("call", params, new AbortController().signal, undefined, context),
		async send(target: { relay: string; id: string }, params: Record<string, unknown> = {}): Promise<string> {
			return (await parent.call("agent_task_send", { to: target, task: ASSIGNMENT, ...params })).details.taskId;
		},
		refresh: (messages: readonly unknown[] = []) => handlers.agent_end!({ type: "agent_end", messages }, context),
		/** Refresh, then let session lookups and the refresh they request finish. */
		async settle() { await parent.refresh(); await Bun.sleep(5); await parent.refresh(); },
		discover: () => handlers.resources_discover!({ type: "resources_discover", reason: "startup" }, context),
		/** The same extension instance starts another lifetime. */
		async restart() { await parent.stop(); stopped = false; await handlers.session_start!({}, context); },
		async stop() { if (!stopped) { stopped = true; await handlers.session_shutdown!({}, context); } },
	};
	cleanups.push(parent.stop);
	await handlers.session_start!({}, context);
	// The caller of a start can still submit a prompt, so lost tasks never wake the session during session_start.
	expect(sent.filter(message => message.customType.startsWith("pi-tasks-lost") || message.details.lostTaskIds)).toEqual([]);
	// Pi sends resources_discover when every extension has finished session_start.
	if (startup.discover !== false) await parent.discover();
	await parent.refresh();
	return parent;
}

const entries = (history: SessionManager, customType: string) => history.getEntries().flatMap(entry => entry.type === "custom" && entry.customType === customType ? [entry.data as any] : []);

test("a done event of a lost task's worker wakes the reloaded parent once, after one notice", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	const origin = relay.endpoint;
	const taskId = await before.send(worker(1), { timeoutMs: 60_000 });
	await before.stop();

	const after = await startParent(relay, history, status.run);
	expect(after.sent.map(message => [message.customType, message.display, message.wake])).toEqual([["pi-tasks-lost", true, false], ["pi-tasks-lost-wake", false, true]]);
	const notice = after.notices()[0]!.content;
	expect(notice).toContain(taskId);
	expect(notice).toContain(worker(1).id);
	expect(notice).toContain("outcome is unknown");
	expect(notice).toContain("Do not resend blindly");
	expect(notice).not.toContain(ASSIGNMENT);
	expect(entries(history, "pi-tasks-open")).toEqual([{ taskId, sessionId: OWN_SESSION, origin, target: worker(1), expiresAt: expect.any(Number) }]);
	// Nothing is revived or resent.
	expect((await after.call("agent_task_status", { taskId })).details.error.code).toBe("UNKNOWN_TASK");
	expect(relay.sends).toHaveLength(1);

	relay.childEvent(child(1));
	await after.refresh();
	await waitFor(() => after.childEvents().length === 1);
	expect(after.childEvents()[0]!.content).toContain("event done");
	expect(after.childEvents()[0]!.content).toContain(taskId);
	expect(after.childEvents()[0]!.content).toContain("not a task outcome");
	for (const message of [notice, after.childEvents()[0]!.content]) expect(message).toContain("send it a new task that asks for its result");
	expect(after.wakes()).toHaveLength(2);
	relay.childEvent(child(1));
	await after.settle();
	expect(after.sent).toHaveLength(4);
	expect(status.lookups).toEqual([child(1)]);
	await after.stop();

	const again = await startParent(relay, history, status.run);
	relay.childEvent(child(1));
	await again.settle();
	expect(again.sent).toEqual([]);
	expect(status.lookups).toHaveLength(1);
});

/** A real Pi session over an existing history: the extension is loaded, and a local model answers every request. */
async function realSession(relay: ReturnType<typeof createRelay>, history: SessionManager, run: CommandRunner, otherExtension: (pi: ExtensionAPI) => void = () => undefined) {
	const directory = mkdtempSync(join(tmpdir(), "pi-tasks-lost-")), requests: string[][] = [];
	const faux = createFauxCore({ api: "faux", provider: "faux" });
	const answer = (context: { messages: readonly unknown[] }) => {
		requests.push(context.messages.map(message => JSON.stringify(message)));
		faux.appendResponses([answer as never]);
		return fauxAssistantMessage(`answer ${requests.length}`);
	};
	faux.setResponses([answer as never]);
	const modelRuntime = await ModelRuntime.create({ authPath: join(directory, "auth.json"), modelsPath: join(directory, "models.json"), allowModelNetwork: false });
	modelRuntime.registerProvider("faux", { baseUrl: "http://127.0.0.1:1", apiKey: "local", api: faux.api, streamSimple: faux.streamSimple as never, models: faux.models as never });
	const resourceLoader = new DefaultResourceLoader({ cwd: directory, agentDir: directory, noExtensions: true, noSkills: true, noPromptTemplates: true, noThemes: true, noContextFiles: true,
		extensionFactories: [pi => registerAgentTaskTools(pi, undefined, (signal, rebind) => createConfiguredTaskCore({ sessionName: "parent", baseUrl: "http://127.0.0.1:1", fetch: relay.fetch, rebind }, signal), run), otherExtension] });
	await resourceLoader.reload();
	const { session } = await createAgentSession({ cwd: directory, agentDir: directory, resourceLoader, sessionManager: history, modelRuntime, model: modelRuntime.getModel("faux", faux.getModel().id)!, noTools: "builtin" });
	cleanups.push(async () => {
		await session.extensionRunner.emit({ type: "session_shutdown", reason: "quit" });
		session.dispose();
		rmSync(directory, { recursive: true, force: true });
	});
	/** Model-visible history after `from`: user prompts, assistant text and custom message types, in order. */
	const transcript = (from: number) => history.getEntries().slice(from).flatMap(entry => {
		if (entry.type === "custom_message") return [entry.customType];
		if (entry.type !== "message" || (entry.message.role !== "user" && entry.message.role !== "assistant")) return [];
		const { content } = entry.message;
		return [`${entry.message.role}: ${typeof content === "string" ? content : content.map(part => part.type === "text" ? part.text : part.type).join("")}`];
	});
	return { session, requests, transcript };
}

const NOTICE = ["pi-tasks-lost", "pi-tasks-lost-wake"], SIGNAL = ["pi-tasks-child-events", "pi-tasks-child-events-wake"];

test.each([false, true])("real session: a restart with a prompt keeps and answers the prompt, then gives the notice and one wake (done at startup: %s)", async doneAtStartup => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	const taskId = await before.send(worker(1));
	await before.stop();
	if (doneAtStartup) relay.onConnect = () => relay.childEvent(child(1));

	const from = history.getEntries().length;
	const { session, requests, transcript } = await realSession(relay, history, status.run);
	await session.bindExtensions({ mode: "tui" });
	await session.prompt("USER PROMPT");
	const expected = [...NOTICE, ...(doneAtStartup ? SIGNAL : [])];
	await waitFor(() => expected.every(type => transcript(from).includes(type)) && session.isIdle);
	await session.waitForIdle();

	const seen = transcript(from);
	expect(seen.slice(0, 3)).toEqual(["user: USER PROMPT", "assistant: answer 1", "pi-tasks-lost"]);
	for (const type of expected) expect(seen.filter(item => item === type)).toHaveLength(1);
	expect(requests[0]!.join()).toContain("USER PROMPT");
	expect(requests[0]!.join()).not.toContain(taskId);
	expect(requests.at(-1)!.join()).toContain(taskId);
	// Later settles add nothing.
	const settled = transcript(from).length;
	await session.prompt("SECOND PROMPT");
	await session.waitForIdle();
	expect(transcript(from).slice(settled)).toEqual(["user: SECOND PROMPT", expect.stringMatching(/^assistant: /)]);
});

test("real session: an idle restart without a prompt gives the notice and one wake with the next background refresh", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map());
	const before = await startParent(relay, history, status.run);
	await before.send(worker(1));
	await before.stop();
	const from = history.getEntries().length;
	const { session, transcript } = await realSession(relay, history, status.run);
	await session.bindExtensions({ mode: "tui" });
	expect(transcript(from)).toEqual([]);
	await waitFor(() => transcript(from).length === 3, IDLE_POLL_MS + 3_000);
	await session.waitForIdle();
	expect(transcript(from)).toEqual([...NOTICE, "assistant: answer 1"]);
}, IDLE_POLL_MS + 6_000);

test.each(["print", "json"] as const)("real session: a one-shot %s run ends with the answer to its prompt and leaves the notice to the next start", async mode => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	const taskId = await before.send(worker(1));
	await before.stop();
	relay.onConnect = () => relay.childEvent(child(1));
	const from = history.getEntries().length;
	const { session, transcript } = await realSession(relay, history, status.run);
	await session.bindExtensions({ mode });
	await session.prompt("USER PROMPT");
	await session.waitForIdle();
	await Bun.sleep(20);
	expect(transcript(from)).toEqual(["user: USER PROMPT", "assistant: answer 1"]);
	expect(status.lookups).toEqual([]);
	await session.extensionRunner.emit({ type: "session_shutdown", reason: "quit" });
	relay.onConnect = undefined;

	const next = await startParent(relay, history, status.run);
	await waitFor(() => next.childEvents().length === 1);
	expect(next.notices()[0]!.details.lostTaskIds).toEqual([taskId]);
	expect(next.childEvents()[0]!.details.lostTaskIds).toEqual([taskId]);
	expect(next.wakes()).toHaveLength(2);
});

test("real session: a slow start of another extension does not lose the startup prompt", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	await before.send(worker(1));
	await before.stop();
	const from = history.getEntries().length;
	const saved = process.env.WOLFPACK_TASK_WORKER;
	process.env.WOLFPACK_TASK_WORKER = "1"; // One poll per second instead of one per five.
	try {
		const { session, transcript } = await realSession(relay, history, sessionStatus(new Map()).run, pi => { pi.on("session_start", () => Bun.sleep(ACTIVE_POLL_MS * 1.5)); });
		await session.bindExtensions({ mode: "tui" });
		await session.prompt("USER PROMPT");
		await waitFor(() => transcript(from).length === 5);
		expect(transcript(from)).toEqual(["user: USER PROMPT", "assistant: answer 1", ...NOTICE, "assistant: answer 2"]);
	} finally { if (saved === undefined) delete process.env.WOLFPACK_TASK_WORKER; else process.env.WOLFPACK_TASK_WORKER = saved; }
});

test("a host that never sends resources_discover gets the notice after the first run with a user prompt", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	await before.send(worker(1));
	await before.stop();
	const quiet = await startParent(relay, history, undefined, true, { discover: false });
	// A run that other mail started proves nothing about a prompt that is still to come.
	await quiet.refresh([{ role: "custom" }, { role: "assistant" }]);
	expect(quiet.sent).toEqual([]);
	await quiet.stop();
	const after = await startParent(relay, history, undefined, true, { discover: false });
	await after.refresh([{ role: "user" }, { role: "assistant" }]);
	expect(after.notices()).toHaveLength(1);
	expect(after.wakes()).toHaveLength(1);
});

test("a refresh that began during startup gives no notice, and each start waits for its own end of startup", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	await before.send(worker(1));
	await before.stop();
	const parent = await startParent(relay, history, undefined, true, { discover: false });
	let release!: () => void;
	relay.holdReceive = new Promise(resolve => { release = resolve; });
	const refreshing = parent.refresh();
	await Bun.sleep(5);
	await parent.discover();
	release();
	await refreshing;
	expect(parent.sent).toEqual([]);
	await parent.refresh();
	expect(parent.notices()).toHaveLength(1);
	await parent.send(worker(2));
	await parent.restart();
	await parent.refresh();
	expect(parent.notices()).toHaveLength(1);
	await parent.discover();
	await parent.refresh();
	expect(parent.notices()).toHaveLength(2);
});

test("without a reload, done stays passive, looks nothing up and adds no message", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const parent = await startParent(relay, history, status.run);
	await parent.send(worker(1));
	relay.childEvent(child(1));
	await parent.settle();
	expect(parent.sent).toEqual([]);
	expect(status.lookups).toEqual([]);
	expect(entries(history, "pi-tasks-child-events-record")).toHaveLength(1);
	expect(entries(history, "pi-tasks-child-events-record")[0]).not.toHaveProperty("lostTaskChecks");
	expect(JSON.stringify(entries(history, "pi-tasks-open"))).not.toContain(ASSIGNMENT);
	expect(history.buildSessionContext().messages).toEqual([]);
});

test("a task whose first delivery failed after admission is a lost open task", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	relay.sendError = "TARGET_NOT_REGISTERED";
	const before = await startParent(relay, history);
	const result = await before.call("agent_task_send", { to: worker(1), task: ASSIGNMENT });
	expect(result.details.error.code).toBe("TARGET_NOT_REGISTERED");
	await before.stop();
	const after = await startParent(relay, history);
	expect(after.notices()).toHaveLength(1);
	expect(after.notices()[0]!.content).toContain(result.details.taskId);
});

test("a send refused before admission leaves no record", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const parent = await startParent(relay, history);
	expect((await parent.call("agent_task_send", { to: relay.endpoint, task: ASSIGNMENT })).details.error.code).toBe("TASK_TARGET_SELF");
	expect(entries(history, "pi-tasks-open")).toEqual([]);
});

test("a send whose record cannot be written admits and delivers nothing", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const parent = await startParent(relay, history);
	history.appendCustomEntry = () => { throw new Error("history is not writable"); };
	expect((await parent.call("agent_task_send", { to: worker(1), task: ASSIGNMENT })).details.error.message).toBe("history is not writable");
	expect((await parent.call("agent_task_inbox", { all: true })).details.tasks).toEqual([]);
	expect(relay.sends).toEqual([]);
});

test("a reload during a send announces the admitted task", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	relay.hangSends = true;
	const before = await startParent(relay, history);
	const sending = before.send(worker(1));
	await waitFor(() => relay.sends.length === 1);
	await before.stop();
	await sending;
	relay.hangSends = false;
	const after = await startParent(relay, history);
	expect(after.notices()[0]!.details.lostTaskIds).toEqual([relay.sends[0]!.payload.taskId]);
	expect(relay.sends).toHaveLength(1);
});

test.each(["completed", "failed", "timed_out", "cancelled", "acknowledged", "relay_loss"] as const)("a task with a known outcome is not a lost open task: %s", async outcome => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	const taskId = await before.send(worker(1), outcome === "timed_out" ? { timeoutMs: 1 } : {});
	if (outcome === "completed" || outcome === "failed") relay.terminal(taskId, worker(1), `task.${outcome}`);
	if (outcome === "acknowledged") {
		// The tool result told the model the outcome; the busy session never presented the event.
		before.setIdle(false);
		relay.terminal(taskId, worker(1), "task.completed");
		await before.refresh();
		await before.call("agent_task_ack", { taskId });
	} else if (outcome === "cancelled") {
		// Reload while the cancellation is still on its way to the worker.
		before.setIdle(false);
		relay.hangSends = true;
		void before.call("agent_task_cancel", { taskId });
		await waitFor(() => relay.sends.length === 2);
	} else if (outcome === "relay_loss") {
		relay.reset();
		await before.refresh();
		await waitFor(() => before.sent.some(message => message.customType === "pi-tasks-relay-loss"));
	} else {
		await Bun.sleep(5);
		await before.refresh();
		expect(before.sent.some(message => message.details.event?.type === `task.${outcome}`)).toBe(true);
	}
	await before.stop();
	relay.hangSends = false;
	const after = await startParent(relay, history, status.run);
	relay.childEvent(child(1));
	await after.settle();
	expect(after.sent).toEqual([]);
	expect(status.lookups).toEqual([]);
});

test.each(["agent_task_wait", "agent_task_status", "agent_task_inbox"])("an outcome the model read with %s is known after a reload", async tool => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	const taskId = await before.send(worker(1));
	before.setIdle(false);
	relay.terminal(taskId, worker(1), "task.completed");
	await before.refresh();
	expect((await before.call(tool, tool === "agent_task_inbox" ? {} : { taskId })).content[0]!.text).toContain("completed");
	await before.stop();
	expect((await startParent(relay, history)).sent).toEqual([]);
});

test("a parent that finishes its own task does not lose it with a reload during delivery", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	const taskId = await before.send(worker(1));
	before.setIdle(false);
	relay.hangSends = true;
	void before.call("agent_task_done", { taskId, status: "completed", summary: "finished here" });
	await waitFor(() => relay.sends.length === 2);
	await before.stop();
	relay.hangSends = false;
	expect((await startParent(relay, history)).sent).toEqual([]);
});

test("an outcome that never reached the history is announced as unknown", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	const taskId = await before.send(worker(1));
	before.setIdle(false);
	relay.terminal(taskId, worker(1), "task.completed");
	await before.refresh();
	expect(before.sent).toEqual([]);
	await before.stop();
	const after = await startParent(relay, history);
	expect(after.notices()[0]!.details.lostTaskIds).toEqual([taskId]);
	expect(after.notices()[0]!.content).not.toContain("completed");
});

test("a copied history claims nothing in another wolfpack session, and the owner still gets its notice", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	await before.send(worker(1));
	await before.stop();
	process.env.WOLFPACK_SESSION_ID = uuid("2", 2);
	const other = await startParent(relay, history, status.run);
	relay.childEvent(child(1));
	await other.settle();
	expect(other.sent).toEqual([]);
	expect(status.lookups).toEqual([]);
	await other.stop();
	process.env.WOLFPACK_SESSION_ID = OWN_SESSION;
	expect((await startParent(relay, history, status.run)).notices()).toHaveLength(1);
});

test("a second process with the same identity claims nothing until it owns the endpoint", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	await before.send(worker(1));
	await before.stop();
	relay.connectError = "RELAY_AUTH_REQUIRED";
	const after = await startParent(relay, history);
	await after.refresh();
	expect(after.sent).toEqual([]);
	relay.connectError = undefined;
	await after.refresh();
	expect(after.notices()).toHaveLength(1);
});

test("without a wolfpack session ID nothing is recorded or claimed", async () => {
	delete process.env.WOLFPACK_SESSION_ID;
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	await before.send(worker(1));
	await before.stop();
	expect(entries(history, "pi-tasks-open")).toEqual([]);
	expect((await startParent(relay, history)).sent).toEqual([]);
});

test("older histories and malformed records cause no notice", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	history.appendCustomMessageEntry("pi-tasks-event", "old", true, { taskId: "old-task", eventId: "old-event" });
	history.appendCustomEntry("pi-tasks-child-events-record", { events: [{ childSessionId: child(1), event: "done", eventId: "x" }], dropped: 0 });
	const valid = { taskId: uuid("d", 1), sessionId: OWN_SESSION, origin: worker(8), target: worker(1), expiresAt: 1 };
	for (const data of [null, "text", [], {}, { ...valid, taskId: "a`\n## injected" }, { ...valid, target: "x" }, { ...valid, expiresAt: 1e300 }, { ...valid, sessionId: undefined }]) history.appendCustomEntry("pi-tasks-open", data);
	const parent = await startParent(relay, history);
	relay.childEvent(child(1));
	await parent.settle();
	expect(parent.sent).toEqual([]);
});

test("several lost tasks: one notice, and one wake per worker", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)], [child(2), worker(2)]]));
	const before = await startParent(relay, history, status.run);
	const first = await before.send(worker(1)), second = await before.send(worker(1)), third = await before.send(worker(2));
	await before.stop();
	const middle = await startParent(relay, history, status.run);
	expect(middle.notices()).toHaveLength(1);
	expect(middle.notices()[0]!.details.lostTaskIds).toEqual([first, second, third]);
	relay.childEvent(child(1));
	await middle.refresh();
	await waitFor(() => middle.childEvents().length === 1);
	expect(middle.childEvents()[0]!.content).toContain(first);
	expect(middle.childEvents()[0]!.content).toContain(second);
	expect(middle.childEvents()[0]!.content).not.toContain(third);
	// A task sent in this lifetime is lost by the next reload; the old ones are not announced again.
	const fourth = await middle.send(worker(1));
	await middle.stop();
	const after = await startParent(relay, history, status.run);
	expect(after.notices().map(notice => notice.details.lostTaskIds)).toEqual([[fourth]]);
	relay.childEvent(child(2));
	relay.childEvent(child(1));
	await after.refresh();
	await waitFor(() => after.childEvents().flatMap(message => message.details.lostTaskIds).length === 2);
	expect(after.childEvents().flatMap(message => message.details.lostTaskIds).sort()).toEqual([third, fourth].sort());
});

test("a new task to the same worker after the notice replaces the lost task, also after further reloads", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)], [child(2), worker(2)]]));
	const before = await startParent(relay, history, status.run);
	const lost = await before.send(worker(1)), other = await before.send(worker(2));
	await before.stop();

	const middle = await startParent(relay, history, status.run);
	expect(middle.notices()[0]!.details.lostTaskIds).toEqual([lost, other]);
	const recovery = await middle.send(worker(1));
	relay.childEvent(child(1));
	await middle.settle();
	expect(middle.childEvents()).toEqual([]);
	await middle.stop();

	// The recovery task is now lost itself: only it is announced, and only it is named by the signal.
	const after = await startParent(relay, history, status.run);
	expect(after.notices().map(notice => notice.details.lostTaskIds)).toEqual([[recovery]]);
	relay.childEvent(child(1));
	await after.refresh();
	await waitFor(() => after.childEvents().length === 1);
	expect(after.childEvents()[0]!.details.lostTaskIds).toEqual([recovery]);
	const second = await after.send(worker(1));
	relay.terminal(second, worker(1), "task.completed");
	await after.refresh();
	await after.stop();

	// The recovery completed: its worker is silent, and the untouched lost task still has its signal.
	const last = await startParent(relay, history, status.run);
	expect(last.sent).toEqual([]);
	relay.childEvent(child(1));
	await last.settle();
	expect(last.sent).toEqual([]);
	relay.childEvent(child(2));
	await last.refresh();
	await waitFor(() => last.childEvents().length === 1);
	expect(last.childEvents()[0]!.details.lostTaskIds).toEqual([other]);
});

test("a worker signal that waits for an idle session is dropped when the parent sends that worker a new task", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	await before.send(worker(1));
	await before.stop();
	const after = await startParent(relay, history, status.run);
	after.setIdle(false);
	relay.childEvent(child(1));
	await after.settle();
	expect(status.lookups).toHaveLength(1);
	await after.send(worker(1));
	after.setIdle(true);
	await after.refresh();
	expect(after.childEvents()).toEqual([]);
});

test("a done event dropped by a replacement does not use up the signal of the new task after a reload", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	await before.send(worker(1));
	await before.stop();
	const busy = await startParent(relay, history, status.run);
	busy.setIdle(false);
	relay.childEvent(child(1));
	await busy.settle();
	expect(status.lookups).toHaveLength(1);
	const next = await busy.send(worker(1));
	await busy.stop();

	const after = await startParent(relay, history, status.run);
	await after.settle();
	expect(after.sent.map(message => message.customType)).toEqual(NOTICE);
	expect(after.notices()[0]!.details.lostTaskIds).toEqual([next]);
	expect(status.lookups).toHaveLength(1); // The dropped event is settled and not looked up again.
	relay.childEvent(child(1));
	await after.refresh();
	await waitFor(() => after.childEvents().length === 1);
	expect(after.childEvents()[0]!.details.lostTaskIds).toEqual([next]);
});

test.each(["one-shot run", "interrupted lookup"])("an unchecked done event does not match a task that was sent after it: %s", async path => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const hanging: CommandRunner = (_argv, options) => new Promise((_, reject) => { options.signal!.addEventListener("abort", () => { reject(new Error("aborted")); }); });
	const before = await startParent(relay, history, status.run);
	await before.send(worker(1));
	const other = await before.send(worker(2));
	await before.stop();
	await (await startParent(relay, history, status.run)).stop(); // Shows the notice.
	const middle = path === "one-shot run" ? await startParent(relay, history, status.run, true, { mode: "print" }) : await startParent(relay, history, hanging);
	relay.childEvent(child(1));
	await middle.refresh();
	const next = await middle.send(worker(1));
	await middle.stop();
	expect(entries(history, "pi-tasks-child-events-record").at(-1).lostTaskChecks).toHaveLength(1);

	const after = await startParent(relay, history, status.run);
	await after.settle();
	expect(after.sent.map(message => message.customType)).toEqual(NOTICE);
	expect(after.notices()[0]!.details.lostTaskIds).toEqual([next]);
	expect(status.lookups).toHaveLength(1);
	// The old event is settled for good, and the task's own done still has its signal.
	await after.stop();
	const last = await startParent(relay, history, status.run);
	await last.settle();
	expect(last.sent).toEqual([]);
	expect(status.lookups).toHaveLength(1);
	relay.childEvent(child(1));
	await last.refresh();
	await waitFor(() => last.childEvents().length === 1);
	expect(last.childEvents()[0]!.details.lostTaskIds).toEqual([next]);
	expect(last.childEvents()[0]!.details.lostTaskIds).not.toContain(other);
});

test("an unchecked old done event does not block the new task's done in the same lifetime", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	await before.send(worker(1));
	await before.send(worker(2));
	await before.stop();
	await (await startParent(relay, history, status.run)).stop();
	const oneShot = await startParent(relay, history, status.run, true, { mode: "print" });
	relay.childEvent(child(1));
	await oneShot.refresh();
	const next = await oneShot.send(worker(1));
	await oneShot.stop();
	relay.onConnect = () => relay.childEvent(child(1));
	const after = await startParent(relay, history, status.run);
	await after.settle();
	await waitFor(() => after.childEvents().length === 1);
	await after.settle();
	expect(after.childEvents().map(message => message.details.lostTaskIds)).toEqual([[next]]);
});

test("an unchecked done event still matches a lost task that was sent before it, once", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	const lost = await before.send(worker(1));
	await before.stop();
	const oneShot = await startParent(relay, history, status.run, true, { mode: "print" });
	relay.childEvent(child(1));
	await oneShot.refresh();
	await oneShot.send(worker(2));
	await oneShot.stop();
	relay.onConnect = () => relay.childEvent(child(1));
	const after = await startParent(relay, history, status.run);
	await waitFor(() => after.childEvents().length === 1);
	await after.settle();
	expect(after.childEvents().map(message => message.details.lostTaskIds)).toEqual([[lost]]);
});

test("a child that cannot be identified causes one extra wake, also with an unchecked older done event", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	await before.send(worker(1));
	await before.stop();
	const oneShot = await startParent(relay, history, undefined, true, { mode: "print" });
	relay.childEvent(child(7));
	await oneShot.refresh();
	await oneShot.stop();
	relay.onConnect = () => relay.childEvent(child(7));
	const after = await startParent(relay, history);
	await waitFor(() => after.childEvents().length === 1);
	await after.settle();
	expect(after.childEvents().flatMap(message => message.details.childEvents)).toHaveLength(1);
});

test.each(["PAYLOAD_TOO_LARGE", "TARGET_NOT_REGISTERED"])("a send that fails after admission does not replace the lost task: %s", async code => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	const lost = await before.send(worker(1));
	await before.stop();
	const after = await startParent(relay, history, status.run);
	relay.sendError = code;
	expect((await after.call("agent_task_send", { to: worker(1), task: ASSIGNMENT })).details.error.code).toBe(code);
	relay.childEvent(child(1));
	await after.refresh();
	await waitFor(() => after.childEvents().length === 1);
	expect(after.childEvents()[0]!.details.lostTaskIds).toEqual([lost]);
});

test.each([true, false])("a new task sent before the notice does not remove the lost task from it (same lifetime: %s)", async sameLifetime => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	const lost = await before.send(worker(1));
	await before.stop();
	const busy = await startParent(relay, history, undefined, false);
	const next = await busy.send(worker(1));
	if (sameLifetime) {
		busy.setIdle(true);
		await busy.refresh();
		expect(busy.notices()[0]!.details.lostTaskIds).toEqual([lost]);
		return;
	}
	await busy.stop();
	expect((await startParent(relay, history)).notices()[0]!.details.lostTaskIds).toEqual([lost, next]);
});

test("a done event that arrives while the session is busy survives another reload and follows the notice", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	const taskId = await before.send(worker(1));
	await before.stop();
	const busy = await startParent(relay, history, status.run, false);
	relay.childEvent(child(1));
	await busy.settle();
	expect(busy.sent).toEqual([]);
	await busy.stop();
	const after = await startParent(relay, history, status.run);
	await waitFor(() => after.childEvents().length === 1);
	expect(after.sent.map(message => message.customType)).toEqual(["pi-tasks-lost", "pi-tasks-lost-wake", "pi-tasks-child-events", "pi-tasks-child-events-wake"]);
	expect(after.childEvents()[0]!.details.lostTaskIds).toEqual([taskId]);
	await after.stop();
	const last = await startParent(relay, history, status.run);
	await last.settle();
	expect(last.sent).toEqual([]);
});

test("a done event matched before a busy session can show the notice does not remove its task from the notice", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	const taskId = await before.send(worker(1));
	await before.stop();
	const after = await startParent(relay, history, status.run, false);
	relay.childEvent(child(1));
	await after.settle();
	expect(status.lookups).toHaveLength(1);
	expect(after.sent).toEqual([]);
	after.setIdle(true);
	await after.refresh();
	expect(after.sent.map(message => message.customType)).toEqual(["pi-tasks-lost", "pi-tasks-lost-wake", "pi-tasks-child-events", "pi-tasks-child-events-wake"]);
	expect(after.notices()[0]!.details).toEqual({ lostTaskIds: [taskId], later: 0 });
	expect(after.childEvents()[0]!.details.lostTaskIds).toEqual([taskId]);
});

test("a flood of done events from other children does not hide the lost task's worker", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)], [child(9), worker(9)]]));
	const before = await startParent(relay, history, status.run);
	await before.send(worker(1));
	await before.stop();
	const after = await startParent(relay, history, status.run);
	relay.childEvent(child(1));
	for (let i = 0; i < 60; i++) relay.childEvent(child(9));
	await after.settle();
	await waitFor(() => after.childEvents().length === 1);
	expect(after.childEvents()[0]!.content).toContain(child(1));
});

test("done of an unrelated child stays passive and is looked up once, also after another reload", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(9), worker(9)]]));
	const before = await startParent(relay, history, status.run);
	await before.send(worker(1));
	await before.stop();
	const after = await startParent(relay, history, status.run);
	for (let round = 0; round < 3; round++) { relay.childEvent(child(9)); await after.settle(); }
	for (const event of [{ event: "blocked" }, { event: "exited", reason: "killed" }]) relay.childEvent(child(1), event);
	await after.settle();
	expect(after.childEvents()).toEqual([]);
	expect(after.wakes()).toHaveLength(1);
	expect(status.lookups).toEqual([child(9)]);
	await after.stop();
	const again = await startParent(relay, history, status.run);
	await again.settle();
	expect(again.sent).toEqual([]);
	expect(status.lookups).toEqual([child(9)]);
});

test("a child that cannot be matched causes one extra wake and does not use up the lost task", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const status = sessionStatus(new Map([[child(1), worker(1)]]));
	const before = await startParent(relay, history, status.run);
	const taskId = await before.send(worker(1));
	await before.stop();
	const after = await startParent(relay, history, status.run);
	for (let round = 0; round < 3; round++) { relay.childEvent(child(7)); await after.settle(); }
	expect(after.childEvents()).toHaveLength(1);
	expect(after.childEvents()[0]!.content).toContain("could not be matched");
	expect(after.childEvents()[0]!.details.lostTaskIds).toEqual([]);
	relay.childEvent(child(1));
	await after.refresh();
	await waitFor(() => after.childEvents().length === 2);
	expect(after.childEvents()[1]!.details.lostTaskIds).toEqual([taskId]);
	await after.stop();
	const again = await startParent(relay, history, status.run);
	await again.settle();
	expect(again.sent).toEqual([]);
});

test("a slow session lookup holds no refresh and is aborted by shutdown", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	const before = await startParent(relay, history);
	const taskId = await before.send(worker(1));
	await before.stop();
	let aborted = false, started = false;
	const after = await startParent(relay, history, (_argv, options) => new Promise((_, reject) => {
		started = true;
		options.signal!.addEventListener("abort", () => { aborted = true; reject(new Error("aborted")); });
	}));
	relay.childEvent(child(1));
	await after.refresh();
	expect(started).toBe(true);
	relay.childEvent(child(1), { event: "error" });
	await after.refresh();
	expect(after.childEvents()).toHaveLength(1);
	await after.stop();
	expect(aborted).toBe(true);
	const last = await startParent(relay, history, sessionStatus(new Map([[child(1), worker(1)]])).run);
	await waitFor(() => last.childEvents().length === 1);
	expect(last.childEvents()[0]!.details.lostTaskIds).toEqual([taskId]);
});

test("many lost tasks in a long history: bounded notices announce each task once, and history is read only at start", async () => {
	const relay = createRelay(), history = SessionManager.inMemory();
	for (let i = 0; i < 20_000; i++) history.appendCustomEntry("noise", { i });
	for (let i = 1; i <= 45; i++) history.appendCustomEntry("pi-tasks-open", { taskId: uuid("d", i), sessionId: OWN_SESSION, origin: worker(99), target: worker(i), expiresAt: 1_800_000_000_000 });
	const announced: string[] = [];
	for (const count of [20, 20, 5]) {
		const parent = await startParent(relay, history);
		expect(parent.wakes()).toHaveLength(1);
		const [notice] = parent.notices();
		expect(notice!.details.lostTaskIds).toHaveLength(count);
		expect(notice!.content.length).toBeLessThan(6_000);
		announced.push(...notice!.details.lostTaskIds);
		await parent.stop();
	}
	expect(new Set(announced).size).toBe(45);
	const last = await startParent(relay, history);
	expect(last.sent).toEqual([]);
	let reads = 0;
	const getEntries = history.getEntries.bind(history);
	history.getEntries = () => { reads++; return getEntries(); };
	await last.settle();
	expect(reads).toBe(0);
});

test("a host without durable history records and announces nothing", async () => {
	const relay = createRelay(), recorded: string[] = [];
	const runtime = createAgentTaskRuntime({
		sessionId: OWN_SESSION, sendMessage() { undefined; }, appendEntry(customType) { recorded.push(customType); },
	}, undefined, signal => createConfiguredTaskCore({ sessionName: "parent", baseUrl: "http://127.0.0.1:1", fetch: relay.fetch }, signal));
	const context = { isIdle: () => true, hasPendingMessages: () => false, sessionManager: { getEntries: () => [] },
		ui: { setStatus() { undefined; }, notify() { undefined; }, theme: { fg: (_color: string, text: string) => text } } };
	await runtime.lifecycle.session_start({}, context);
	await runtime.tools.find(tool => tool.name === "agent_task_send")!.execute("call", { to: worker(1), task: ASSIGNMENT } as never, undefined, undefined, context);
	await runtime.lifecycle.session_shutdown();
	expect(recorded).toEqual([]);
});

test("claude: a restarted server announces nothing and done stays passive", async () => {
	const relay = createRelay(), status = sessionStatus(new Map([[child(1), worker(1)]]));
	const start = async () => {
		const harness = startHarness({ env: wolfpackEnv(), runCommand: status.run, createCore: (signal, rebind) => createConfiguredTaskCore({ sessionName: "claude-worker", baseUrl: "http://127.0.0.1:1", fetch: relay.fetch, rebind }, signal) });
		cleanups.push(() => harness.server.shutdown());
		await harness.initialize();
		await harness.notify("notifications/initialized");
		await harness.hook({ event: "stop" });
		return harness;
	};
	const before = await start();
	expect((await before.callTool("agent_task_send", { to: worker(1), task: ASSIGNMENT })).isError).toBeUndefined();
	await before.server.shutdown();
	const after = await start();
	relay.childEvent(child(1));
	await after.hook({ event: "stop" });
	await waitFor(() => relay.items.length === 0);
	expect((await after.callTool("agent_task_inbox")).content.map(part => part.text)).toEqual(["## task inbox\n- empty"]);
	expect(status.lookups).toEqual([]);
});
