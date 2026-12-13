import { expect, test } from "bun:test";
import { chmodSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { runCommand } from "../src/wolfpack-command";
import { registerAgentTaskTools } from "../src/extension";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { WOLFPACK_TASK_RELAY_ID as relay } from "../src/wolfpack-endpoint-view";
import { SESSION_ID, startHarness, wolfpackEnv } from "./claude-harness";

const sessionId = crypto.randomUUID();
const taskEndpoint = { relay, id: crypto.randomUUID() };
const transport = (endpoint = taskEndpoint) => ({ profile: "volatile-v1", epoch: crypto.randomUUID(), endpoint, leaseExpiresAt: new Date(Date.now() + 60_000).toISOString() });
const status = () => ({ ok: true, selector: "review", session: "review", sessionId, state: "active", terminal: { exists: true, alive: true, status: "ready" }, taskEndpoint, taskTransport: transport() });
const origin = "https://peer.tail123.ts.net";
const alias = { relay: `${relay}:peer:${crypto.randomUUID()}`, id: taskEndpoint.id };

async function resolve(response: unknown, args: { session: string; machine?: string } = { session: "review" }, exitCode = 0) {
	const calls: (readonly string[])[] = [];
	const core = createTaskCore({ endpoint: { relay: "memory", id: "sender" }, relay: createInMemoryTaskRelay("memory"), store: createTaskStore() });
	const harness = startHarness({ env: wolfpackEnv(), core, async runCommand(argv) {
		calls.push(argv);
		return { stdout: JSON.stringify(response), stderr: "", exitCode };
	} });
	try {
		await harness.initialize();
		const result = await harness.callTool("agent_task_resolve", args);
		return { calls, result };
	} finally { await harness.server.shutdown(); }
}

test("Pi resolves once by name and sends the pinned endpoint without another CLI lookup", async () => {
	const dir = mkdtempSync(join(tmpdir(), "resolve-"));
	const path = process.env.PATH;
	const calls = join(dir, "calls");
	try {
		const cli = join(dir, "wolfpack");
		await Bun.write(cli, `#!${process.execPath}\nimport { appendFileSync } from 'node:fs'; appendFileSync(${JSON.stringify(calls)}, JSON.stringify(process.argv.slice(2))); console.log(${JSON.stringify(JSON.stringify(status()))});`);
		chmodSync(cli, 0o700);
		process.env.PATH = `${dir}:${path}`;
		const tools: Record<string, { execute(id: string, args: unknown): Promise<{ details: unknown }> }> = {};
		const targets: unknown[] = [];
		const core = createTaskCore({ endpoint: { relay: "memory", id: "sender" }, relay: createInMemoryTaskRelay("memory"), store: createTaskStore() });
		registerAgentTaskTools({ on() {}, registerTool(tool: typeof tools[string] & { name: string }) { tools[tool.name] = tool; } } as unknown as ExtensionAPI,
			{ ...core, async createTask(input) { targets.push(input.target); return { taskId: "pinned" }; } });
		const resolved = await tools.agent_task_resolve!.execute("lookup", { session: "review" });
		expect(resolved.details).toEqual({ sessionId, taskEndpoint });
		await tools.agent_task_send!.execute("send", { to: (resolved.details as { taskEndpoint: typeof taskEndpoint }).taskEndpoint, task: "review" });
		expect(targets).toEqual([taskEndpoint]);
		expect(JSON.parse(await Bun.file(calls).text())).toEqual(["session", "status", "review", "--json"]);
	} finally {
		process.env.PATH = path;
		rmSync(dir, { recursive: true, force: true });
	}
});

test("the argv runner bounds both command time and output", async () => {
	await expect(runCommand([process.execPath, "-e", "setTimeout(() => {}, 5000)"], { timeoutMs: 50 })).rejects.toThrow();
	await expect(runCommand([process.execPath, "-e", "console.log('x'.repeat(65537))"], { timeoutMs: 2000, maxBuffer: 65536 })).rejects.toThrow();
});

test("a nonzero status exit cannot supply a usable endpoint", async () => {
	const { result } = await resolve(status(), undefined, 1);
	expect(result.structuredContent).toMatchObject({ error: { code: "SESSION_LOOKUP_FAILED" } });
});

test("Claude resolves by UUID and returns only the session and endpoint", async () => {
	const { calls, result } = await resolve({ ...status(), selector: sessionId }, { session: sessionId });
	expect(calls).toEqual([["wolfpack", "session", "status", sessionId, "--json"]]);
	expect(result.structuredContent).toEqual({ sessionId, taskEndpoint });
	expect(result.content[0]?.text).toContain(taskEndpoint.id);
});

test.each(["SESSION_NOT_FOUND", "AMBIGUOUS_SELECTOR", "SESSION_DEAD"])("preserves structured CLI failure %s on nonzero exit", async code => {
	const { result } = await resolve({ ok: false, error: { code } }, undefined, 1);
	expect(result.isError).toBe(true);
	expect(result.structuredContent).toMatchObject({ error: { code } });
});

test.each([
	["exited", { terminal: { exists: true, alive: false, status: "dead" } }, "SESSION_DEAD"],
	["unregistered", { taskEndpoint: undefined, taskTransport: undefined }, "TARGET_NOT_REGISTERED"],
	["expired", { taskTransport: { ...transport(), leaseExpiresAt: new Date(0).toISOString() } }, "TASK_ENDPOINT_STALE"],
	["changed registration", { taskTransport: transport({ relay, id: crypto.randomUUID() }) }, "TASK_ENDPOINT_STALE"],
	["wrong session", { session: "replacement" }, "TASK_ENDPOINT_STALE"],
	["self", { sessionId: SESSION_ID }, "TASK_TARGET_SELF"],
	["relay unavailable", { taskRelay: { status: "unavailable" } }, "SESSION_LOOKUP_FAILED"],
] as const)("rejects %s", async (_reason, fields, code) => {
	const { result } = await resolve({ ...status(), ...fields });
	expect(result.structuredContent).toMatchObject({ error: { code } });
});

test("a UUID selector cannot become a name for a replacement session", async () => {
	const { result } = await resolve({ ...status(), selector: sessionId, session: sessionId, sessionId: crypto.randomUUID() }, { session: sessionId });
	expect(result.structuredContent).toMatchObject({ error: { code: "TASK_ENDPOINT_STALE" } });
});

test("rejects option-like selectors before invoking wolfpack", async () => {
	for (const args of [{ session: "--help" }, { session: "review", machine: "--version" }]) {
		const { calls, result } = await resolve(status(), args);
		expect(calls).toHaveLength(0);
		expect(result.isError).toBe(true);
	}
});

const remoteArgs = { session: "review", machine: "peer" };
test("never treats a peer-local endpoint or qualification failure as routable", async () => {
	for (const response of [status(), { ...status(), taskEndpoint: undefined, remoteTaskEndpoint: taskEndpoint, taskEndpointError: { code: "REMOTE_TASK_ENDPOINT_UNAVAILABLE" } }]) {
		const { result } = await resolve(response, remoteArgs, response.taskEndpoint ? 0 : 6);
		expect(result.structuredContent).toMatchObject({ error: { code: "TASK_ENDPOINT_STALE" } });
	}
});

test("--machine returns the qualified peer route, not the peer's local relay", async () => {
	const remote = status();
	const local = transport({ relay, id: crypto.randomUUID() });
	const { calls, result } = await resolve({ ...remote, taskTransport: undefined, remoteTaskTransport: remote.taskTransport, taskEndpoint: alias,
		machine: { origin }, taskRouting: { profile: "volatile-v1", sourceEpoch: local.epoch, destinationOrigin: origin } }, remoteArgs);
	expect(calls).toEqual([["wolfpack", "--machine", "peer", "session", "status", "review", "--json"]]);
	expect(result.structuredContent).toEqual({ sessionId, taskEndpoint: alias });
});

const wolfpack = process.env.PI_TASKS_WOLFPACK_SOURCE;
test.skipIf(!wolfpack)("accepts the real Wolfpack CLI peer projection with verified local and remote registrations", async () => {
	const { qualifyRemoteTaskEndpoint } = await import(join(wolfpack!, "src/cli/task-endpoint.ts"));
	const remote = status();
	const local = transport({ relay, id: crypto.randomUUID() });
	const projected = await qualifyRemoteTaskEndpoint(remote, { origin, localBase: "http://127.0.0.1:1", callerSession: "sender", headers: new Headers(),
		fetch: async (url: string, init: RequestInit) => Response.json(url.startsWith(origin) ? remote : init.method === "POST"
			? { ok: true, profile: local.profile, epoch: local.epoch, value: { kind: "resolved", endpoint: alias } }
			: { taskTransport: local, taskEndpoint: local.endpoint }) });
	const { result } = await resolve({ ...projected, machine: { origin } }, remoteArgs);
	expect(result.structuredContent).toEqual({ sessionId, taskEndpoint: alias });
});
