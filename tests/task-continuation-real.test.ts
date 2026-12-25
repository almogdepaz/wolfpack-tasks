import { expect, test } from "bun:test";
import { fork, spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, mkdirSync, existsSync, readFileSync, writeFileSync, appendFileSync } from "node:fs";
import { join } from "node:path";
import { createAgentTaskRuntime } from "../src/agent-task-runtime";
import { createTaskCore } from "../src/task-core";
import { createTaskStore } from "../src/task-store";
import { createInMemoryTaskRelay } from "../src/in-memory-task-relay";

const checkout = process.env.PI_TASKS_CONTINUATION_CORE;
async function until(predicate: () => boolean | Promise<boolean>) {
	const end = Date.now() + 15000;
	while (!(await predicate())) {
		if (Date.now() > end) throw new Error("fixture timeout");
		await Bun.sleep(30);
	}
}
test.skipIf(!checkout)(
	"real core: plugin bind/report and consume across server restart",
	async () => {
		const root = mkdtempSync("/tmp/plugin-continuation-"),
			state = join(root, "state");
		mkdirSync(state);
		const socket = join(root, "broker.sock");
		const env = {
			...process.env,
			WOLFPACK_DIR: state,
			WOLFPACK_PORT: "0",
			WOLFPACK_TEST: "1",
			WOLFPACK_BROKER_SOCKET: socket,
			WOLFPACK_JWT_SECRET: "",
			WOLFPACK_TASK_RELAY_STORAGE: "memory",
		};
		writeFileSync(join(state, "config.json"), JSON.stringify({ devDir: state, port: 0 }));
		const broker = spawn(join(checkout!, "broker/target/release/wolfpack-broker"), [], { env, stdio: ["ignore", "pipe", "pipe"] });
		let server: ChildProcess | undefined,
			port = 0,
			seq = 0;
		const pending = new Map<number, (value: any) => void>();
		const rpc = (command: string, fields: Record<string, unknown> = {}) =>
			new Promise<any>((resolve, reject) => {
				const id = ++seq;
				const timer = setTimeout(() => reject(new Error(`RPC timeout ${command}`)), 15000);
				pending.set(id, (value) => {
					clearTimeout(timer);
					value.error ? reject(new Error(value.error)) : resolve(value.value);
				});
				server!.send({ id, command, ...fields });
			});
		const stop = async (child: ChildProcess) => {
			if (child.exitCode !== null || child.signalCode !== null) return;
			child.kill("SIGTERM");
			await until(() => child.exitCode !== null || child.signalCode !== null);
		};
		async function start() {
			port = 0;
			server = fork(join(checkout!, "tests/integration/fixtures/continuation-server.ts"), [], {
				execPath: process.execPath,
				env,
				stdio: ["ignore", "pipe", "pipe", "ipc"],
			});
			server.stdout!.on("data", (d) => appendFileSync(join(root, "server.log"), d));
			server.stderr!.on("data", (d) => appendFileSync(join(root, "server.log"), d));
			server.on("message", (m: any) => {
				if (m.ready) port = m.port;
				else {
					pending.get(m.id)?.(m);
					pending.delete(m.id);
				}
			});
			await until(() => port !== 0);
			expect(port).not.toBe(18790);
		}
		let owner: string | undefined;
		try {
			await until(() => existsSync(socket));
			await start();
			writeFileSync(join(state, "owner.control"), JSON.stringify({ state: "working" }));
			owner = (await rpc("create", { name: "owner" })).wolfpackSessionId;
			await until(() => existsSync(join(state, "owner.ready")));
			await rpc("table");
			const response = await fetch(`http://127.0.0.1:${port}/api/continuations/v1/create`, {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify({ callerSession: owner, opId: crypto.randomUUID(), goal: "plugin acceptance", items: [{ id: "review" }] }),
			});
			const created = (await response.json()) as any;
			expect(response.status).toBe(200);
			const relay = createInMemoryTaskRelay("memory");
			const core = createTaskCore({ endpoint: { relay: "memory", id: "parent" }, relay, store: createTaskStore() });
			const child = createTaskCore({ endpoint: { relay: "memory", id: "child" }, relay, store: createTaskStore() });
			await core.connect();
			await child.connect();
			const options = { callerSession: owner, baseUrl: `http://127.0.0.1:${port}` };
			const entries: unknown[] = [];
			let pluginWakes = 0,
				idle = false;
			const runtime = createAgentTaskRuntime(
				{
					sendMessage(message, delivery) {
						entries.push({ type: "custom_message", ...message });
						if (delivery.triggerTurn) pluginWakes++;
					},
					appendEntry(customType, data) {
						entries.push({ type: "custom", customType, data });
					},
				},
				core,
				undefined,
				options,
			);
			const invoke = async (name: string, params: any) =>
				(await runtime.tools.find((t) => t.name === name)!.execute("call", params, undefined, undefined, {} as any)).details as any;
			const sent = await invoke("agent_task_send", {
				to: child.endpoint,
				task: "review",
				continuation: { id: created.record.id, item: "review" },
			});
			expect(sent.continuation).toEqual({ bound: true });
			await child.receive();
			await child.submitIntent({ taskId: sent.taskId, type: "task.completed", payload: { summary: "reviewed" } });
			await core.receive();
			// Lifecycle refresh reports after the plugin's presentation path.
			const context = {
				isIdle: () => idle,
				hasPendingMessages: () => false,
				sessionManager: { getEntries: () => entries },
				ui: { setStatus() {}, notify() {}, theme: { fg: (_c: string, t: string) => t } },
			};
			await runtime.lifecycle.session_start({}, context);
			const get = async () =>
				(await (await fetch(`http://127.0.0.1:${port}/api/continuations/v1/get?id=${created.record.id}`)).json()) as any;
			await until(async () => (await get()).record.items[0].outcome?.status === "completed");
			expect((await get()).record.items[0].outcome.status).toBe("completed");
			await rpc("advance", { ms: 600_000 });
			expect(pluginWakes).toBe(0);
			writeFileSync(join(state, "owner.control"), JSON.stringify({ state: "idle" }));
			await Bun.sleep(400);
			await rpc("table");
			await rpc("advance", { ms: 61_000 });
			await until(
				() => existsSync(join(state, "owner.notes")) && readFileSync(join(state, "owner.notes"), "utf8").includes("continuation"),
			);
			idle = true;
			await runtime.lifecycle.agent_settled({}, context);
			await runtime.lifecycle.agent_settled({}, context);
			expect(pluginWakes).toBe(1);
			expect(
				readFileSync(join(state, "owner.notes"), "utf8")
					.split("\n")
					.filter((line) => line.includes("continuation")),
			).toHaveLength(1);
			await stop(server!);
			await start();
			options.baseUrl = `http://127.0.0.1:${port}`;
			const ack = await invoke("agent_task_ack", { taskId: sent.taskId });
			expect(ack.continuation.consumed).toBe(true);
			expect((await get()).record.items[0].consumed.status).toBe("completed");
			await runtime.lifecycle.session_shutdown({}, context);
		} finally {
			if (server?.connected && owner) await rpc("kill", { name: owner });
			if (server) await stop(server);
			await stop(broker);
			console.log(`continuation fixture evidence: ${root}`);
		}
	},
	60000,
);
