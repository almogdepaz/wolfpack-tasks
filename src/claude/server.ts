import { createInterface } from "node:readline";

import { createClaudeTaskServer } from "./mcp-server";
import { runCommand } from "../wolfpack-command";

// Stdout carries only JSON-RPC. Route stray console output from any bundled code to stderr.
console.log = console.info = console.debug = (...values: unknown[]) => console.error(...values);

const server = createClaudeTaskServer({
	env: process.env,
	send: (message) => { process.stdout.write(`${JSON.stringify(message)}\n`); },
	runCommand,
	log: (message) => { process.stderr.write(`${message}\n`); },
});

let stopping: Promise<void> | undefined;
const stop = (): Promise<void> => {
	stopping ??= server.shutdown().catch(() => undefined).finally(() => process.exit(0));
	return stopping;
};

// Requests run concurrently: a long agent_task_wait must not block pings, cancellations or other tools.
createInterface({ input: process.stdin, crlfDelay: Number.POSITIVE_INFINITY })
	.on("line", (line) => { void server.handleLine(line); })
	.on("close", () => { void stop(); });
for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) process.on(signal, () => { void stop(); });
