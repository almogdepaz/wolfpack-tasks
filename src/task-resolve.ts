import { TASK_ERRORS } from "./task-errors";
import { TaskProtocolError, type TaskEndpoint } from "./task-protocol";
import { uuid, VOLATILE_PROFILE } from "./volatile-task-session";
import type { CommandRunner } from "./wolfpack-command";
import { PEER, WOLFPACK_TASK_RELAY_ID } from "./wolfpack-endpoint-view";

export interface SessionLookupHost {
	readonly sessionId?: string;
	readonly sessionName?: string;
	readonly runCommand?: CommandRunner;
}

// Remote status includes a bounded peer qualification round, not just the first status GET.
const STATUS_TIMEOUT_MS = 20_000;
const STATUS_MAX_BYTES = 64 * 1024;

function fail(code: string): never {
	const { message, retryable } = TASK_ERRORS[code]!;
	throw new TaskProtocolError(code, `${code}: ${message}`, { retryable });
}

function record(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Return only the locally routable address. A remote registration itself is in the peer's namespace. */
function checkedEndpoint(status: Record<string, unknown>, machine?: string): TaskEndpoint {
	const endpoint = status.taskEndpoint;
	const registration = machine ? status.remoteTaskTransport : status.taskTransport;
	if (endpoint === undefined && registration === undefined) fail("TARGET_NOT_REGISTERED");
	if (!record(endpoint) || !uuid(endpoint.id) || typeof endpoint.relay !== "string"
		|| !record(registration) || registration.profile !== VOLATILE_PROFILE || !uuid(registration.epoch)
		|| typeof registration.leaseExpiresAt !== "string" || !(Date.parse(registration.leaseExpiresAt) > Date.now())
		|| !record(registration.endpoint) || registration.endpoint.relay !== WOLFPACK_TASK_RELAY_ID || registration.endpoint.id !== endpoint.id) {
		fail("TASK_ENDPOINT_STALE");
	}
	if (machine) {
		const route = status.taskRouting;
		if (!PEER.test(endpoint.relay) || !record(route) || route.profile !== VOLATILE_PROFILE || !uuid(route.sourceEpoch)
			|| !record(status.machine) || typeof status.machine.origin !== "string" || route.destinationOrigin !== status.machine.origin
			|| (machine.includes(".") ? status.machine.origin !== `https://${machine}` : !status.machine.origin.startsWith(`https://${machine}.`))) {
			fail("TASK_ENDPOINT_STALE");
		}
	} else if (endpoint.relay !== WOLFPACK_TASK_RELAY_ID || status.machine !== undefined) fail("TASK_ENDPOINT_STALE");
	return { relay: endpoint.relay, id: endpoint.id };
}

export async function resolveTaskEndpoint(host: SessionLookupHost, { session, machine }: { session: string; machine?: string }, signal?: AbortSignal) {
	// An argv entry must not become a CLI option. The CLI owns Tailnet selection and peer qualification.
	if (typeof session !== "string" || !/^(?!-)[A-Za-z0-9_-]{1,100}$/.test(session)
		|| (machine !== undefined && (typeof machine !== "string" || !/^[a-z0-9][a-z0-9.-]{0,252}$/.test(machine)))) fail("INVALID_REQUEST");
	if (!host.runCommand) fail("SESSION_LOOKUP_FAILED");
	const argv = ["wolfpack", ...(machine ? ["--machine", machine] : []), "session", "status", session, "--json"];
	let status: unknown, exitCode: number;
	try {
		const result = await host.runCommand(argv, { timeoutMs: STATUS_TIMEOUT_MS, maxBuffer: STATUS_MAX_BYTES, signal });
		exitCode = result.exitCode;
		status = JSON.parse(result.stdout);
	} catch {
		fail(signal?.aborted ? "ABORTED" : "SESSION_LOOKUP_FAILED");
	}
	if (!record(status)) fail("SESSION_LOOKUP_FAILED");
	if (status.ok === false && record(status.error)) {
		const code = status.error.code;
		if (code === "SESSION_NOT_FOUND" || code === "AMBIGUOUS_SELECTOR" || code === "SESSION_DEAD") fail(code);
	}
	if (status.taskEndpointError !== undefined) fail("TASK_ENDPOINT_STALE");
	if (exitCode !== 0 || status.ok !== true || status.taskRelay !== undefined || !record(status.terminal)) fail("SESSION_LOOKUP_FAILED");
	if (status.terminal.status === "dead") fail("SESSION_DEAD");
	if (status.state !== "active" || status.terminal.exists !== true || status.terminal.alive !== true || status.terminal.status !== "ready"
		|| status.selector !== session || !uuid(status.sessionId) || typeof status.session !== "string"
		|| (uuid(session) ? status.sessionId !== session : status.session !== session)) fail("TASK_ENDPOINT_STALE");
	if (status.sessionId === host.sessionId || (!machine && status.session === host.sessionName)) fail("TASK_TARGET_SELF");
	return { sessionId: status.sessionId, taskEndpoint: checkedEndpoint(status, machine) };
}
