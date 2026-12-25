import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";
import { hasOriginAcknowledgement, type TaskCore } from "./task-core";
import { wolfpackLocalHeaders } from "./wolfpack-local-auth";

export interface ContinuationOptions {
	fetch?: typeof fetch;
	baseUrl?: string;
	callerSession?: string;
}
interface Binding {
	id: string;
	item: string;
	bound: boolean;
	reported?: boolean;
	artifact?: { resultRef: string; digest: string };
	consumed?: boolean;
	error?: string;
	work?: Promise<void>;
	consumeRequested?: boolean;
	generation: number;
}
interface Outcome {
	by: string;
	status: string;
	resultRef?: string;
	digest?: string;
}
interface ContinuationRecord {
	id: string;
	owner: { sessionId: string };
	revision: number;
	items: {
		id: string;
		taskId: string | null;
		childSessionId?: string;
		outcome: Outcome | null;
		consumed: { status: string; digest?: string } | null;
	}[];
	decisions: { reason: string; scope: { kind: string; id?: string }; resolution?: object }[];
}
/** Task IDs and verbs define stable UUIDs, including retries after an uncertain response. */
function opId(taskId: string, verb: string): string {
	const bytes = createHash("sha256")
		.update(JSON.stringify([taskId, verb]))
		.digest()
		.subarray(0, 16);
	bytes[6] = (bytes[6]! & 15) | 80;
	bytes[8] = (bytes[8]! & 63) | 128;
	const h = bytes.toString("hex");
	return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}
/** Best-effort RAM-only continuation bookkeeping, separate from task lifecycle authority. */
export function createTaskContinuation(options: ContinuationOptions = {}) {
	const bindings = new Map<string, Binding>();
	let generation = 0;
	let lifetime = new AbortController();
	function current(b: Binding) {
		if (b.generation !== generation) throw new Error("CONTINUATION_RETIRED");
	}
	// At most four HTTP exchanges; one coalesced work chain per bound task.
	let active = 0;
	const waiters: (() => void)[] = [];
	async function exchange(url: string, init: RequestInit) {
		const signal = AbortSignal.any([lifetime.signal, AbortSignal.timeout(2000)]);
		if (active >= 4) await new Promise<void>((resolve) => waiters.push(resolve));
		else active++;
		try {
			signal.throwIfAborted();
			let abort: () => void = () => {};
			const aborted = new Promise<never>((_, reject) => {
				abort = () => reject(signal.reason);
				signal.addEventListener("abort", abort, { once: true });
			});
			try {
				return await Promise.race([
					(async () => {
						const response = await (options.fetch ?? fetch)(url, { ...init, signal });
						if (!response.ok) throw new Error(`CONTINUATION_HTTP_${response.status}`);
						return await response.json();
					})(),
					aborted,
				]);
			} finally {
				signal.removeEventListener("abort", abort);
			}
		} finally {
			const next = waiters.shift();
			if (next) next();
			else active--;
		}
	}
	function schedule(core: TaskCore, taskId: string, b: Binding, consume = false): Promise<void> {
		b.consumeRequested ||= consume;
		if (b.work) return b.work;
		b.work = (async () => {
			do {
				if (b.generation !== generation) break;
				const consume = b.consumeRequested;
				b.consumeRequested = false;
				await update(core, taskId, consume);
			} while (b.consumeRequested);
		})().finally(() => {
			delete b.work;
		});
		return b.work;
	}
	async function foreground(core: TaskCore, taskId: string, b: Binding, consume = false) {
		let timer: ReturnType<typeof setTimeout> | undefined;
		const budget = new Promise<void>((resolve) => {
			timer = setTimeout(resolve, 2000);
		});
		try {
			await Promise.race([schedule(core, taskId, b, consume), budget]);
			return status(b);
		} finally {
			clearTimeout(timer);
		}
	}
	async function request(verb: string, body: Record<string, unknown>) {
		const callerSession = options.callerSession ?? process.env.WOLFPACK_SESSION_ID;
		if (!callerSession) throw new Error("CONTINUATION_SESSION_REQUIRED");
		const port = process.env.WOLFPACK_PORT ?? "18790";
		if (!options.baseUrl && (!/^\d+$/.test(port) || +port < 1 || +port > 65535)) throw new Error("CONTINUATION_PORT_INVALID");
		const url = new URL(`/api/continuations/v1/${verb}`, options.baseUrl ?? `http://127.0.0.1:${port}`);
		if (verb === "get") url.searchParams.set("id", String(body.id));
		const value = (await exchange(
			url.href,
			verb === "get"
				? { headers: wolfpackLocalHeaders(url.href) }
				: {
						method: "POST",
						headers: wolfpackLocalHeaders(url.href, { "content-type": "application/json" }),
						body: JSON.stringify({ ...body, callerSession }),
					},
		)) as { ok?: boolean; record: ContinuationRecord; result?: { revision: number; duplicate?: boolean } };
		if (value?.ok !== true) throw new Error("CONTINUATION_INVALID_RESPONSE");
		return value;
	}
	function boundItem(record: ContinuationRecord, b: Binding, taskId: string, expected: string) {
		const owner = options.callerSession ?? process.env.WOLFPACK_SESSION_ID;
		if (
			record?.id !== b.id ||
			record.owner?.sessionId !== owner ||
			!Number.isSafeInteger(record.revision) ||
			!Array.isArray(record.items) ||
			!Array.isArray(record.decisions)
		)
			throw new Error("CONTINUATION_INVALID_RESPONSE");
		const items = record.items.filter((i) => i.id === b.item);
		const item = items[0];
		if (items.length !== 1 || !item || item.taskId !== taskId) throw new Error("CONTINUATION_BINDING_MISMATCH");
		if (
			record.decisions.some((d) => !d.resolution && d.reason === "conflicting_outcome" && d.scope.kind === "item" && d.scope.id === b.item)
		)
			throw new Error("CONTINUATION_CONFLICTING_OUTCOME");
		const outcome = item.outcome;
		if (outcome === null) return item;
		if (
			outcome.status !== expected ||
			!["child", "owner", "owner-plugin"].includes(outcome.by) ||
			(outcome.by === "child" && (typeof item.childSessionId !== "string" || !item.childSessionId)) ||
			(outcome.digest !== undefined && (typeof outcome.digest !== "string" || !/^[a-f0-9]{64}$/.test(outcome.digest))) ||
			(outcome.resultRef !== undefined && (!outcome.digest || typeof outcome.resultRef !== "string" || !isAbsolute(outcome.resultRef)))
		)
			throw new Error("CONTINUATION_OUTCOME_MISMATCH");
		return item;
	}
	function status(b: Binding) {
		// Retirement ends local observation, not necessarily the server operation.
		const retired = b.generation !== generation;
		const error = retired ? "CONTINUATION_RETIRED" : b.error;
		return {
			bound: b.bound,
			...(!retired && b.work && { pending: true }),
			...(b.reported !== undefined && { reported: b.reported }),
			...(b.consumed !== undefined && { consumed: b.consumed }),
			...(error && { error }),
		};
	}
	async function update(core: TaskCore, taskId: string, consume = false) {
		const b = bindings.get(taskId);
		if (!b) return undefined;
		try {
			current(b);
			const base = { id: b.id, itemId: b.item };
			if (!b.bound) {
				await request("bind", { ...base, taskId, opId: opId(taskId, "bind") });
				current(b);
				b.bound = true;
			}
			const task = core.getTask(taskId);
			if (!task || task.status === "active") return;
			const expected = task.status === "completed" ? "completed" : "failed";
			if (!b.reported) {
				b.reported = false;
				const event = task.events.find((e) => e.type === `task.${task.status}`);
				const result = event?.payload.result as Record<string, unknown> | undefined;
				const ref = result?.continuationResultRef;
				const report = { ...base, opId: opId(taskId, "report"), status: expected };
				if (typeof ref === "string" && isAbsolute(ref)) {
					// Only the assigned child can report a file outside the owner's project.
					// Reuse core's verified artifact, never open the path or downgrade to presence.
					const { record } = await request("get", { id: b.id });
					current(b);
					let outcome = boundItem(record, b, taskId, expected).outcome;
					let verifiedRef = ref;
					if (outcome?.by !== "child" || !outcome.digest) {
						const reported = await request("report", { ...report, resultRef: ref });
						current(b);
						outcome = boundItem(reported.record, b, taskId, expected).outcome;
						// Only a fresh owner report at this revision proves core canonicalized our
						// path. A duplicate may have identical bytes at an unrelated path.
						if (
							outcome?.by === "owner" &&
							outcome.resultRef &&
							reported.result?.revision === reported.record.revision &&
							!reported.result.duplicate
						)
							verifiedRef = outcome.resultRef;
					}
					if (outcome?.resultRef !== verifiedRef || !outcome.digest) throw new Error("CONTINUATION_OUTCOME_MISMATCH");
					b.artifact = { resultRef: verifiedRef, digest: outcome.digest };
				} else {
					await request("report", report);
					current(b);
				}
				b.reported = true;
			}
			if (consume && !b.consumed) {
				b.consumed = false;
				// A child may enrich presence, but must not replace a verified artifact.
				const { record } = await request("get", { id: b.id });
				current(b);
				const outcome = boundItem(record, b, taskId, expected).outcome;
				if (!outcome) throw new Error("CONTINUATION_OUTCOME_MISSING");
				if (b.artifact && (outcome.resultRef !== b.artifact.resultRef || outcome.digest !== b.artifact.digest))
					throw new Error("CONTINUATION_OUTCOME_MISMATCH");
				const response = await request("consume", {
					...base,
					status: expected,
					digest: outcome.digest,
					expectRevision: record.revision,
					opId: opId(taskId, "consume"),
				});
				current(b);
				// Core may replay a past receipt even after a human decision reset consumption.
				// Confirm the requested outcome against the current record, not the receipt.
				const item = boundItem(response.record, b, taskId, expected);
				if (
					response.record.revision < record.revision ||
					!item.outcome ||
					item.outcome.resultRef !== outcome.resultRef ||
					item.outcome.digest !== outcome.digest ||
					item.consumed?.status !== expected ||
					item.consumed.digest !== outcome.digest
				)
					throw new Error("CONTINUATION_CONSUME_UNCONFIRMED");
				b.consumed = true;
			}
			delete b.error;
		} catch (error) {
			if (b.generation !== generation) return undefined;
			const message = error instanceof Error ? error.message : "";
			b.error = /^CONTINUATION_[A-Z_0-9]{1,64}$/.test(message) ? message : "CONTINUATION_UNAVAILABLE";
			console.error("wolfpack-tasks: continuation", { taskId, ...status(b) });
		}
		return status(b);
	}
	return {
		bind(core: TaskCore, taskId: string, target: { id: string; item: string }) {
			const b: Binding = { id: target.id, item: target.item, bound: false, generation };
			bindings.set(taskId, b);
			// The worker can finish and the origin can ACK before the assignment send returns.
			return foreground(core, taskId, b, hasOriginAcknowledgement(core, taskId));
		},
		consume(core: TaskCore, taskId: string) {
			const b = bindings.get(taskId);
			return b ? foreground(core, taskId, b, true) : undefined;
		},
		get generation() {
			return generation;
		},
		hasBindings() {
			return bindings.size > 0;
		},
		has(taskId: string) {
			return bindings.has(taskId);
		},
		refresh(core: TaskCore) {
			for (const [id, b] of bindings) if (!b.reported && !b.error && !b.work) void schedule(core, id, b);
		},
		status(taskId: string) {
			const b = bindings.get(taskId);
			return b ? status(b) : undefined;
		},
		clear() {
			generation++;
			lifetime.abort();
			lifetime = new AbortController();
			bindings.clear();
		},
	};
}
