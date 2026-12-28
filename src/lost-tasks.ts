/**
 * Lost open tasks: tasks this session admitted in an earlier endpoint lifetime, with no terminal outcome in its history.
 * Endpoint task state is RAM only, so a parent reload drops them and their workers can no longer report. This module
 * keeps one small history record per admitted task, announces the lost ones once after a restart, and makes the next
 * `done` child event of a lost task's worker actionable once. It never revives, resends or completes a task.
 *
 * History is read once per lifetime, at session start. Hosts without durable history never record or announce anything.
 */
import type { AgentTaskHost, AgentTaskRuntimeContext } from "./agent-task-runtime";
import { CHILD_EVENT_PAYLOAD_KIND, CHILD_EVENTS_CUSTOM_TYPE, CHILD_EVENTS_RECORD_CUSTOM_TYPE, childEventLabel, parseChildEvent } from "./child-events";
import type { ChildEvent } from "./child-events";
import type { TaskCore } from "./task-core";
import { RELAY_LOSS_CUSTOM_TYPE, TASK_EVENT_CUSTOM_TYPE, TASK_EVENT_TYPES } from "./task-protocol";
import type { TaskEndpoint } from "./task-protocol";
import { resolveTaskEndpoint } from "./task-resolve";

/** One admitted task: identity and addresses only, never assignment text. */
const OPEN_TASK_CUSTOM_TYPE = "pi-tasks-open";
/** A task that is settled without a presented task event: a tool result gave its outcome, or a new task replaced it. */
const CLOSED_TASK_CUSTOM_TYPE = "pi-tasks-closed";
/** A `done` event that needs no further check: its child is not the worker of a lost task, or a new task replaced that task. */
const LOST_TASK_CHECK_CUSTOM_TYPE = "pi-tasks-lost-check";
const LOST_TASKS_CUSTOM_TYPE = "pi-tasks-lost";
const LOST_TASKS_WAKE_CUSTOM_TYPE = "pi-tasks-lost-wake";
const LOST_TASKS_WAKE_TEXT = "Process the lost open tasks notice above.";

/** Task lines in one notice or one worker signal; the rest is counted. */
const TASK_LINES_MAX = 20;
/** Worker signals in one child-event message; the rest waits for the next idle refresh. */
const DONE_PER_MESSAGE_MAX = 20;
/** Rendered between backticks, so a damaged record cannot add lines or formatting. */
const TOKEN = /^[\w.:-]{1,200}$/;
const REPORT_ADVICE = "If a worker is still working or has paused, send it a new task that asks for its result: only a task sent from this session can report back. Ask for the existing result, not for the work again.";

export interface OpenTaskRecord {
	readonly taskId: string;
	/** The Wolfpack session that owned the task. A copied history has another owner and claims nothing. */
	readonly sessionId: string;
	readonly origin: TaskEndpoint;
	readonly target: TaskEndpoint;
	readonly expiresAt: number;
}

/** A `done` event to show once: the lost tasks of its worker, or none when the worker could not be identified. */
interface LostTaskDone { readonly event: ChildEvent; readonly tasks: readonly OpenTaskRecord[] }

/** A `done` event to match. One from an earlier lifetime can only belong to tasks recorded before it; a new one, to any lost task. */
interface UncheckedDone { readonly event: ChildEvent; readonly recordedBefore?: readonly OpenTaskRecord[] }

export interface LostTaskSignal {
	readonly events: readonly ChildEvent[];
	readonly text: string;
	readonly lostTaskIds: readonly string[];
}

export interface LostTasks {
	/** Starts a lifetime from the history that earlier lifetimes left. */
	start(entries: readonly unknown[]): void;
	/** Aborts lookups. Unfinished checks stay in history and restart with the next lifetime. */
	stop(): void;
	/** Called with local admission, before any delivery attempt. */
	admitted(task: Omit<OpenTaskRecord, "sessionId">): void;
	/** Call after a successful send: the parent acted on the notice, and the new task reports for this target's announced lost tasks. */
	replaced(target: TaskEndpoint): void;
	/** Records a terminal status that a tool call just gave the model. */
	outcomeShown(core: TaskCore, taskId: string): void;
	/**
	 * Call on each refresh after startup, with a connected endpoint and not in a one-shot run. Endpoint ownership means that no
	 * other process still runs these tasks. It does not prove that this copy of the history is current: another process
	 * on the same session file can have recorded an outcome after this one read it.
	 */
	announce(context: AgentTaskRuntimeContext): void;
	/** Selects the `done` events to match against lost tasks and returns their event IDs. */
	inspect(events: readonly ChildEvent[]): readonly string[];
	hasSignal(): boolean;
	takeSignal(): LostTaskSignal | undefined;
}

interface Lifetime {
	readonly lookups: AbortController;
	readonly lost: Map<string, OpenTaskRecord>;
	/** Lost tasks that a notice named, in this or an earlier lifetime. */
	readonly announced: Set<string>;
	unannounced: readonly string[];
	/** Set by the first `announce`. Lookups wait for it, because a finished lookup can wake the session. */
	started: boolean;
	/** Children whose new `done` was selected. The lost set only shrinks and retired endpoints never return, so one check is final. */
	readonly checked: Set<string>;
	/** Children already shown without a match; each causes one extra wake at most. */
	readonly unidentified: Set<string>;
	pending: UncheckedDone[];
	matching: boolean;
	ready: LostTaskDone[];
	/** Tasks admitted in this lifetime whose outcome is not recorded. */
	readonly open: Set<string>;
}

export function createLostTasks(host: AgentTaskHost, signalReady: () => void): LostTasks {
	const sessionId = host.durableHistory === true && token(host.sessionId) ? host.sessionId : undefined;
	const create = (lost = new Map<string, OpenTaskRecord>(), announced = new Set<string>()): Lifetime => ({
		lookups: new AbortController(), lost, announced, unannounced: [...lost.keys()].filter((taskId) => !announced.has(taskId)),
		started: false, checked: new Set(), unidentified: new Set(), pending: [], matching: false, ready: [], open: new Set(),
	});
	let life = create();

	/** Matches children one at a time, outside the refresh, because a lookup runs a command. */
	const match = async (current: Lifetime): Promise<void> => {
		const { signal } = current.lookups;
		/** Lost tasks this event can belong to; a task that already waits to be shown needs no second signal. */
		const candidates = ({ recordedBefore }: UncheckedDone): readonly OpenTaskRecord[] => {
			const waiting = new Set(current.ready.flatMap((done) => done.tasks.map((task) => task.taskId)));
			return (recordedBefore ?? [...current.lost.values()]).filter((task) => current.lost.has(task.taskId) && !waiting.has(task.taskId));
		};
		for (let done = current.pending[0]; done !== undefined; done = current.pending[0]) {
			const { event } = done;
			let endpoint: TaskEndpoint | undefined;
			try {
				endpoint = (await resolveTaskEndpoint(host, { session: event.childSessionId }, signal)).taskEndpoint;
			} catch { /* A child that cannot be identified is shown: one extra wake is better than silence. */ }
			if (signal.aborted) return;
			current.pending.shift();
			const possible = candidates(done);
			const tasks = endpoint === undefined ? [] : possible.filter((task) => sameEndpoint(task.target, endpoint));
			const unidentified = endpoint === undefined && possible.length > 0 && !current.unidentified.has(event.childSessionId);
			if (tasks.length === 0 && !unidentified) {
				host.appendEntry(LOST_TASK_CHECK_CUSTOM_TYPE, { eventId: event.eventId });
				continue;
			}
			if (unidentified) current.unidentified.add(event.childSessionId);
			current.ready.push({ event, tasks });
			signalReady();
		}
	};
	const select = (events: readonly ChildEvent[]): readonly string[] => {
		if (life.lost.size === 0) return [];
		const selected: string[] = [];
		for (const event of events) {
			if (event.event !== "done" || life.checked.has(event.childSessionId)) continue;
			life.checked.add(event.childSessionId);
			life.pending.push({ event });
			selected.push(event.eventId);
		}
		startMatching();
		return selected;
	};
	const startMatching = (): void => {
		if (!life.started || life.pending.length === 0 || life.matching) return;
		const current = life;
		current.matching = true;
		void match(current)
			.catch((error) => { console.error("pi-tasks: lost task matching failed", error); })
			.finally(() => { current.matching = false; });
	};

	return {
		start(entries) {
			life.lookups.abort();
			if (sessionId === undefined) { life = create(); return; }
			const history = readHistory(entries, sessionId);
			life = create(history.lost, history.announced);
			if (history.lost.size > 0) life.pending = history.unchecked;
		},
		stop() { life.lookups.abort(); },
		admitted({ taskId, origin, target, expiresAt }) {
			if (sessionId === undefined) return;
			const record: OpenTaskRecord = { taskId, sessionId, origin, target, expiresAt };
			host.appendEntry(OPEN_TASK_CUSTOM_TYPE, record);
			life.open.add(taskId);
		},
		replaced(target) {
			for (const task of life.lost.values()) {
				if (!life.announced.has(task.taskId) || !sameEndpoint(task.target, target)) continue;
				life.lost.delete(task.taskId);
				host.appendEntry(CLOSED_TASK_CUSTOM_TYPE, { taskId: task.taskId });
			}
			life.ready = life.ready.flatMap((done) => {
				const tasks = done.tasks.filter((task) => life.lost.has(task.taskId));
				if (done.tasks.length === 0 || tasks.length > 0) return [{ event: done.event, tasks }];
				// Without this entry, the next lifetime would match the old event to the new task.
				host.appendEntry(LOST_TASK_CHECK_CUSTOM_TYPE, { eventId: done.event.eventId });
				return [];
			});
		},
		outcomeShown(core, taskId) {
			if (!life.open.has(taskId)) return;
			const status = core.getTask(taskId)?.status;
			if (status === undefined || status === "active") return;
			host.appendEntry(CLOSED_TASK_CUSTOM_TYPE, { taskId });
			life.open.delete(taskId);
		},
		announce(context) {
			life.started = true;
			startMatching();
			if (life.unannounced.length === 0 || context.hasPendingMessages() || !context.isIdle()) return;
			const listed = life.unannounced.slice(-TASK_LINES_MAX).flatMap((taskId) => life.lost.get(taskId) ?? []);
			const later = life.unannounced.length - listed.length;
			life.unannounced = [];
			for (const task of listed) life.announced.add(task.taskId);
			const details = { lostTaskIds: listed.map((task) => task.taskId), later };
			host.sendMessage({ customType: LOST_TASKS_CUSTOM_TYPE, content: renderNotice(listed, later), display: true, details }, { triggerTurn: false });
			host.sendMessage({ customType: LOST_TASKS_WAKE_CUSTOM_TYPE, content: LOST_TASKS_WAKE_TEXT, display: false, details }, { triggerTurn: true, deliverAs: "followUp" });
		},
		inspect: select,
		hasSignal: () => life.ready.length > 0,
		takeSignal() {
			const batch = life.ready.splice(0, DONE_PER_MESSAGE_MAX);
			if (batch.length === 0) return undefined;
			// Resolved only when shown: until then the notice still has to list these tasks.
			for (const { tasks } of batch) for (const task of tasks) life.lost.delete(task.taskId);
			return { events: batch.map((done) => done.event), text: renderDone(batch), lostTaskIds: batch.flatMap((done) => done.tasks.map((task) => task.taskId)) };
		},
	};
}

/** One pass over the session history of earlier lifetimes. */
function readHistory(entries: readonly unknown[], sessionId: string): { lost: Map<string, OpenTaskRecord>; announced: Set<string>; unchecked: UncheckedDone[] } {
	const lost = new Map<string, OpenTaskRecord>();
	const resolved = new Set<string>(), announced = new Set<string>(), handledEvents = new Set<string>();
	const unchecked = new Map<string, { readonly event: ChildEvent; readonly position: number }>();
	const recordedAt = new Map<string, number>();
	for (const [position, entry] of entries.entries()) {
		if (!isRecord(entry)) continue;
		const data = entry.type === "custom" ? entry.data : entry.type === "custom_message" ? entry.details : undefined;
		if (!isRecord(data)) continue;
		switch (entry.customType) {
			case OPEN_TASK_CUSTOM_TYPE:
				if (!isOpenTaskRecord(data) || data.sessionId !== sessionId) break;
				lost.set(data.taskId, data);
				recordedAt.set(data.taskId, position);
				break;
			case CLOSED_TASK_CUSTOM_TYPE:
			case RELAY_LOSS_CUSTOM_TYPE:
				if (typeof data.taskId === "string") resolved.add(data.taskId);
				break;
			case TASK_EVENT_CUSTOM_TYPE:
				if (typeof data.taskId === "string" && isRecord(data.event) && TASK_EVENT_TYPES[String(data.event.type)]?.terminal === true) resolved.add(data.taskId);
				break;
			case LOST_TASKS_CUSTOM_TYPE:
				for (const taskId of strings(data.lostTaskIds)) announced.add(taskId);
				break;
			case CHILD_EVENTS_CUSTOM_TYPE:
				for (const taskId of strings(data.lostTaskIds)) resolved.add(taskId);
				if (Array.isArray(data.childEvents)) for (const event of data.childEvents) if (isRecord(event) && typeof event.eventId === "string") handledEvents.add(event.eventId);
				break;
			case LOST_TASK_CHECK_CUSTOM_TYPE:
				if (typeof data.eventId === "string") handledEvents.add(data.eventId);
				break;
			case CHILD_EVENTS_RECORD_CUSTOM_TYPE: {
				const checks = new Set(strings(data.lostTaskChecks));
				if (checks.size === 0 || !Array.isArray(data.events)) break;
				for (const value of data.events) {
					const event = isRecord(value) ? parseChildEvent({ ...value, kind: CHILD_EVENT_PAYLOAD_KIND }) : undefined;
					if (typeof event === "object" && checks.has(event.eventId)) unchecked.set(event.eventId, { event, position });
				}
				break;
			}
		}
	}
	for (const taskId of resolved) lost.delete(taskId);
	return {
		lost,
		announced,
		unchecked: [...unchecked.values()].filter(({ event }) => !handledEvents.has(event.eventId))
			.map(({ event, position }) => ({ event, recordedBefore: [...lost.values()].filter((task) => recordedAt.get(task.taskId)! < position) })),
	};
}

function renderNotice(tasks: readonly OpenTaskRecord[], later: number): string {
	return [
		`## lost open tasks (${tasks.length + later})`,
		"This session restarted and lost its task state. Its history has no terminal outcome for these tasks, so the real outcome is unknown.",
		"",
		...tasks.map((task) => `- task: \`${task.taskId}\` · target: \`${task.target.relay}/${task.target.id}\` · deadline: ${new Date(task.expiresAt).toISOString()}`),
		...(later > 0 ? [`- ${later} older lost ${later === 1 ? "task is" : "tasks are"} not listed here; a later session start lists those that are still unresolved.`] : []),
		"",
		"These task IDs are dead: task tools answer UNKNOWN_TASK, and the worker's agent_task_done cannot reach this session. A worker can still be running, or can have finished.",
		"Check each worker session and its files first. Do not resend blindly.",
		REPORT_ADVICE,
		"For work that remains, send a new assignment for that scope only. Get the worker's fresh taskEndpoint before each send.",
	].join("\n");
}

function renderDone(batch: readonly LostTaskDone[]): string {
	return ["## lost open tasks: worker settled", ...batch.map(({ event, tasks }) => {
		if (tasks.length === 0) return `- ${childEventLabel(event)} could not be matched to a task. It can be the worker of a lost open task.`;
		const more = tasks.length - TASK_LINES_MAX;
		return `- ${childEventLabel(event)} is the target of lost ${tasks.length === 1 ? "task" : "tasks"} ${tasks.slice(0, TASK_LINES_MAX).map((task) => `\`${task.taskId}\``).join(", ")}${more > 0 ? ` and ${more} more` : ""}.`;
	}), "", "`done` is runtime settlement, not a task outcome. Check the worker session and its files. Later `done` events of the same worker do not wake this session.", REPORT_ADVICE].join("\n");
}

function isOpenTaskRecord(value: Record<string, unknown>): value is Record<string, unknown> & OpenTaskRecord {
	return token(value.taskId) && token(value.sessionId) && isEndpoint(value.origin) && isEndpoint(value.target)
		&& typeof value.expiresAt === "number" && Number.isFinite(new Date(value.expiresAt).getTime());
}

function isEndpoint(value: unknown): value is TaskEndpoint { return isRecord(value) && token(value.relay) && token(value.id); }
function sameEndpoint(left: TaskEndpoint, right: TaskEndpoint): boolean { return left.relay === right.relay && left.id === right.id; }
function token(value: unknown): value is string { return typeof value === "string" && TOKEN.test(value); }
function strings(value: unknown): readonly string[] { return Array.isArray(value) ? value.filter((item) => typeof item === "string") : []; }
function isRecord(value: unknown): value is Record<string, unknown> { return value !== null && typeof value === "object" && !Array.isArray(value); }
