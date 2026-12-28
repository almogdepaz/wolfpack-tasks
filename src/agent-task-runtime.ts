import type { Static, TSchema } from "typebox";

import { createTaskContinuation, type ContinuationOptions } from "./task-continuation";
import { abortableSleep } from "./abortable-sleep";
import { DoneParams, InboxParams, MessageParams, ResolveParams, SendParams, STATUS_MESSAGE_PAGE_DEFAULT, STATUS_MESSAGE_PAGE_MAX, STATUS_MESSAGE_PAGE_MAX_UNITS, StatusParams, TaskIdParams, WaitParams } from "./agent-task-tool-schemas";
import { resolveTaskEndpoint, type SessionLookupHost } from "./task-resolve";
import { createTaskWorkScope } from "./task-work-scope";
import { taskWorkerModeEnabled } from "./task-worker-mode";
import { deliverTaskInbox, taskEntryEvidence } from "./task-inbox";
import { RELAY_LOSS_CODES, taskErrorClass } from "./task-errors";
import { RELAY_LOSS_CUSTOM_TYPE, TASK_EVENT_TYPES, TaskDeliveryEvidenceState, TaskDeliveryStage, TaskOutboxDeliveryError, TaskProtocolError, isBlockedOutboxDeliveryCode } from "./task-protocol";
import { CHILD_EVENTS_CUSTOM_TYPE, CHILD_EVENTS_RECORD_CUSTOM_TYPE, CHILD_EVENTS_WAKE_CUSTOM_TYPE, CHILD_EVENTS_WAKE_TEXT, renderChildEvents } from "./child-events";
import type { ChildEventQueue } from "./child-events";
import { createLostTasks, type LostTasks } from "./lost-tasks";
import { createConfiguredTaskCore } from "./configured-task-core";
import type { OwnedTaskCore } from "./configured-task-core";
import { hasOriginAcknowledgement, TaskAssignmentDeliveryError, type SubmitIntentInput, type SubmitIntentOutcome, type TaskCore } from "./task-core";
import type { TaskEndpoint, TaskEvent, TaskSnapshot } from "./task-protocol";

const DEFAULT_TASK_TIMEOUT_MS = 30 * 60 * 1_000;
/** Background cadence while work is pending (active task, pending outbox, or a worker awaiting assignment). */
export const ACTIVE_POLL_MS = 1_000;
/** Background cadence otherwise. */
export const IDLE_POLL_MS = 5_000;
const TARGET_NOT_REGISTERED_CODE = "TARGET_NOT_REGISTERED";
/** Events that assign a task to their target: the original assignment and a reassignment to a lost target's successor. */
const ASSIGNMENT_EVENTS: ReadonlySet<string> = new Set(["task.created", "task.reassigned"]);
const RELAY_STATE_LOST_CODE = "RELAY_STATE_LOST";
const RELAY_LOSS_RECOVERY_GUIDANCE = "Parent/coordinator: independently verify work and side effects, obtain the worker's fresh taskEndpoint from structured Wolfpack session status, then send a new explicit assignment for the remaining scope. Do not replay the old task ID or infer a canonical outcome from local failure. Old history does not restore a lost task.";
const WAIT_BACKOFF_INITIAL_MS = 250;
const WAIT_BACKOFF_MAX_MS = 2_000;

/** Host operations the runtime needs: insert a model-visible message (optionally waking the model) and append a custom history entry. */
export interface AgentTaskHost extends SessionLookupHost {
	sendMessage(
		message: { readonly customType: string; readonly content: string; readonly display: boolean; readonly details: unknown },
		options: { readonly triggerTurn: false } | { readonly triggerTurn: true; readonly deliverAs: "followUp" },
		/** Original delivery for structured output, without model-only hints. */
		deliveryText?: string,
	): void;
	appendEntry(customType: string, data: unknown): void;
	/** Set when appended entries are read back by later lifetimes of this session; enables lost-open-task notices. */
	readonly durableHistory?: boolean;
}

/** The subset of a host session context the runtime reads. Pi's `ExtensionContext` satisfies it structurally. */
export interface AgentTaskRuntimeContext {
	/** Pi's run mode. `print` and `json` are one-shot runs whose caller reads the last answer. */
	readonly mode?: string;
	isIdle(): boolean;
	hasPendingMessages(): boolean;
	readonly sessionManager: { readonly getEntries: () => readonly unknown[] };
	readonly ui: {
		setStatus(key: string, text: string | undefined): void;
		notify(message: string, type?: "info" | "warning" | "error"): void;
		readonly theme: { fg(color: "warning", text: string): string };
	};
}

export interface AgentTaskToolResult {
	readonly content: { readonly type: "text"; readonly text: string }[];
	readonly details: unknown;
	readonly terminate?: boolean;
}

export interface AgentTaskToolDefinition<TParams extends TSchema = TSchema> {
	readonly name: string;
	readonly label: string;
	readonly description: string;
	readonly parameters: TParams;
	execute(toolCallId: string, params: Static<TParams>, signal: AbortSignal | undefined, onUpdate: ((update: AgentTaskToolResult) => void) | undefined, context: AgentTaskRuntimeContext): Promise<AgentTaskToolResult>;
}

/** Host lifecycle hooks. Pi maps them one to one to its extension events; other hosts map their own lifecycle onto them. */
export interface AgentTaskLifecycle {
	session_start(event: unknown, context: AgentTaskRuntimeContext): Promise<void>;
	/** Every extension finished `session_start`; the host can submit a startup prompt next. */
	startup_finished(): void;
	agent_end(event: unknown, context: AgentTaskRuntimeContext): Promise<void>;
	agent_settled(event: unknown, context: AgentTaskRuntimeContext): Promise<void>;
	turn_end(event?: unknown, context?: AgentTaskRuntimeContext): Promise<void>;
	session_shutdown(event?: unknown, context?: AgentTaskRuntimeContext): Promise<void>;
}

export interface AgentTaskRuntime {
	readonly lifecycle: AgentTaskLifecycle;
	/** Tools in registration order. */
	readonly tools: readonly AgentTaskToolDefinition[];
}

function defineTool<TParams extends TSchema>(tool: AgentTaskToolDefinition<TParams>): AgentTaskToolDefinition {
	return tool as unknown as AgentTaskToolDefinition;
}

export type ConfiguredCoreFactory = (signal?: AbortSignal, rebind?: boolean) => Promise<TaskCore & Partial<Pick<OwnedTaskCore, "close" | "childEvents">>>;
export interface ConfiguredCoreLoader extends ConfiguredCoreFactory {
	close(): Promise<void>;
	start(): Promise<void>;
}
export const defaultCoreFactory: ConfiguredCoreFactory = (signal, rebind) => createConfiguredTaskCore({ rebind }, signal);

/** One lifecycle owns setup and its core. Late setup cannot resurrect a closed lifecycle. */
export function createConfiguredCoreLoader(factory: ConfiguredCoreFactory): ConfiguredCoreLoader {
	let corePromise: ReturnType<ConfiguredCoreFactory> | undefined;
	let controller = new AbortController();
	let epoch = 0, closed = false;
	let closing: Promise<void> = Promise.resolve();
	const load: ConfiguredCoreLoader = async (signal, rebind) => {
		if (closed) throw new TaskProtocolError("RELAY_CLOSED", "task lifecycle is closed", { retryable: false });
		if (corePromise) return corePromise;
		const current = epoch;
		const lifetimeSignal = controller.signal;
		const combined = signal ? AbortSignal.any([signal, lifetimeSignal]) : lifetimeSignal;
		const candidate = Promise.resolve().then(async () => {
			if (combined.aborted) throw new TaskProtocolError("ABORTED", "task setup was cancelled");
			const value = await factory(combined, rebind);
			if (current !== epoch || closed || combined.aborted) {
				await value.close?.();
				throw new TaskProtocolError("RELAY_CLOSED", "task lifecycle was replaced", { retryable: false });
			}
			return value;
		});
		corePromise = candidate;
		try { return await candidate; }
		catch (error) { if (corePromise === candidate) corePromise = undefined; throw error; }
	};
	load.start = async () => {
		const current = epoch;
		await closing;
		if (current !== epoch) throw new TaskProtocolError("RELAY_CLOSED", "task lifecycle was stopped during startup", { retryable: false });
		if (closed) { closed = false; controller = new AbortController(); }
	};
	load.close = () => {
		closed = true; epoch++; controller.abort();
		const prior = corePromise; corePromise = undefined;
		const dispose = async () => {
			let value: Awaited<ReturnType<ConfiguredCoreFactory>> | undefined;
			try { value = await prior; } catch { /* Setup failure already owns cleanup. */ }
			await value?.close?.();
		};
		closing = Promise.all([closing, dispose()]).then(() => undefined);
		return closing;
	};
	return load;
}

/** Creates the host-neutral endpoint-owned task runtime using the memory-owned Wolfpack transport by default. */
export function createAgentTaskRuntime(host: AgentTaskHost, core: TaskCore | undefined = undefined, createCore: ConfiguredCoreFactory = defaultCoreFactory, continuationOptions: ContinuationOptions = {}): AgentTaskRuntime {
	const continuation = createTaskContinuation(continuationOptions);
	let inboxContext: AgentTaskRuntimeContext | undefined;
	let backgroundTimer: ReturnType<typeof setTimeout> | undefined;
	let lifecycleEpoch = 0;
	const taskWorker = taskWorkerModeEnabled();
	const ownedLoader = core === undefined ? createConfiguredCoreLoader(createCore) : undefined;
	const configuredCore: ConfiguredCoreFactory = ownedLoader ?? (async (): Promise<TaskCore> => core!);
	let relayLossRecovery: Promise<void> | undefined;
	let pendingRelayLossCount: number | undefined;
	const lostTasks = createLostTasks(host, () => { void requestRefresh(); });
	/**
	 * A lost-task wake before the caller submitted its startup prompt makes Pi refuse that prompt. Startup is over when the
	 * host says so or, for a host that never does, when a run with a user prompt ended. Until then the notice waits.
	 */
	let startupFinished = false;
	const refreshInbox = createSingleFlightInboxRefresh(async (signal) => {
		const context = inboxContext;
		const epoch = lifecycleEpoch;
		const isCurrent = (): boolean => inboxContext === context && lifecycleEpoch === epoch;
		if (!context) return undefined;
		// Read before any await: a refresh that began during startup must not wake the session just after it.
		const mayAnnounce = startupFinished && context.mode !== "print" && context.mode !== "json";
		// Phased: intake runs ahead of speculative backlog work and ACK repair.
		const work = createTaskWorkScope(signal, "phased");
		signal = work.signal;
		const activeCore = await configuredCore(signal);
		if (!isCurrent()) return undefined;
		let outboxError: unknown;
		try {
			await activeCore.connect(signal, work);
		} catch (error) {
			if (isRelayLoss(error)) return error;
			outboxError = error;
		}
		if (!isCurrent()) return undefined;
		try {
			await activeCore.evaluateTimeouts(signal, work);
		} catch (error) {
			if (isRelayLoss(error)) return error;
			outboxError ??= error;
		}
		if (!isCurrent()) return undefined;
		const guardedCore: TaskCore = {
			...activeCore,
			async receive(receiveSignal, receiveWork) {
				if (!isCurrent()) return [];
				const deliveries = await activeCore.receive(receiveSignal, receiveWork);
				return isCurrent() ? deliveries : [];
			},
			async intakeInbox(intakeSignal, intakeWork) {
				if (!isCurrent()) return [];
				const items = await activeCore.intakeInbox(intakeSignal, intakeWork);
				return isCurrent() ? items : [];
			},
			async shipRequired(shipSignal, shipWork) {
				if (isCurrent()) await activeCore.shipRequired(shipSignal, shipWork);
			},
			async repairAcknowledgements(repairSignal, repairWork) {
				if (isCurrent()) await activeCore.repairAcknowledgements(repairSignal, repairWork);
			},
			async acknowledgeRelayDelivery(cursor, acknowledgementSignal, acknowledgementWork) {
				if (isCurrent()) await activeCore.acknowledgeRelayDelivery(cursor, acknowledgementSignal, acknowledgementWork);
			},
			completeLocalPresentation(eventId) {
				if (isCurrent()) activeCore.completeLocalPresentation(eventId);
			},
			async recordInsertion(input, insertionSignal, insertionWork) {
				if (isCurrent()) await activeCore.recordInsertion(input, insertionSignal, insertionWork);
			},
			async submitIntent(input, intentSignal, intentWork) {
				if (isCurrent()) await activeCore.submitIntent(input, intentSignal, intentWork);
			},
			async flushOutbox(flushSignal, flushWork) {
				if (isCurrent()) await activeCore.flushOutbox(flushSignal, flushWork);
			},
			recordWakeRequest(input, wakeWork) {
				if (!isCurrent()) throw new TaskProtocolError("RELAY_CLOSED", "task lifecycle was replaced", { retryable: false });
				const request = activeCore.recordWakeRequest(input, wakeWork);
				return {
					flush: async (flushSignal?: AbortSignal): Promise<void> => {
						if (!isCurrent()) throw new TaskProtocolError("RELAY_CLOSED", "task lifecycle was replaced", { retryable: false });
						await request.flush(flushSignal);
					},
					// A replaced lifecycle discards its own state; there is nothing left to withdraw.
					discard() { if (isCurrent()) request.discard(); },
				};
			},
		};
		let inboxOutboxError: unknown;
		try {
			inboxOutboxError = await deliverTaskInbox({
				sendMessage(message, options, deliveryText) { if (isCurrent()) host.sendMessage(message, options, deliveryText); },
				appendEntry(customType, data) { if (isCurrent()) host.appendEntry(customType, data); },
			}, guardedCore, {
				taskWorker,
				isIdle: (): boolean => isCurrent() && context.isIdle(),
				hasPendingMessages: (): boolean => !isCurrent() || context.hasPendingMessages(),
				sessionManager: context.sessionManager,
			}, signal, work);
		} finally {
			// Task mail first. Lost-task notices and child events of this intake are presented even when task delivery failed.
			if (isCurrent()) {
				if (mayAnnounce) lostTasks.announce(context);
				presentChildEvents(host, context, activeCore.childEvents, lostTasks);
			}
		}
		if (isCurrent() && continuation.hasBindings()) continuation.refresh(activeCore);
		return outboxError ?? inboxOutboxError;
	});
	const cancelBackgroundRefresh = (): void => {
		if (backgroundTimer) clearTimeout(backgroundTimer);
		backgroundTimer = undefined;
	};
	/** Keep exactly one pending background timer; each lifecycle refresh re-arms it with the next cadence. */
	const scheduleBackgroundRefresh = (epoch: number, delayMs: number): void => {
		cancelBackgroundRefresh();
		backgroundTimer = setTimeout(() => {
			backgroundTimer = undefined;
			if (inboxContext && lifecycleEpoch === epoch) void requestRefresh();
		}, delayMs);
	};
	// Prompt-free workers poll at active cadence even when the inbox is empty.
	const nextPollDelay = (activeCore: TaskCore | undefined): number => activeCore !== undefined && (taskWorker || activeCore.hasPendingWork()) ? ACTIVE_POLL_MS : IDLE_POLL_MS;
	const startBackgroundRefresh = (context: AgentTaskRuntimeContext, epoch: number): void => {
		inboxContext = context;
		scheduleBackgroundRefresh(epoch, IDLE_POLL_MS);
	};
	let lifecycleRefresh: Promise<void> | undefined;
	let trailingRefresh = false;
	/** Immediate single-flight lifecycle refresh; requests made while one runs coalesce into one trailing run. */
	const requestRefresh = (): Promise<void> => {
		if (lifecycleRefresh) {
			trailingRefresh = true;
			return lifecycleRefresh;
		}
		const current = (async (): Promise<void> => {
			do {
				trailingRefresh = false;
				const context = inboxContext;
				if (!context) return;
				try {
					await refreshLifecycle(context, lifecycleEpoch);
				} catch (error) {
					// Callers fire and forget, so a failure escaping refreshLifecycle (e.g. a throwing status UI) must not reject.
					console.error("pi-tasks: lifecycle refresh failed", error);
					if (inboxContext === context) {
						try {
							context.ui.setStatus("pi-tasks", context.ui.theme.fg("warning", `tasks: refresh failed: ${error instanceof Error ? error.message : String(error)}`));
						} catch {
							// Status is best effort; the failure is already logged above.
						}
					}
				}
			} while (trailingRefresh);
		})().finally(() => {
			if (lifecycleRefresh === current) lifecycleRefresh = undefined;
		});
		lifecycleRefresh = current;
		return current;
	};
	const announceFreshBinding = (context: AgentTaskRuntimeContext): void => {
		if (pendingRelayLossCount === undefined) return;
		const count = pendingRelayLossCount;
		pendingRelayLossCount = undefined;
		const taskSummary = count === 0 ? "No active tasks required local failure records." : `${count} active ${count === 1 ? "task was" : "tasks were"} marked locally failed with unknown remote outcome.`;
		context.ui.notify(`Relay state was lost; automatically bound a fresh endpoint. ${taskSummary}`, "warning");
	};
	const recoverRelayLoss = async (context: AgentTaskRuntimeContext, epoch: number, activeCore: TaskCore | undefined): Promise<boolean> => {
		if (!ownedLoader || lifecycleEpoch !== epoch || inboxContext !== context) return false;
		if (relayLossRecovery) { await relayLossRecovery; return true; }
		const pending = (async (): Promise<void> => {
			const recoveryEpoch = ++lifecycleEpoch;
			const activeTasks = activeCore?.listTasks().filter((task) => task.status === "active") ?? [];
			inboxContext = undefined;
			cancelBackgroundRefresh();
			continuation.clear();
			await ownedLoader.close();
			if (recoveryEpoch !== lifecycleEpoch) return;
			for (const task of activeTasks) {
				host.sendMessage({
					customType: RELAY_LOSS_CUSTOM_TYPE,
					content: `## task failed locally\ntask: \`${task.taskId}\`\n\nRelay state was lost; the remote outcome is unknown.\n\n${RELAY_LOSS_RECOVERY_GUIDANCE}`,
					display: true,
					details: { taskId: task.taskId, status: "failed", error: { code: RELAY_STATE_LOST_CODE, message: "relay state was lost; remote outcome is unknown", retryable: false }, remoteOutcome: "unknown" },
				}, { triggerTurn: false });
			}
			pendingRelayLossCount = (pendingRelayLossCount ?? 0) + activeTasks.length;
			try {
				await ownedLoader.start();
				if (recoveryEpoch !== lifecycleEpoch) return;
				await ownedLoader(undefined, true);
				if (recoveryEpoch !== lifecycleEpoch) return;
				announceFreshBinding(context);
				context.ui.setStatus("pi-tasks", undefined);
			} catch (error) {
				if (recoveryEpoch !== lifecycleEpoch) return;
				context.ui.setStatus("pi-tasks", context.ui.theme.fg("warning", outboxFailureStatus(error)));
			}
			if (recoveryEpoch === lifecycleEpoch) startBackgroundRefresh(context, recoveryEpoch);
		})();
		relayLossRecovery = pending;
		try { await pending; } finally { if (relayLossRecovery === pending) relayLossRecovery = undefined; }
		return true;
	};
	const refreshLifecycle = async (context: AgentTaskRuntimeContext, epoch: number): Promise<void> => {
		const isCurrent = (): boolean => lifecycleEpoch === epoch && inboxContext === context;
		let activeCore: (TaskCore & Partial<Pick<OwnedTaskCore, "close">>) | undefined;
		try {
			activeCore = await configuredCore();
			if (!isCurrent()) return;
			const outboxError = await refreshInbox();
			if (!isCurrent()) return;
			if (isRelayLoss(outboxError) && await recoverRelayLoss(context, epoch, activeCore)) return;
			const lifecycleError = outboxError;
			const status = lifecycleError === undefined ? undefined : outboxFailureStatus(lifecycleError);
			context.ui.setStatus("pi-tasks", status === undefined ? undefined : context.ui.theme.fg("warning", status));
			if (lifecycleError === undefined) announceFreshBinding(context);
		} catch (error) {
			if (isCurrent() && isRelayLoss(error) && await recoverRelayLoss(context, epoch, activeCore)) return;
			if (isCurrent()) context.ui.setStatus("pi-tasks", context.ui.theme.fg("warning", outboxFailureStatus(error)));
		} finally {
			if (isCurrent()) {
				// The chain must outlive a failed cadence evaluation (e.g. an unreadable task snapshot): err toward polling and surface the fault.
				let delay = ACTIVE_POLL_MS;
				let delayError: unknown;
				try {
					delay = nextPollDelay(activeCore);
				} catch (error) {
					delayError = error;
				}
				scheduleBackgroundRefresh(epoch, delay); // Armed before the status write, which may itself throw.
				if (delayError !== undefined) context.ui.setStatus("pi-tasks", context.ui.theme.fg("warning", `tasks: local task state unreadable: ${delayError instanceof Error ? delayError.message : String(delayError)}`));
			}
		}
	};

	const lifecycle: AgentTaskLifecycle = { async session_start(_event, context) {
		const epoch = ++lifecycleEpoch;
		startupFinished = false;
		if (host.durableHistory) lostTasks.start(context.sessionManager.getEntries());
		await ownedLoader?.start();
		if (epoch !== lifecycleEpoch) return;
		startBackgroundRefresh(context, epoch);
		await requestRefresh();
	}, startup_finished() {
		startupFinished = true;
	}, async agent_end(event, context) {
		if (!inboxContext) return;
		if (isRecord(event) && Array.isArray(event.messages) && event.messages.some((message) => isRecord(message) && message.role === "user")) startupFinished = true;
		inboxContext = context;
		await requestRefresh();
	}, async agent_settled(_event, context) {
		if (!inboxContext) return;
		inboxContext = context;
		await requestRefresh();
	}, async turn_end() {
		void requestRefresh();
	}, async session_shutdown() {
		lifecycleEpoch += 1;
		cancelBackgroundRefresh();
		inboxContext = undefined;
		pendingRelayLossCount = undefined;
		continuation.clear();
		lostTasks.stop();
		await ownedLoader?.close();
	} };

	const tools: AgentTaskToolDefinition[] = [];
	tools.push(defineTool({
		name: "agent_task_resolve", label: "Resolve Task Endpoint", description: "Resolve another live Wolfpack session by name or UUID. Pass the returned taskEndpoint unchanged to agent_task_send.to.", parameters: ResolveParams,
		async execute(_id, params, signal) {
			try {
				const target = await resolveTaskEndpoint(host, params, signal);
				return toolResult(target, JSON.stringify(target));
			} catch (error) { return taskError(error); }
		},
	}));
	tools.push(defineTool({
		name: "agent_task_send", label: "Send Agent Task", description: "Create a task in this endpoint's RAM and submit its assignment; restart loses active state.", parameters: SendParams,
		async execute(_id, params, signal) {
			try {
				const generation = continuation.generation;
				const activeCore = await configuredCore(signal);
				if (sameEndpoint(activeCore.endpoint, params.to)) throw new TaskProtocolError("TASK_TARGET_SELF", "cannot send a task to this endpoint", { retryable: false });
				const bind = (taskId: string) => {
					if (!params.continuation) return undefined;
					// Never acquire a successor core to bind an admitted task.
					if (generation !== continuation.generation) return { bound: false, error: "CONTINUATION_RETIRED" };
					return continuation.bind(activeCore, taskId, params.continuation);
				};
				let sent: { taskId: string };
				try {
					sent = await activeCore.createTask({ target: params.to, task: params.task, timeoutMs: params.timeoutMs ?? DEFAULT_TASK_TIMEOUT_MS, onAdmitted: lostTasks.admitted }, signal);
				} catch (error) {
					// The outbox can deliver this same assignment later without another tool call.
					if (error instanceof TaskAssignmentDeliveryError && params.continuation) {
						return taskError(error, { taskId: error.taskId, effect: "assignment admitted", continuation: await bind(error.taskId) });
					}
					throw error;
				}
				lostTasks.replaced(params.to);
				void requestRefresh();
				const linked = params.continuation ? await bind(sent.taskId) : undefined;
				return toolResult(linked ? { ...sent, continuation: linked } : sent, `## task accepted\n- task: \`${sent.taskId}\`\n- target: \`${params.to.relay}/${params.to.id}\`\n- delivery: relay acceptance only`);
			} catch (error) { return taskError(error); }
		},
	}));
	tools.push(defineTool({
		name: "agent_task_status", label: "Task Status",
		description: `Read local endpoint-owned task state without its event history; status is unavailable while its origin is offline. The task origin pages its task messages (worker progress, questions, answers) in order with messageLimit and messagesAfter: complete messages only, at most ${STATUS_MESSAGE_PAGE_MAX} per page and fewer when a page would exceed ${STATUS_MESSAGE_PAGE_MAX_UNITS} UTF-16 units; a single larger message is returned whole on its own page.`,
		parameters: StatusParams,
		async execute(_id, params, signal, _onUpdate, context) {
			try {
				const activeCore = await configuredCore(signal);
				const task = activeCore.getTask(params.taskId);
				if (!task) return taskError(new TaskProtocolError("UNKNOWN_TASK", `unknown task: ${params.taskId}`, { retryable: false }));
				const isOrigin = sameEndpoint(task.origin, activeCore.endpoint);
				const paging = params.messagesAfter !== undefined || params.messageLimit !== undefined;
				if (paging && !isOrigin) return taskError(new TaskProtocolError("TASK_MESSAGES_ORIGIN_ONLY", `task messages are paged by the task origin; the receiver reads them in task mail: ${task.taskId}`, { retryable: false }));
				const page = paging ? messagePage(task, params.messagesAfter, params.messageLimit ?? STATUS_MESSAGE_PAGE_DEFAULT) : undefined;
				const deliveryEvidence = taskDeliveryEvidence(task);
				const details = statusDetails(task, params.includeTask === true);
				let assignment = "";
				if (params.includeTask === true) {
					assignment = isOrigin || task.status !== "active" ? assignmentText(task) : receiverAssignment(activeCore, task, context);
				}
				const countText = isOrigin && details.messageCount > 0 ? `\n- messages: ${details.messageCount} (page with messageLimit and messagesAfter)` : "";
				lostTasks.outcomeShown(activeCore, task.taskId);
				const linked = continuation.status(task.taskId);
				return toolResult({ ...details, deliveryEvidence, ...(linked && { continuation: linked }), ...(page && { messages: page.details }) },
					`## task status\n- task: \`${task.taskId}\`\n- status: ${task.status}${assignment}${deliveryEvidenceText(deliveryEvidence)}${countText}${page?.text ?? ""}`);
			} catch (error) { return taskError(error); }
		},
	}));
	tools.push(defineTool({
		name: "agent_task_wait", label: "Wait Agent Task", description: "Wait for a locally-known endpoint-owned task to reach a terminal state.", parameters: WaitParams,
		async execute(_id, params, signal, onUpdate) {
			const deadline = Date.now() + (params.timeoutMs ?? DEFAULT_TASK_TIMEOUT_MS);
			try {
				// Fetching belongs to the background cadence; the wait re-checks local state on store changes or backoff.
				void requestRefresh();
				for (let backoff = WAIT_BACKOFF_INITIAL_MS; ; backoff = Math.min(backoff * 2, WAIT_BACKOFF_MAX_MS)) {
					// Resolve the core each round so a relay-loss replacement is re-subscribed.
					const activeCore = await configuredCore(signal);
					const task = activeCore.getTask(params.taskId);
					if (!task) return taskError(new TaskProtocolError("UNKNOWN_TASK", `unknown task: ${params.taskId}`, { retryable: false }));
					if (terminal(task.status)) {
						lostTasks.outcomeShown(activeCore, task.taskId);
						return toolResult(task, `## task status\n- task: \`${task.taskId}\`\n- status: ${task.status}`);
					}
					if (Date.now() >= deadline) return toolResult({ taskId: params.taskId, status: task.status }, `## task wait\n- task: \`${params.taskId}\`\n- status: ${task.status}\n- wait timed out`);
					onUpdate?.({ content: [{ type: "text", text: `waiting for ${params.taskId}...` }], details: {} });
					await abortableSleep(Math.max(1, Math.min(backoff, deadline - Date.now())), signal, () => new Error("task wait was cancelled"), (wake) => activeCore.onChange(wake));
				}
			} catch (error) { return taskError(error); }
		},
	}));
	tools.push(defineTool({
		name: "agent_task_inbox", label: "Task Inbox", description: "Process deliveries and list active tasks and unacknowledged terminal tasks you originated. This does not acknowledge tasks.", parameters: InboxParams,
		async execute(_id, params, signal, _onUpdate, context) {
			try {
				await refreshInbox(signal);
				const activeCore = await configuredCore(signal);
				const records = activeCore.listTasks();
				const tasks = params.all === true ? records : records.filter(task => task.status === "active"
					|| (sameEndpoint(task.origin, activeCore.endpoint) && !task.events.some(event => event.type === "task.parent_acknowledged")));
				for (const task of tasks) lostTasks.outcomeShown(activeCore, task.taskId);
				const hint = tasks.length < records.length ? "\nHINT: use all: true to show the full inbox history." : "";
				return toolResult({ tasks }, `## task inbox\n${tasks.map((task) => `- \`${task.taskId}\`: ${task.status}${receiverAssignment(activeCore, task, context)}`).join("\n") || "- empty"}${hint}`);
			} catch (error) { return taskError(error); }
		},
	}));
	tools.push(defineTool({
		name: "agent_task_message", label: "Message Agent Task", description: "Record a message intent in this lifetime before relay submission.", parameters: MessageParams,
		async execute(_id, params, signal) { try { await (await configuredCore(signal)).submitIntent({ taskId: params.taskId, type: `task.${params.type}`, payload: { message: params.message } }, signal); void requestRefresh(); return toolResult({ taskId: params.taskId }, `## task ${params.type}\n- task: \`${params.taskId}\``); } catch (error) { return taskError(error); } },
	}));
	tools.push(defineTool({
		name: "agent_task_cancel", label: "Cancel Agent Task", description: "Record cancellation in this lifetime before relay submission.", parameters: TaskIdParams,
		async execute(_id, params, signal) {
			try {
				const activeCore = await configuredCore(signal);
				try {
					const cancelling = activeCore.submitIntent({ taskId: params.taskId, type: "task.cancelled", payload: {} }, signal);
					// The origin commits its decision before delivery starts, so a reload during delivery keeps it.
					lostTasks.outcomeShown(activeCore, params.taskId);
					await cancelling;
					void requestRefresh();
					return toolResult({ taskId: params.taskId }, `## task cancellation requested\n- task: \`${params.taskId}\``);
				} catch (error) {
					return blockedCancellationResult(activeCore, params.taskId, error) ?? taskError(error);
				}
			} catch (error) { return taskError(error); }
		},
	}));
	tools.push(defineTool({
		name: "agent_task_ack", label: "Acknowledge Agent Task", description: "Record parent acknowledgement as an origin-owned logical event.", parameters: TaskIdParams,
		async execute(_id, { taskId }, signal) {
			try {
				const activeCore = await configuredCore(signal);
				const generation = continuation.generation;
				const linked = continuation.has(taskId);
				try {
					const acknowledging = activeCore.acknowledgeParent(taskId, signal);
					lostTasks.outcomeShown(activeCore, taskId);
					await acknowledging;
				} catch (error) {
					// Delivery to the worker may fail after the origin has committed the ACK.
					if (!linked || generation !== continuation.generation) throw error;
					if (!hasOriginAcknowledgement(activeCore, taskId)) throw error;
					return taskError(error, { taskId, effect: "origin ACK recorded", continuation: await continuation.consume(activeCore, taskId) });
				}
				void requestRefresh();
				const result = linked && generation === continuation.generation ? await continuation.consume(activeCore, taskId) : undefined;
				return toolResult({ taskId, ...(result && { continuation: result }) }, `## task acknowledged\n- task: \`${taskId}\``);
			} catch (error) { return taskError(error); }
		},
	}));
	tools.push(defineTool({
		name: "agent_task_done", label: "Complete Agent Task", description: "Record a terminal intent in this lifetime before relay submission.", parameters: DoneParams,
		async execute(_id, params, signal) {
			try {
				const activeCore = await configuredCore(signal);
				let submission: SubmitIntentOutcome | undefined;
				try {
					const input: SubmitIntentInput = { taskId: params.taskId, type: `task.${params.status}`, payload: { summary: params.summary, ...(params.result === undefined ? {} : { result: params.result }), ...(params.error === undefined ? {} : { error: params.error }), ...(params.artifacts === undefined ? {} : { artifacts: params.artifacts }) } };
					const submitting = activeCore.submitIntentWithOutcome ? activeCore.submitIntentWithOutcome(input, signal) : activeCore.submitIntent(input, signal).then(() => undefined);
					lostTasks.outcomeShown(activeCore, params.taskId);
					submission = await submitting;
				} catch (error) {
					return blockedDoneResult(activeCore, params.taskId, params.status, error) ?? taskError(error);
				}
				void requestRefresh();
				const task = activeCore.getTask(params.taskId);
				if (!task) return taskError(new TaskProtocolError("UNKNOWN_TASK", `unknown task: ${params.taskId}`, { retryable: false }));
				if (submission?.authority === "origin" && submission.canonicalEvent.type === "task.late_terminal") {
					return {
						...toolResult({ taskId: params.taskId, requestedStatus: params.status, observedCanonicalStatus: task.status, canonicalEvent: submission.canonicalEvent }, `## canonical late terminal recorded\n- task: \`${params.taskId}\`\n- requested status: ${params.status}\n- canonical status remains: ${task.status}\n- ${params.summary}`),
						terminate: true,
					};
				}
				if (submission?.authority === "origin" && task.status === params.status) {
					return {
						...toolResult({ taskId: params.taskId, requestedStatus: params.status, observedCanonicalStatus: task.status, canonicalCompletion: { state: "confirmed", status: task.status } }, `## task ${task.status}\n- task: \`${params.taskId}\`\n- canonical status: ${task.status}\n- ${params.summary}`),
						terminate: true,
					};
				}
				const deliveryOutcome = task.terminalDelivery.state === "accepted" ? "accepted" : "recorded";
				const result = toolResult({ taskId: params.taskId, requestedStatus: params.status, observedCanonicalStatus: task.status, terminalDelivery: task.terminalDelivery }, `## terminal intent ${deliveryOutcome}\n- task: \`${params.taskId}\`\n- requested status: ${params.status}\n- observed canonical status: ${task.status}\n- ${params.summary}`);
				return task.terminalDelivery.state === "accepted" || terminal(task.status) ? { ...result, terminate: true } : result;
			} catch (error) { return taskError(error); }
		},
	}));
	return { lifecycle, tools };
}

export function createSingleFlightInboxRefresh<TValue>(refresh: (signal?: AbortSignal) => Promise<TValue>): (signal?: AbortSignal) => Promise<TValue> {
	let inFlight: Promise<TValue> | undefined;
	return (signal): Promise<TValue> => {
		if (inFlight) return inFlight;
		const current = refresh(signal).finally(() => {
			if (inFlight === current) inFlight = undefined;
		});
		inFlight = current;
		return current;
	};
}

interface TaskDeliveryEvidence {
	readonly receiverReceipt: "not_confirmed" | "confirmed";
	readonly piInsertion: "not_confirmed" | "blocked" | "confirmed";
	readonly wakeAcceptance: "not_confirmed" | "pending" | "confirmed";
	readonly modelExecution: "not_evidenced";
}

/**
 * Archives passive telemetry outside model context, then presents actionable events with one follow-up wake.
 * Like task mail, events wait while the host is busy or holds pending messages; they never steer an active turn.
 * A `done` event is archived like other telemetry; one from the worker of a lost open task is also presented, once.
 * The entry details carry no task id, so task entry evidence ignores them.
 */
function presentChildEvents(host: AgentTaskHost, context: AgentTaskRuntimeContext, queue: ChildEventQueue | undefined, lostTasks: LostTasks): void {
	for (const diagnostic of queue?.takeDiagnostics() ?? []) context.ui.notify(diagnostic, "warning");
	const records = queue?.takeRecords();
	if (records && records.events.length > 0) {
		const lostTaskChecks = lostTasks.inspect(records.events);
		host.appendEntry(CHILD_EVENTS_RECORD_CUSTOM_TYPE, lostTaskChecks.length > 0 ? { ...records, lostTaskChecks } : records);
	}
	// Check only actionable work before isIdle(): the Claude host requests a pointer there.
	if ((!queue?.hasEvents() && !lostTasks.hasSignal()) || context.hasPendingMessages() || !context.isIdle()) return;
	const actionable = queue?.takeEvents(), signal = lostTasks.takeSignal();
	const batch = { events: [...actionable?.events ?? [], ...signal?.events ?? []], dropped: actionable?.dropped ?? 0 };
	const details = { childEvents: batch.events.map((event) => ({ eventId: event.eventId, childSessionId: event.childSessionId, event: event.event })), dropped: batch.dropped, ...(signal && { lostTaskIds: signal.lostTaskIds }) };
	const content = renderChildEvents(batch);
	host.sendMessage({ customType: CHILD_EVENTS_CUSTOM_TYPE, content: signal ? `${content}\n\n${signal.text}` : content, display: true, details }, { triggerTurn: false });
	host.sendMessage({ customType: CHILD_EVENTS_WAKE_CUSTOM_TYPE, content: CHILD_EVENTS_WAKE_TEXT, display: false, details }, { triggerTurn: true, deliverAs: "followUp" });
}

function taskDeliveryEvidence(task: TaskSnapshot): TaskDeliveryEvidence {
	let receiverReceipt: TaskDeliveryEvidence["receiverReceipt"] = "not_confirmed";
	let piInsertion: TaskDeliveryEvidence["piInsertion"] = "not_confirmed";
	let wakeAcceptance: TaskDeliveryEvidence["wakeAcceptance"] = "not_confirmed";
	// After a reassignment, evidence describes the latest assignment.
	const assignmentEventId = task.events.findLast((event) => ASSIGNMENT_EVENTS.has(event.type))?.eventId;
	for (const event of task.events) {
		if (event.type !== "task.delivery_receipt" || event.payload.eventId !== assignmentEventId) continue;
		if (event.payload.stage === TaskDeliveryStage.receiverRecorded) receiverReceipt = "confirmed";
		if (event.payload.stage === TaskDeliveryStage.piInsertion && event.payload.state === TaskDeliveryEvidenceState.blocked) piInsertion = "blocked";
		if (event.payload.stage === TaskDeliveryStage.piInserted || event.payload.stage === undefined) {
			receiverReceipt = "confirmed";
			piInsertion = "confirmed";
		}
		// Legacy v0.1.15 receivers still send wake_requested; current receivers send only the highest stage.
		if (event.payload.stage === TaskDeliveryStage.wakeRequested) wakeAcceptance = "pending";
		if (event.payload.stage === TaskDeliveryStage.wakeAccepted) {
			receiverReceipt = "confirmed";
			piInsertion = "confirmed";
			wakeAcceptance = "confirmed";
		}
	}
	return { receiverReceipt, piInsertion, wakeAcceptance, modelExecution: "not_evidenced" };
}

function deliveryEvidenceText(evidence: TaskDeliveryEvidence): string {
	const insertion = evidence.piInsertion === "blocked" ? "blocked; retryable" : evidence.piInsertion;
	return `\n- receiver receipt (RAM): ${evidence.receiverReceipt}\n- Pi insertion: ${insertion}\n- wake acceptance: ${evidence.wakeAcceptance}\n- model execution: ${evidence.modelExecution}`;
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value !== null && typeof value === "object" && !Array.isArray(value);
}

function toolResult(details: unknown, markdown: string): AgentTaskToolResult {
	if (isRecord(details) && details.continuation) markdown += `\n- continuation: ${JSON.stringify(details.continuation)}`;
	return { content: [{ type: "text", text: markdown }], details };
}

function taskError(error: unknown, recorded?: { taskId: string; effect: "assignment admitted" | "origin ACK recorded"; continuation?: object }): AgentTaskToolResult {
	const message = error instanceof Error ? error.message : "task operation failed";
	const protocol = error instanceof TaskProtocolError ? error : undefined;
	return toolResult({
		...protocol?.details,
		error: { code: protocol?.code ?? "TASK_ERROR", message, retryable: protocol?.retryable ?? true },
		...(recorded && { taskId: recorded.taskId, continuation: recorded.continuation }),
	}, `## task error\n- ${message}` + (recorded ? `\n- ${recorded.effect}: \`${recorded.taskId}\`; relay delivery not confirmed` : ""));
}

function blockedCancellationResult(core: TaskCore, taskId: string, error: unknown): AgentTaskToolResult | undefined {
	if (!(error instanceof TaskOutboxDeliveryError) || error.details?.taskId !== taskId) return undefined;
	const task = core.getTask(taskId);
	const warning = task === undefined ? undefined : blockedDeliveryWarning(error, task.target);
	if (task?.status !== "cancelled" || !sameEndpoint(task.origin, core.endpoint) || warning === undefined) return undefined;
	return toolResult({ taskId, status: "cancelled", warnings: [warning] }, `## task cancelled\n- task: \`${taskId}\`\n- canonical status: cancelled\n- target delivery: blocked; receiver incorporation not confirmed`);
}

function blockedDoneResult(core: TaskCore, taskId: string, requestedStatus: string, error: unknown): AgentTaskToolResult | undefined {
	if (!(error instanceof TaskOutboxDeliveryError)) return undefined;
	const task = core.getTask(taskId);
	if (task === undefined) return undefined;
	if (!sameEndpoint(task.origin, core.endpoint) && task.terminalDelivery.state === "delivery_blocked" && task.terminalDelivery.intentType === `task.${requestedStatus}`) {
		return toolResult({
			taskId,
			status: task.status,
			terminalDelivery: task.terminalDelivery,
			error: { code: error.code, message: error.message, retryable: error.retryable },
		}, `## terminal intent delivery blocked\n- task: \`${taskId}\`\n- canonical status: ${task.status}\n- canonical completion not confirmed; retry remains allowed`);
	}
	const warning = blockedDeliveryWarning(error, task.target);
	if (!sameEndpoint(task.origin, core.endpoint) || task.status !== requestedStatus || warning === undefined) return undefined;
	return {
		...toolResult({ taskId, status: task.status, warnings: [warning] }, `## task ${task.status}\n- task: \`${taskId}\`\n- canonical status: ${task.status}\n- target delivery: blocked; receiver incorporation not confirmed`),
		terminate: true,
	};
}

function blockedDeliveryWarning(error: TaskOutboxDeliveryError, target: TaskEndpoint): Readonly<Record<string, unknown>> | undefined {
	if (error.code !== TARGET_NOT_REGISTERED_CODE || error.retryable) return undefined;
	const details = { ...error.details };
	delete details.taskId;
	delete details.envelopeId;
	delete details.target;
	delete details.blockedAt;
	return { code: error.code, message: error.message, retryable: false, delivery: "blocked", target, details };
}

/**
 * Status-line text for a failed refresh. Actionable relay-state labels come first; otherwise
 * `tasks: <class> (<CODE>) on <operation>` when the failed relay operation is known.
 */
export function outboxFailureStatus(error: unknown): string {
	if (error instanceof TaskProtocolError) {
		if (RELAY_LOSS_CODES.has(error.code)) return "tasks: relay state lost; rebinding automatically";
		if (error.code === "RELAY_PROFILE_REQUIRED") return "tasks: compatible memory-owned relay required";
		if (error.code === "RELAY_AUTH_REQUIRED") return "tasks: Wolfpack authentication required";
		const operation = error.details?.operation;
		if (typeof operation === "string") return `tasks: ${taskErrorClass(error.code)} (${error.code}) on ${operation}`;
	}
	return error instanceof TaskOutboxDeliveryError && isBlockedOutboxDeliveryCode(error.code) ? "tasks: outbox degraded" : "tasks: relay unavailable";
}

function isRelayLoss(error: unknown): error is TaskProtocolError {
	return error instanceof TaskProtocolError && RELAY_LOSS_CODES.has(error.code);
}

function terminal(status: string): boolean {
	return Object.values(TASK_EVENT_TYPES).some(type => type.status === status);
}

function receiverAssignment(core: TaskCore, task: TaskSnapshot, context: Pick<AgentTaskRuntimeContext, "sessionManager">): string {
	if (task.status !== "active" || sameEndpoint(task.origin, core.endpoint) || !sameEndpoint(task.target, core.endpoint)) return "";
	const incorporated = taskEntryEvidence(context.sessionManager).incorporated.get(task.taskId);
	if (!task.events.some((event) => ASSIGNMENT_EVENTS.has(event.type) && sameEndpoint(event.target, core.endpoint) && incorporated?.has(event.eventId) === true)) return "";
	return assignmentText(task);
}

function assignmentText(task: TaskSnapshot): string {
	return `\n\n## task assignment\n${task.task}`;
}

/** Status details: lifecycle and delivery fields plus the canonical terminal event, never the event history. */
function statusDetails(task: TaskSnapshot, includeTask: boolean) {
	const { events, task: assignment, ...record } = task;
	const terminalEvent = events.find((event) => TASK_EVENT_TYPES[event.type]?.terminal === true && event.type === `task.${task.status}`);
	return { ...record, ...(includeTask && { task: assignment }), messageCount: events.filter(isTaskMessage).length, ...(terminalEvent && { terminal: terminalEvent }) };
}

function isTaskMessage(event: TaskEvent): boolean {
	return TASK_EVENT_TYPES[event.type]?.conversational === true;
}

/**
 * One page of task messages in event order, after an exclusive cursor. The origin archives worker progress without a
 * wake, so this is how its model reads progress: Pi passes only tool content to the model, so message text goes in the
 * text and the structured page carries metadata only. A page holds complete messages, at least one when any remain.
 */
function messagePage(task: TaskSnapshot, after: string | undefined, limit: number) {
	const messages = task.events.filter(isTaskMessage);
	const start = after === undefined ? 0 : messages.findIndex((event) => event.eventId === after) + 1;
	if (start === 0 && after !== undefined) throw new TaskProtocolError("UNKNOWN_MESSAGE_CURSOR", `unknown message cursor for task ${task.taskId}: ${after}`, { retryable: false });
	const items: TaskEvent[] = [], lines: string[] = [];
	let units = 0;
	for (const event of messages.slice(start, start + limit)) {
		const message = typeof event.payload.message === "string" ? event.payload.message : "";
		const line = `- \`${event.eventId}\` ${event.type.slice("task.".length)} from \`${event.source.relay}/${event.source.id}\`: ${message}`;
		if (items.length > 0 && units + line.length > STATUS_MESSAGE_PAGE_MAX_UNITS) break;
		units += line.length;
		items.push(event); lines.push(line);
	}
	const remaining = messages.length - start - items.length;
	const nextAfter = remaining > 0 ? items.at(-1)?.eventId : undefined;
	const position = after === undefined ? "from the start" : `after \`${after}\``;
	const text = items.length === 0
		? `\n\n## task messages\n- no messages ${position}`
		: `\n\n## task messages (${items.length} ${position}; ${remaining} remaining)\n${lines.join("\n")}${nextAfter ? `\n- next page: messagesAfter \`${nextAfter}\`` : ""}`;
	return {
		text,
		details: {
			...(after !== undefined && { after }),
			items: items.map((event) => ({ eventId: event.eventId, type: event.type, source: event.source, occurredAt: event.occurredAt })),
			remaining,
			...(nextAfter !== undefined && { nextAfter }),
		},
	};
}

function sameEndpoint(left: TaskEndpoint, right: TaskEndpoint): boolean {
	return left.relay === right.relay && left.id === right.id;
}
