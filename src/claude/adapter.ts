import { createAgentTaskRuntime } from "../agent-task-runtime";
import type { AgentTaskHost, AgentTaskRuntime, AgentTaskRuntimeContext, AgentTaskToolDefinition, AgentTaskToolResult, ConfiguredCoreFactory } from "../agent-task-runtime";
import { createConfiguredTaskCore } from "../configured-task-core";
import type { TaskCore } from "../task-core";
import { TaskEnvelopeKind, TaskProtocolError } from "../task-protocol";
import type { TaskInboxItem } from "../task-core";
import { CLAUDE_PLUGIN } from "./constants";
import type { ClaudeEnvironment } from "./environment";
import { isRecord } from "./json-rpc";
import { NOTIFY_PARENT_LISTING, NOTIFY_PARENT_TOOL, notifyParent, notifyParentAvailable } from "./notify-parent";
import { createStatusFile } from "./status-file";
import type { ClaudeStatusFile } from "./status-file";
import { validateToolArguments } from "./validation";
import { createWakeController } from "./wake";
import type { CommandRunner } from "../wolfpack-command";
import type { WakeController, WakeTimers, WakeTiming } from "./wake";

export interface McpToolResult {
	readonly content: readonly { readonly type: "text"; readonly text: string }[];
	readonly structuredContent?: Record<string, unknown>;
	readonly isError?: true;
}

export interface McpToolListing {
	readonly name: string;
	readonly title: string;
	readonly description: string;
	readonly inputSchema: unknown;
	readonly _meta?: Record<string, unknown>;
}

export interface ClaudeTaskAdapterOptions {
	readonly environment: ClaudeEnvironment;
	/** The process environment, for local server auth. */
	readonly env: Readonly<Record<string, string | undefined>>;
	/** Test seam: the local server request of agent_notify_parent. */
	readonly fetch?: typeof fetch;
	/** Test seam: a fixed core instead of the configured Wolfpack transport. */
	readonly core?: TaskCore;
	readonly createCore?: ConfiguredCoreFactory;
	sendChannel(meta: Readonly<Record<string, string>>): void;
	readonly runCommand: CommandRunner;
	readonly timers: WakeTimers;
	readonly timing?: WakeTiming;
	readonly log: (message: string) => void;
}

export interface ClaudeTaskAdapter {
	readonly tools: readonly McpToolListing[];
	/** Channel capability is declared only for a ready Wolfpack session. */
	readonly channel: boolean;
	start(protocol: { readonly protocolVersion: string; readonly clientProtocolVersion: string | null }): Promise<void>;
	callTool(name: string, args: unknown, signal: AbortSignal): Promise<McpToolResult>;
	/** Hook endpoint: returns hook output text, empty for no decision. */
	hook(input: unknown): Promise<string>;
	shutdown(): Promise<void>;
}

interface InboxMessage { readonly text: string; readonly delivered: string }

const INBOX_TOOL = "agent_task_inbox";
/** Events the plugin's hooks/hooks.json sends to the lifecycle tool. */
export const LIFECYCLE_HOOK_EVENTS = Object.freeze(["prompt", "tool_batch", "stop", "stop_failure"] as const);
const LIFECYCLE_HOOK_FIELDS = Object.freeze(["session_id", "agent_id"] as const);

export function createClaudeTaskAdapter(options: ClaudeTaskAdapterOptions): ClaudeTaskAdapter {
	const environment = options.environment;
	if (environment.kind !== "ready") return inactiveAdapter(environment);

	const entries: unknown[] = [];
	const sessionManager = { getEntries: (): readonly unknown[] => entries };
	/** Model-visible messages inserted since the last inbox result. */
	const pendingMessages: InboxMessage[] = [];
	/**
	 * Non-triggering records (relay-loss notes) inserted outside a presentation. They wait for the next inbox
	 * result, request no pointer, and never count as pending, so they cannot hold back later triggering mail.
	 */
	const deferredMessages: InboxMessage[] = [];
	const notes: string[] = [];
	let presenting = false;
	let lastIntake: readonly TaskInboxItem[] = [];
	let status: ClaudeStatusFile | undefined;
	let wake: WakeController | undefined;
	let started = false;
	let closed = false;

	const pointerMeta = (details?: unknown): Record<string, string> => {
		if (isRecord(details) && typeof details.taskId === "string") return { task_id: details.taskId, ...(typeof details.eventId === "string" && { event_id: details.eventId }) };
		// Hint only: the first model-facing item of the latest intake.
		for (const item of lastIntake) {
			if (item.kind === "local") return { task_id: item.event.taskId, event_id: item.event.eventId };
			if (item.delivery.envelope.kind !== TaskEnvelopeKind.intent) return { task_id: item.delivery.envelope.taskId };
		}
		return {};
	};
	const requestPointer = (details?: unknown): void => { if (!presenting) wake?.requestPointer(pointerMeta(details)); };

	// Pi entry shapes, so the shared evidence index (incorporation, wakes, records) reads them unchanged.
	const host: AgentTaskHost = {
		sessionId: environment.sessionId, sessionName: environment.sessionName, runCommand: options.runCommand,
		sendMessage(message, delivery, deliveryText = message.content) {
			entries.push({ type: "custom_message", customType: message.customType, content: message.content, display: message.display, details: message.details });
			if (delivery.triggerTurn) requestPointer(message.details);
			else (presenting ? pendingMessages : deferredMessages).push({ text: message.content, delivered: deliveryText });
		},
		appendEntry(customType, data) { entries.push({ type: "custom", customType, data }); },
	};
	// Background refreshes are never idle: they hold model-visible mail and point at it. Only an inbox call presents.
	const context: AgentTaskRuntimeContext = {
		isIdle(): boolean {
			if (presenting) return true;
			requestPointer();
			return false;
		},
		hasPendingMessages: (): boolean => !presenting && pendingMessages.length > 0,
		sessionManager,
		ui: {
			setStatus(_key, text) { status?.update({ lastStatus: text ?? null }); },
			notify(message, type = "info") { notes.push(`${type}: ${message}`); },
			theme: { fg: (_color, text) => text },
		},
	};
	const observeIntake = (core: TaskCore): TaskCore => ({
		...core,
		async intakeInbox(signal, work) {
			const items = await core.intakeInbox(signal, work);
			lastIntake = items;
			return items;
		},
	});
	const createCore: ConfiguredCoreFactory = options.createCore ?? ((signal, rebind) => createConfiguredTaskCore({ sessionName: environment.sessionName, rebind }, signal));
	const runtime = options.core
		? createAgentTaskRuntime(host, observeIntake(options.core))
		: createAgentTaskRuntime(host, undefined, async (signal, rebind) => observeIntake(await createCore(signal, rebind)) as Awaited<ReturnType<ConfiguredCoreFactory>>);
	const tools = new Map(runtime.tools.map((tool) => [tool.name, tool]));

	const notifyAvailable = notifyParentAvailable(environment);
	const executeTool = async (name: string, args: unknown, signal: AbortSignal): Promise<McpToolResult> => {
		if (name === NOTIFY_PARENT_TOOL) {
			if (!notifyAvailable) return errorResult(`${NOTIFY_PARENT_TOOL} is not available: it requires WOLFPACK_PARENT_SESSION_ID`);
			wake?.activity("busy");
			return notifyParent(args, { environment, env: options.env, fetch: options.fetch ?? fetch, signal });
		}
		const tool = tools.get(name);
		if (!tool) return errorResult(`unknown tool ${JSON.stringify(name.slice(0, 64))}`);
		let params: unknown;
		try { params = validateToolArguments(name, tool.parameters, args ?? {}); } catch (error) { return errorResult(error instanceof Error ? error.message : String(error)); }
		// A model tool call means the session is working, even if the activity hooks are unavailable.
		wake?.activity("busy");
		try {
			if (name === INBOX_TOOL) return await runInbox(tool, params, signal);
			return mcpResult(await tool.execute(name, params as never, signal, undefined, context), []);
		} catch (error) {
			return errorResult(error instanceof Error ? error.message : String(error));
		}
	};

	let inboxQueue: Promise<unknown> = Promise.resolve();
	const runInbox = (tool: AgentTaskToolDefinition, params: unknown, signal: AbortSignal): Promise<McpToolResult> => {
		const run = inboxQueue.then(async (): Promise<McpToolResult> => {
			const pointed = wake?.pointerOutstanding === true;
			wake?.inboxCalled();
			presenting = true;
			try {
				let result = await tool.execute("inbox", params as never, signal, undefined, context);
				// A refresh already in flight may have held the pointed mail before presentation began; one more pass presents it.
				if (pointed && pendingMessages.length === 0 && !signal.aborted) result = await tool.execute("inbox", params as never, signal, undefined, context);
				const delivered = [...deferredMessages.splice(0), ...pendingMessages.splice(0)];
				const noted = notes.splice(0).map(text => ({ text, delivered: text }));
				return mcpResult(result, [...delivered, ...noted], true);
			} finally {
				presenting = false;
			}
		});
		inboxQueue = run.catch(() => undefined);
		return run;
	};

	return {
		tools: listing(runtime, true, notifyAvailable),
		channel: true,
		async start(protocol) {
			if (started || closed) return;
			started = true;
			const now = options.timers.now();
			status = createStatusFile(environment.statusPath, {
				sessionId: environment.sessionId, sessionName: environment.sessionName, pid: process.pid, wake: "channel",
				protocolVersion: protocol.protocolVersion, clientProtocolVersion: protocol.clientProtocolVersion, startedAt: now,
				lastPointerAt: null, lastInboxAt: null, lastNudgeAt: null, fallbackAt: null, lastNudgeError: null, statusFailures: 0, wakeStalledAt: null, lastStatus: null,
			}, options.timers.now, options.log);
			wake = createWakeController({
				sessionId: environment.sessionId,
				sendChannel: options.sendChannel,
				runCommand: options.runCommand,
				timers: options.timers,
				...(options.timing && { timing: options.timing }),
				onChange: (patch) => status?.update(patch),
			});
			await runtime.lifecycle.session_start({}, context);
		},
		callTool: executeTool,
		async hook(input) {
			if (!isRecord(input) || closed) return "";
			switch (input.event) {
				case "prompt":
					wake?.activity("busy");
					return "";
				case "tool_batch":
					void runtime.lifecycle.turn_end({}, context);
					return "";
				case "stop":
				case "stop_failure":
					wake?.activity("idle");
					if (started) void runtime.lifecycle.agent_end({}, context);
					return "";
				default:
					return "";
			}
		},
		async shutdown() {
			if (closed) return;
			closed = true;
			wake?.close();
			await runtime.lifecycle.session_shutdown({}, context);
		},
	};
}

/** No identity or a misconfiguration: the same tool list, no runtime start, no contact, no files. */
function inactiveAdapter(environment: Exclude<ClaudeEnvironment, { kind: "ready" }>): ClaudeTaskAdapter {
	const refuse = async (): Promise<never> => { throw new TaskProtocolError("RELAY_UNAVAILABLE", "task runtime is inactive", { retryable: false }); };
	const inert: AgentTaskHost = { sendMessage() { /* inactive */ }, appendEntry() { /* inactive */ } };
	const runtime = createAgentTaskRuntime(inert, undefined, refuse);
	const message = environment.kind === "inactive"
		? "not a wolfpack session: WOLFPACK_SESSION_ID and WOLFPACK_SESSION_NAME are required; task tools are unavailable"
		: `wolfpack tasks misconfigured: ${environment.variable} ${environment.reason}`;
	return {
		tools: listing(runtime, false, false),
		channel: false,
		async start() { /* inactive */ },
		async callTool() { return errorResult(message); },
		async hook() { return ""; },
		async shutdown() { /* inactive */ },
	};
}

function listing(runtime: AgentTaskRuntime, active: boolean, notify: boolean): McpToolListing[] {
	const tools: McpToolListing[] = runtime.tools.map((tool) => ({
		name: tool.name,
		title: tool.label,
		description: tool.description,
		inputSchema: JSON.parse(JSON.stringify(tool.parameters)) as unknown,
		// The pointer names agent_task_inbox, so it must not be deferred behind tool search in a live session.
		...(active && tool.name === INBOX_TOOL && { _meta: { "anthropic/alwaysLoad": true } }),
	}));
	if (notify) tools.push(NOTIFY_PARENT_LISTING);
	tools.push({
		name: CLAUDE_PLUGIN.lifecycleTool,
		title: "Task lifecycle hook endpoint",
		description: "Internal endpoint for this plugin's Claude Code hooks. Model calls are rejected.",
		inputSchema: {
			type: "object",
			additionalProperties: false,
			required: ["event"],
			properties: { event: { type: "string", enum: [...LIFECYCLE_HOOK_EVENTS] }, ...Object.fromEntries(LIFECYCLE_HOOK_FIELDS.map((key) => [key, { type: "string", maxLength: 256 }])) },
		},
		_meta: { "anthropic/alwaysLoad": false },
	});
	return tools;
}

function mcpResult(result: AgentTaskToolResult, mail: readonly InboxMessage[], inbox = false): McpToolResult {
	const details = isRecord(result.details) ? result.details : { value: result.details };
	// Inbox summaries must not duplicate full event histories; agent_task_status details omit the history too.
	const structured = inbox && Array.isArray(details.tasks)
		? { ...details, tasks: details.tasks.map((task) => isRecord(task) ? { taskId: task.taskId, status: task.status } : task) }
		: details;
	const isError = isRecord(details.error);
	return {
		content: [...mail.map(message => message.text), ...result.content.map((part) => part.text)].map((text) => ({ type: "text" as const, text })),
		structuredContent: mail.length > 0 ? { ...structured, delivered: mail.map(message => message.delivered) } : structured,
		...(isError && { isError: true as const }),
	};
}

function errorResult(text: string): McpToolResult {
	return { content: [{ type: "text", text }], isError: true };
}
