/**
 * Claude Code names shared by the adapter, plugin manifests, hooks and tests.
 */
export const CLAUDE_PLUGIN = Object.freeze({
	marketplace: "wolfpack-tasks",
	plugin: "wolfpack-tasks",
	/** Marketplace-relative plugin root. */
	pluginSource: "./claude-plugin",
	/** `mcpServers` key in the plugin manifest. */
	serverKey: "tasks",
	serverName: "wolfpack-tasks",
	hookServer: "plugin:wolfpack-tasks:tasks",
	/** Hook-only tool; model calls are rejected. */
	lifecycleTool: "lifecycle",
	skill: "wolfpack-task-delegation",
	/** Plugin-root-relative bundle path. */
	bundle: "dist/server.mjs",
	channelMethod: "notifications/claude/channel",
	channelCapability: "claude/channel",
	/** The only channel content; task payloads are returned by agent_task_inbox, never pushed. */
	pointer: "wolfpack task mail: call agent_task_inbox",
	/** Claude Code `_meta` key on model tool calls; hook-originated calls do not carry it. */
	toolUseMeta: "claudecode/toolUseId",
	/** Client protocol versions below this date are echoed; others are answered with the fallback version. */
	protocolCeiling: "2026-07-28",
	fallbackProtocolVersion: "2025-11-25",
	/** State-directory-relative status file directory. */
	statusDirectory: "wolfpack-tasks/claude",
});
