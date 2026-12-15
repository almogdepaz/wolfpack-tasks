import { execFile } from "node:child_process";

export interface CommandResult {
	readonly exitCode: number;
	readonly stdout: string;
	readonly stderr: string;
}

export type CommandRunner = (argv: readonly string[], options: { readonly timeoutMs: number; readonly maxBuffer?: number; readonly signal?: AbortSignal }) => Promise<CommandResult>;

/** Runs an argv array without a shell. A non-zero exit is a result, not an error: callers read stdout either way. */
export const runCommand: CommandRunner = (argv, options) => new Promise((resolve, reject) => {
	const [file, ...args] = argv;
	if (!file) { reject(new Error("empty command")); return; }
	execFile(file, args, { timeout: options.timeoutMs, maxBuffer: options.maxBuffer ?? 1024 * 1024, signal: options.signal, encoding: "utf8", windowsHide: true }, (error, stdout, stderr) => {
		if (error && typeof error.code !== "number") { reject(error); return; }
		resolve({ exitCode: error ? Number(error.code) : 0, stdout, stderr });
	});
});
