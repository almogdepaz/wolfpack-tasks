/** Worker launch selects polling cadence and finished-task mail handling, never permissions. */
export function taskWorkerModeEnabled(env: Readonly<Record<string, string | undefined>> = process.env): boolean {
	return env.WOLFPACK_TASK_WORKER === "1";
}
