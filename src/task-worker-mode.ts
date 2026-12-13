/** Stable public reason prefix for every worker-gate denial. */
export const WORKER_GATE_DENIAL_CODE = "WOLFPACK_TASK_WORKER_ASSIGNMENT_REQUIRED";

export function taskWorkerModeEnabled(env: Readonly<Record<string, string | undefined>> = process.env): boolean {
	return env.WOLFPACK_TASK_WORKER === "1";
}
