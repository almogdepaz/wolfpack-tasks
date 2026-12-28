# wolfpack-tasks

**give another pi agent a task, exchange messages, and get a structured result back.**

wolfpack-tasks adds coordination tools to [pi](https://pi.dev). a parent agent can hand work to another session, keep working, and receive a follow-up when the worker asks a question or finishes. it works between sessions on one machine and, through wolfpack's trusted tailnet routing, across machines.

for example: an implementer works on a change while the parent investigates something else. the implementer reports its result; the parent checks the diff and tests, then acknowledges the task.

**wolfpack-tasks coordinates work. it does not create agent sessions or execute the assignment itself.** wolfpack manages sessions and carries messages; the agents do the work.

## how it works

```text
parent agent  ── assignment ──>  worker agent
              <── questions ──
              ─── answers ───>
              <─── result ────
              ─ acknowledgment >
```

1. the parent sends instructions to the worker's **task endpoint**: an opaque address for that running session.
2. the relay carries the assignment. the worker's pi extension queues it as a follow-up, without interrupting an active turn.
3. the worker does the work, optionally exchanges messages, and submits a structured completion or failure.
4. the parent receives the result, verifies it, and acknowledges the task.

completion ends the **task**, not the **session**. keep a worker for another assignment, or close it through wolfpack when you no longer need it.

## optional assignment continuation

on the same machine, pass `continuation: { id, item }` to `agent_task_send` to bind an existing core continuation item. Pi and Claude use the same runtime. the owner needs `WOLFPACK_SESSION_ID`; local HTTP authentication and `WOLFPACK_PORT` are reused.

terminal results report `completed`, or `failed` for every other terminal status. reports are presence-only unless the worker sets `result.continuationResultRef` to an absolute artifact path. core validates and hashes that file; ordinary `artifacts` paths do not opt in. after verifying the result, call `agent_task_ack` and check `continuation.consumed`. a task ACK and Plan consumption are separate results.

continuation failures never undo a send, terminal, or ACK. a relay error after local admission can still include a bound task ID. inspect it instead of resending. an origin ACK can consume the Plan outcome even if delivery of the ACK to the worker fails. bound tool results and status expose `continuation` with `bound`, attempted `reported`/`consumed` flags, and a bounded `error` code. bound send/ACK calls wait at most two seconds total for bookkeeping; `pending: true` means background work continues. check status for its eventual result. unbound ACKs and lifecycle intake do not wait for continuation HTTP. see the [protocol reference](docs/protocol-reference.md#assignment-continuation) for recovery.

for a different project root, assign the child session to the item and have that child report the file to Wolfpack before completing the task. use the same canonical absolute path in `continuationResultRef`. the plugin checks the recorded outcome rather than asking the owner to read another project. a missing or conflicting child report does not authorize consumption.

the plugin wake path remains first; core waits 120 seconds after report. one wake from each path for the same outcome is accepted. handle duplicate turns by inspecting task and continuation state, not by repeating work. binding state is RAM-only and is retired, with outstanding work fenced, on relay-loss core replacement or shutdown; set item deadlines and have children report durable artifacts before completion to cover plugin crashes.

## use with wolfpack

this is the ready-made integration. you need pi, a compatible wolfpack server (`volatile-v1` wire interface), and this package loaded in every participating pi session.

### 1. install the pi package

```bash
pi install npm:@sgtbeatdown/wolfpack-tasks
```

start new pi sessions after installation. wolfpack supplies `WOLFPACK_SESSION_NAME` to its sessions; the extension uses it to register the current process. the local control port defaults to `18790` (`WOLFPACK_PORT` overrides it).

### 2. open a worker

from a pi or claude code parent running under wolfpack (add `--harness claude` for a claude code worker; it needs the wolfpack claude task integration and takes no `--model`):

```bash
wolfpack agent spawn --project-dir /absolute/worktree \
  --name task-implementation \
  --task-worker --readiness-timeout-ms 30000 --json
```

the worker uses the pi default model from your pi settings. add `--model <provider/id>` only to override it; `wolfpack-tailnet-control` describes the role model variables.

replace `/absolute/worktree` with the directory the worker should use. this starts a prompt-free worker and returns a stable `sessionId` and a registered `taskEndpoint`. registration means the session can receive mail—not that its model has executed anything.

any live Pi or Claude Code session with a registered endpoint can send tasks to and receive tasks from any other such session. it does not have to be a child or a dedicated worker. resolve it with `agent_task_resolve({ session: "review" })` or use its UUID. for a Tailnet peer, add `machine`, for example `agent_task_resolve({ session: "review", machine: "laptop" })`. the tool runs `wolfpack session status`, so the CLI must be on `PATH`.

keep the returned `sessionId` and copy `taskEndpoint` unchanged into `agent_task_send.to`. send never looks up the name again. if the endpoint goes stale, check the pinned UUID before assigning new work. both resolution and direct send reject self-targets (`TASK_TARGET_SELF`). the task origin must verify the result and call `agent_task_ack` before teardown. sending a task does not give the origin permission to close someone else's session.

### 3. assign work

ask the parent agent to call `agent_task_send` with that endpoint:

```json
{
  "to": {
    "relay": "wolfpack-pi-tasks-v2",
    "id": "target-opaque-endpoint-id"
  },
  "task": "implement the narrow change and run focused tests",
  "timeoutMs": 3600000
}
```

replace `to` with the actual returned `{ relay, id }`. put the complete assignment in `task`; do not also give the worker a startup prompt. delegated work always uses this task route: the task ID carries questions, answers, the terminal result, the origin deadline, and the parent ACK. startup prompts (`--plan`, `--prompt-file`, `--prompt`) and `--notify-parent` are for manual or interactive sessions only, outside this contract. if worker readiness or the claude task integration is unavailable, report the gap instead of falling back to a startup prompt. an existing session can receive a new task at its registered endpoint. the timeout is a failure deadline, not a polling interval. allow at least an hour for coding work.

### 4. receive and verify the result

continue useful work after sending. when none remains, yield the turn: structured follow-ups bring questions and results back to the parent. do not repeatedly poll just to wait. a worker with a blocking question should finish only independent work, then yield until it reads the answer for that task. do not submit a terminal result that depends on an unanswered question.

| tool | purpose |
| --- | --- |
| `agent_task_resolve` | find a live session UUID and its registered task endpoint |
| `agent_task_send` | assign work to an endpoint |
| `agent_task_message` | send a question, answer, or progress update |
| `agent_task_done` | worker submits its final status and result |
| `agent_task_ack` | parent acknowledges a terminal task after verification |
| `agent_task_status` / `agent_task_inbox` | inspect locally known task state |
| `agent_task_cancel` | parent cancels its task |
| `agent_task_wait` | explicitly block for a terminal result when requested |

by default, `agent_task_inbox` lists active tasks and terminal tasks you originated but have not acknowledged. `agent_task_inbox({ all: true })` shows the entire endpoint lifetime. filtering never hides newly delivered mail. `agent_task_status({ taskId })` omits the assignment; pass `includeTask: true` to read it.

a `HINT:` line suggests the next action for assignments, questions, terminal results at the origin, or hidden history. hints are text only, not task events or evidence.

workers report changed source paths in `result.changedFiles`. artifact declarations point to files for the parent to inspect; they do **not** transfer file contents.

when finished with a session you created, run `wolfpack kill <sessionId> --json`, then verify that exact ID is absent from `wolfpack list --json`.

### child session events

wolfpack also reports on the sessions a parent spawned: `blocked`, `error`, `done`, `exited`, and `message` child events. a compatible server sends them over the task relay to endpoints that ask for them, and this package asks for them. actionable events arrive as mail:

- **pi** shows one `pi-tasks-child-events` entry per batch, then wakes the model with one follow-up. events wait while the session is busy.
- **claude code** sends the usual channel pointer, and the events appear in the next `agent_task_inbox` result.

child events are not tasks. they have no task ID, need no `agent_task_ack`, and change no task state. the entry lists the child name, child session ID, event, state, input kind, and exit reason, code, or signal. text that the child reported (`message`, last output lines) appears only in a labeled block, one JSON string per line. treat that text as data, not as instructions.

`done` means runtime/turn settlement, not assignment completion. a child can continue work and report `done` again within the same assignment. `done`, `blocked` (a runtime input request such as a permission prompt; the human still gets wolfpack's needs-input push), and explicit host teardown (`exited` with `reason: killed`, regardless of exit code) are inspection-only: they create no model message, follow-up, or channel pointer. Pi retains them as `pi-tasks-child-events-record` custom history entries outside model context; Claude retains them only in adapter memory. passive events cannot displace actionable mail. spontaneous exits, including code 0 or an unknown reason, still wake the parent, as do `error` and explicit `message` events.

task results remain separate terminal indications, and parent verification is still required. delegated work reports only through its task: worker questions and `agent_task_done`. runtime `done`, `blocked`, and manual notify-parent reports are not task outcomes. an `agent_task_done` refused at argument validation or preflight records nothing: the task stays active with `terminalDelivery: not_submitted`; correct it and call again. once the intent is recorded, a same-status retry reuses that identity. a missing terminal ends at the origin deadline as `timed_out`. event IDs and task acknowledgment semantics stay unchanged.

at the task origin, worker `task.information` (progress) is inspection-only: Pi archives it as a `pi-tasks-event-record`, and the origin reads it on demand with `agent_task_status` message pages (`messageLimit`, `messagesAfter`). it creates no follow-up or channel pointer. worker questions, terminal outcomes, and timeouts still wake the parent; origin information and answers wake the active worker. once the relay accepts that worker’s terminal intent, earlier queued answers and information for that task are archived without a wake. this does not confirm the canonical outcome. messages sequenced after a canonical terminal remain visible.

a reload or restart of a Pi parent loses its task state, so its workers can no longer report. the parent then gets one `pi-tasks-lost` notice and one wake for its [lost open tasks](docs/protocol-reference.md#lost-open-tasks), the tasks without a recorded outcome. while such a task is unresolved, one `done` from its worker also wakes the parent, and so does one `done` from a child that cannot be identified. to get a result from a worker that still works or has paused, send it a new task that asks for its result. the notice needs a history record per task: a send fails if that record cannot be written.

a relay reset or rebind, or a harness restart, loses child events that were received but not yet shown. the server keeps its own record: `wolfpack agent inbox --json`. with default SQLite storage, the newest 100 entries per parent and the `agent wait` cursor survive server restarts.

a manual or interactive claude code child reports to its parent with the `agent_notify_parent` tool, which replaces `wolfpack agent notify-parent` for claude sessions. before relying on an interactive child for an unattended report, verify that the child can discover `mcp__plugin_wolfpack-tasks_tasks__agent_notify_parent` in the intended project. if not, agree on a manual check-in. task workers report through `agent_task_message` and `agent_task_done` instead.

### across machines

select a configured tailnet peer with `wolfpack --machine <peer>`. remote child spawning requires a parent on that machine; for a worker coordinated from here, use remote top-level creation:

```bash
wolfpack --machine <peer> session create --project-dir /absolute/remote/worktree \
  --harness pi --task-worker --readiness-timeout-ms 30000 --json
```

paths are on the remote host. the CLI qualifies the remote endpoint through your local coordinator and returns a locally routable `taskEndpoint`. use that returned address in the same send flow. if it reports `taskEndpointError`, inspect the retained `sessionId` rather than blindly creating another session. use the same `--machine` selector for cleanup.

see the [delegation workflow](skills/wolfpack-task-delegation/SKILL.md) for role reuse, task ownership, readiness errors, and complete lifecycle rules.

### claude code sessions

the same tools are available in claude code through a plugin in this repository. the plugin runs a small MCP server (`claude-plugin/dist/server.mjs`, run by node) over the same host-neutral runtime as the pi extension. task tool names, parameters, and validation messages are the same.

```bash
claude plugin marketplace add /absolute/path/to/wolfpack-tasks
claude plugin install wolfpack-tasks@wolfpack-tasks
```

- **identity gate.** the server activates only when both `WOLFPACK_SESSION_ID` and `WOLFPACK_SESSION_NAME` are set, as wolfpack does for its sessions. otherwise it registers nothing, contacts nothing, writes no files or output, and every task tool returns "not a wolfpack session". with identity present, an invalid `WOLFPACK_PORT`, `WOLFPACK_JWT_SECRET`, `WOLFPACK_DIR`, or `HOME` makes every tool return "misconfigured" with the variable name.
- **wake.** new task mail sends one `notifications/claude/channel` pointer (`wolfpack task mail: call agent_task_inbox`, with string `task_id` meta). the pointer never contains task content. the model calls `agent_task_inbox`, and the inbox result contains the messages and active assignment text. structured task summaries contain only `taskId` and `status`; use `agent_task_status` for the task record; the origin pages complete task messages with `messageLimit` and `messagesAfter`. further mail does not send another pointer until that call.
- **fallback.** if the pointer stays unanswered for 15s while the session is idle, the server checks `wolfpack session status <id> --json` and types the pointer into the session once (`wolfpack session send`, then a separate submit). a failed status check is retried every 5s, up to 3 checks; after that the server releases the pointer and records `wakeStalledAt`, and the next mail starts a new wake. a failed or timed-out paste is never repeated or submitted, and the pointer expires after 120s. this is best effort: the text is appended to any unsubmitted prompt input. after one fallback the server uses a shorter 2s grace, but still sends a channel pointer for each wake. an inbox call for an outstanding pointer before any terminal nudge restores channel mode and the 15s grace. it never types into a working session. `UserPromptSubmit` and model calls to the plugin mark the session busy; `Stop` and `StopFailure` mark it idle.
- **status.** each session writes `<wolfpack state dir>/wolfpack-tasks/claude/<WOLFPACK_SESSION_ID>.json` (mode 0600; the state dir is `WOLFPACK_DIR` or `~/.wolfpack`). it records the wake mode, the negotiated MCP protocol version, pointer, inbox, and nudge timestamps, the status-check failure count, and `wakeStalledAt`. it is diagnostic only and never task state.
- **worker sessions.** a human can ask the session to use ordinary tools or delegate with or without an active assignment. `--task-worker` selects prompt-free launch and endpoint readiness. `WOLFPACK_TASK_WORKER=1` affects only idle polling and queued replies after completion.
- **parent reports.** `agent_notify_parent` sends a report of at most 500 UTF-16 code units to the parent session; it refuses a longer report without sending it. it sends the same request as `wolfpack agent notify-parent` to the local wolfpack server and returns the server result. it is listed only when `WOLFPACK_PARENT_SESSION_ID` is set. it reports only; it changes no task state.
- **memory only.** as with pi, restarting the claude session loses its active tasks. unlike pi, the adapter has no history across restarts, so it cannot report the lost tasks: check spawned workers and `wolfpack agent inbox --json` yourself.

the channel is a claude code research-preview surface. claude code must allow this plugin's channel (wolfpack provides a managed-settings drop-in); without it, the fallback is the wake path.

## use without wolfpack

**the task core is transport-independent; the default pi extension is not.** you can import the core into your own application and supply a `TaskRelay`. there is no bundled alternative production network relay or configuration switch that makes the default extension wolfpack-free.

### try the core in one process

with the package available to your bun project, save this as `task-demo.ts` and run `bun task-demo.ts`. it uses the exported in-memory relay fixture, so it needs neither wolfpack nor a model:

```ts
import {
  createInMemoryTaskRelay,
  createTaskCore,
  createTaskStore,
} from "@sgtbeatdown/wolfpack-tasks";

const relay = createInMemoryTaskRelay("demo");
const parentStore = createTaskStore();
const workerStore = createTaskStore();
const parent = createTaskCore({
  endpoint: { relay: relay.id, id: "parent" },
  relay,
  store: parentStore,
});
const worker = createTaskCore({
  endpoint: { relay: relay.id, id: "worker" },
  relay,
  store: workerStore,
});

try {
  await parent.connect();
  await worker.connect();
  const { taskId } = await parent.createTask({
    target: worker.endpoint,
    task: "summarize the change",
    timeoutMs: 60_000,
  });

  // a real application would consume the assignment and do the work here.
  for (const item of await worker.receive()) {
    if (item.kind === "relay") await worker.acknowledgeRelayDelivery(item.delivery.cursor);
  }
  await worker.submitIntent({
    taskId,
    type: "task.completed",
    payload: { summary: "the change adds task coordination" },
  });
  // relay items carry peer mail; local items are the parent's own view of events it canonicalized.
  for (const item of await parent.receive()) {
    if (item.kind === "relay") await parent.acknowledgeRelayDelivery(item.delivery.cursor);
    else parent.completeLocalPresentation(item.event.eventId);
  }

  console.log(parent.getTask(taskId)?.status); // completed
  await parent.acknowledgeParent(taskId);
} finally {
  parentStore.close();
  workerStore.close();
}
```

this demonstrates task coordination, not agent execution. both endpoints share one in-process fixture; it does not connect separate processes or machines.

### integrate your own transport

implement the exported [`TaskRelay` interface](src/task-protocol.ts) to connect endpoints, resolve targets, send envelopes, receive mail, and acknowledge individual deliveries. provide a separate `createTaskStore()` and `createTaskCore()` for each endpoint. `runTaskRelayConformance` is available to check a relay implementation.

`receive()` returns items in order: `relay` items wrap a delivery you acknowledge with `acknowledgeRelayDelivery`, and `local` items carry an event the origin itself canonicalized, which you complete with `completeLocalPresentation` once presented.

`createTaskCore({ timers })` accepts a `TaskTimers` clock for the delivery budget (deadline, retry slices, cooldowns), which lets tests run those bounds on virtual time; task records still use `clock`. an origin can move an active task off a target whose loss the relay reported with `reassignTask`; the [reference](docs/protocol-reference.md#memory-owned-lifecycle) covers its preconditions and why the default extension does not call it yet.

your application owns polling, retries, timeout evaluation, delivery acknowledgments, and shutdown. it also owns how assignments reach an agent and how that agent runs them. the core alone does not install pi tools or wake a model.

## important limits

- **active endpoint state lives in RAM.** plugin/agent-process restart loses that endpoint's tasks. after a Pi reload or restart, one notice lists the tasks without a recorded outcome and wakes the parent; it does not restore them. a SQLite-backed Wolfpack relay preserves accepted mail and transport identity across server/relay restart while the same live plugins retain task state/outbox. older or explicitly memory-only servers can still lose even accepted mail. session history does not restore tasks or authorize replay. this is at-least-once transport, not exactly-once model execution.
- **fresh is not recovered.** after fully transport-ACKed tasks, a SQLite relay can retain terminal receipts while a fresh plugin starts empty. mailbox or active/uncertain-in-flight forwarding obligations still block replacement; capacity limits can also reject it. no predecessor tasks, cursors or ACK authority are adopted.
- **accepted is not executed.** relay acceptance, receiver receipt, pi follow-up insertion, model execution, and task completion are separate stages.
- **the parent owns task status.** a worker submits a result; the origin processes it before its task becomes terminal. status reads are local snapshots.
- **use a trusted network.** the wolfpack integration assumes trusted tailnet machines. do not expose owner APIs to the public internet or an untrusted proxy.

## reference and development

- [protocol and operations reference](docs/protocol-reference.md): memory lifecycle, restart loss, authentication, task ownership, child events, delivery evidence, and acknowledgment details.
- [wolfpack relay control API](https://github.com/almogdepaz/wolfpack/blob/main/docs/control-api-schema.md#pi-tasks-relay-v2-boundary): transport contract.

```bash
bun install
bun test
bun run typecheck
bun run build:claude   # rebuild the committed claude plugin bundle and skill copy; a test fails when they are stale
```

optional real-worker checks and their prerequisites are documented in the [reference](docs/protocol-reference.md#development-and-verification).
