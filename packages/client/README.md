# @dungle-scrubs/tether-client

Public adapter API for external Tether participant runtimes.

Use this package from agents that live outside the Tether service. The package
owns WebSocket connection setup, replay, task claiming, claim refresh,
cancellation, task completion, task failure, and reconnect handling.

## Agent Shape

New agents usually provide only three pieces:

- Runtime identity and session configuration for `runParticipantRuntime`.
- A list of task `workKinds` the agent is allowed to claim.
- A `ParticipantTaskExecutor` containing the domain-specific work.

```ts
import { runParticipantRuntime, type ParticipantTaskExecutor } from "@dungle-scrubs/tether-client";

const executor: ParticipantTaskExecutor = async ({ signal, task }) => {
  if (signal.aborted) {
    throw new Error("Task cancelled");
  }
  const summary = `Handled ${task.taskId}`;
  return {
    output: summary,
    result: { summary },
  };
};

await runParticipantRuntime({
  afterSeq: 0,
  capabilities: { workKinds: ["example_work"] },
  claimRefreshMs: 5_000,
  displayName: "Example Agent",
  executor,
  instanceId: "inst_example",
  participantId: "part_example",
  runtimeKind: "example_agent",
  serviceUrl: "http://127.0.0.1:3025",
  sessionId: "sess_example",
  workKinds: ["example_work"],
});
```

When Tether runs with the default `AUTH_MODE=required`, pass `authToken` or set
`SERVICE_AUTH_TOKEN`. The package falls back to `TETHER_AUTH_TOKEN` only for
external consumers that need a namespaced environment variable.

The executor receives a claimed task, the active cancellation `AbortSignal`,
participant/session identity, and helper methods for extra progress or output
events. It returns the structured durable completion payload and optional
user-visible output text.

## Runtime API Selection

Use `runParticipantRuntime` for most external agents. It constructs the client,
installs the error channel, runs pre-open setup, opens the participant stream,
waits for handled replay, runs post-replay setup, processes claimable tasks,
refreshes claims, and awaits hook cleanup plus graceful shutdown.

Use `ParticipantRuntimeClient` directly only when an adapter needs lower-level
control over participant WebSocket commands such as `appendEvent`, `claimTask`,
`refreshTaskClaim`, `completeTask`, or `failTask`.

Use `SessionEventStreamClient` for passive observers that need session replay
and live events without participant identity or task authority. Bridges,
dashboards, and approval observers should use this API when they only need
`onEvent`, `onError`, `waitForReplayComplete`, reconnect behavior, and stream
diagnostics.

## REST Control and Task Clients

Runtimes that drive their own work loop over HTTP, without a participant
WebSocket, use `RestParticipantControlClient` for the control lease and
`RestParticipantTaskClient` for task routes. Import both from
`@dungle-scrubs/tether-client/rest` to stay free of the WebSocket runtime.

`RestParticipantControlClient.context(sessionId)` acquires or returns the
session's single control context and renews it in the background from server
guidance. `invalidate(context)` clears the current context when the snapshot
names its generation (same acquisition id and control epoch), even when the
snapshot predates a renewal; a snapshot of an older generation changes nothing
and returns `false`.

| Option | Default | Meaning |
| --- | ---: | --- |
| `requestTimeoutMs` | 10,000 ms | Deadline for each acquire, renew and release request, including the response body. Clamped to 100..60,000 ms. |
| `onRenewalFailure` | none | Called once per failed background renewal with `{ sessionId, code, controlRetained }`. |
| `onControlLost` | none | Called once when the client clears a context other than by `release()` or `stop()`, with `{ sessionId, code }`. |

A request that reaches its deadline fails as `TRANSPORT`, like a network
failure: acquisition retries it within `acquisitionTransportRetries`, renewal
keeps the context and retries while the lease lasts, and release reports an
uncertain release. The deadline composes with shutdown, which still aborts a
pending acquisition.

`controlRetained` is `true` when the client keeps the context and will retry
the renewal, and `false` when it cleared it. `onControlLost` receives the
renewal failure code for a rejected renewal (`CONTROL_CONFLICT`,
`CONTROL_EPOCH_STALE` or `CONTROL_EPOCH_REQUIRED`), `LEASE_EXPIRED` when the
lease ran out, and `INVALIDATED` after `invalidate()`. Callbacks receive no
token, header or response body. A callback that throws is traced through the
client's observability and does not affect the lease lifecycle.

`RestParticipantTaskClient.createTask(sessionId, { kind, objective, input,
schedule })` sends `schedule` only when given. It is the protocol's
`scheduledTaskIdentitySchema` (`scheduleAlgorithmVersion`, `scheduleIntervalMs`,
`scheduleWindowStart`, `scopeKey`): the server derives the task id from it and
returns the existing run for a window it has already created.

### Conflicts

Every HTTP 409 from a task call rejects with a `RestParticipantTaskError` whose
`code` is `CLAIM_CONFLICT`. Its `conflictReason` names the server's reason when
the body carries a known one, and is `null` otherwise:

| `conflictReason` | Meaning |
| --- | --- |
| `CONTROL_CONFLICT` | Another channel holds this participant's control lease. |
| `CONTROL_EPOCH_STALE` | The call's control epoch is missing, invalid or stale. |
| `task_id_conflict` | `createTask`: the task id belongs to a task with different fields. |
| `scheduled_run_identity_conflict` | `createTask`: a scheduled run's derived id is taken by a task with a different identity. |
| `scheduled_task_identity_mismatch` | `createTask`: a supplied task id differs from the id derived from `schedule`. |
| `null` | No known code: a lost claim race, a missing, expired or terminal claim, a task that is already terminal, or a body that is absent, unreadable, oversized, slower than two seconds or aborted. |

`isControlConflict(error)` is true exactly for `CONTROL_CONFLICT` and
`CONTROL_EPOCH_STALE`: take control again, then retry. A false result on a
`CLAIM_CONFLICT` does not prove the task's own state refused the call. The
client stops reading a conflict body that is unreadable, larger than 4096
bytes, still open after two seconds, or cut off by the caller's abort signal,
and each of those also gives a `null` reason. A caller that needs certainty
must treat `null` as "unknown", for example by reading the task. The error carries
only the code, never the response body, a token or a header. A server that
enforces control epochs answers a fenced call sent without one with HTTP 428,
which surfaces as `INVALID_RESPONSE`, not as a conflict.

### Cancelling a task

`RestParticipantTaskClient.cancelTask(sessionId, taskId, { controlEpoch,
reason })` posts to the task's cancel route with the client's participant and
instance ids. Both fields are optional and typed from the protocol's
`cancelTaskSchema`; `reason` is recorded on the cancel event and defaults to
`{}` on the server.

- Cancelled: resolves with the task record, `cancelledAt` set. A task that is
  claimed but not terminal is cancelled too: the route does not check who
  holds the claim.
- Already terminal, or no such task in the session: rejects with
  `CLAIM_CONFLICT` and a `null` `conflictReason`.
- Control lease refused: `CLAIM_CONFLICT` with `isControlConflict(error)` true.
- A missing session is `NOT_FOUND`, an auth failure `AUTHENTICATION`.

## Replay-Safe Startup

Replay-consuming subscriptions must exist before the participant socket opens.
Register them in `onClientReady`. Use `onReplayComplete` only for setup that
must run after every historical event handler has completed. Replayed claimable
tasks remain buffered until the asynchronous `onReplayComplete` hook succeeds.
A connection that closes or pauses before the hook starts skips that hook.

With `once: true`, the worker exits when it reaches idle after replay. It waits
for accepted tasks through the final command reply, including live tasks that
arrive during the drain. A busy stream can delay exit indefinitely. Explicit
stop and terminal pause still interrupt work under the shutdown deadline.

A retryable executor failure releases the task. A new eligible release or
expiry event can queue one retry for that task, even before the previous
claim finishes. The first retry can run immediately. Further consecutive
failures delay the next attempt by 100 ms, then 200 ms, doubling up to
2 seconds. Other tasks can run during the delay. The worker forgets the
delay history after 2 seconds without a new attempt once the delay ends.
Cancellation, completion, failure or a competing claim removes the waiting
retry. A pending retry keeps a one-shot worker alive.

The worker compares the last confirmed `claimExpiresAt` with its local clock.
Keep the worker and server clocks in sync. An expired claim starts no work.
A renewal must arrive before the previous deadline, even if the refresh
request is still in flight. At expiry the worker aborts the executor signal
and suppresses further progress, output, completion, failure and release
commands. Already sent commands can still take effect. Executors must honor
the signal to stop their own side effects.

A one-shot worker rejects after bounded cleanup on lease timeout. A continuous
worker stays available. It needs a new eligible task event to retry the lost
claim. An overdue refresh reply cannot restart it.

When a task command fails to send, the server refuses it or the reply times out,
`runParticipantRuntime` stops that task. A one-shot run rejects after bounded
cleanup. A continuous worker reports the error once through `onError` and
can take other tasks. This includes progress and output sent from the
executor. A failed publish does not trigger a separate `task.fail`.
The worker never resubmits a command whose outcome is unknown.

Lease refresh has its own budget. Three consecutive refresh failures
trigger the same handling. A timely renewal resets the count. A successful
claim or refresh response with `task: null` stops that task without reporting
a command error. On refresh, `runParticipantRuntime` also stops immediately
when the gateway reports `task_claim_lost`. Older gateways send the exact
message "Task claim is missing, expired, or terminal" without a reason.
The worker treats that reply the same way. A different reason takes
precedence over the message. Standalone clients keep their existing error
handling for these replies.

If the connection fails during a claim, execution or completion,
`runParticipantRuntime` in one-shot mode aborts active work, waits up to
`shutdownTimeoutMs` for it to settle and rejects. The server may have applied
a command before the reply was lost. The worker does not resubmit it. Check
the task's current state before deciding what to do next. Disconnects before
the worker accepts work can still reconnect.

A task remains active until its local claim flow settles. If the connection
closes immediately after the final reply, the worker can still reject before
it finishes processing that reply.

When shutdown interrupts active work, adapter cleanups share the worker's
deadline. A timeout lists `cleanup` in `pendingPhases` if a callback is still
pending. An interrupted run can report both errors in an `AggregateError`.
The cleanup stack continues in reverse order while the host stays alive.
Later callbacks wait for the current one even after timeout. A pending
callback that never settles blocks those later callbacks. Late failures
go to `onError`.

```ts
await runParticipantRuntime({
  afterSeq: 0,
  capabilities: { workKinds: ["example_work"] },
  claimRefreshMs: 5_000,
  displayName: "Example Agent",
  executor,
  hooks: {
    onClientReady: (client) => {
      const unsubscribe = client.onEvent(async (event) => {
        await observeHistoricalOrLiveEvent(event);
      });
      return unsubscribe;
    },
    onReplayComplete: async (client) => {
      await publishReadyState(client);
      return () => stopReadyStatePublisher();
    },
  },
  instanceId: "inst_example",
  once: false,
  participantId: "part_example",
  runtimeKind: "example_agent",
  serviceUrl: "http://127.0.0.1:3025",
  sessionId: "sess_example",
  workKinds: ["example_work"],
});
```

The old pattern of registering replay observers from `onReplayComplete` misses
historical events. Move those subscriptions to `onClientReady`. Cleanup
callbacks returned by both hooks are awaited in reverse acquisition order.

### Replay long sessions

Set `replayMode: "rest"` in `runParticipantRuntime` or
`ParticipantRuntimeClient.create` configuration when history exceeds the server's
WebSocket replay window. The default, `"websocket"`, keeps the existing behavior.

REST mode discovers a witnessed history head with single-event exponential and
binary probes bounded by the safe-integer sequence domain, then opens the
WebSocket at that head. After the wire replay marker supplies the control epoch,
it delivers history through the serial event handlers. Discovery never advances
the handled or durable cursor. A history read that exceeds available bytes or
item slots, or reaches its deadline, retries with half the rows at the same
cursor. The accepted limit carries forward and can double within the available
slots, but stays below every size that overflowed in that generation. A timeout
halves the retry and holds that limit until its successful-page window completes
before growth resumes. At one row, a deadline failure uses
reconnect backoff; resource overflow pauses. Command responses remain available
while a historical handler awaits a command.

Direct clients must register an `onEvent` subscriber before opening. REST replay
waits for actual handler success, including when a subscriber attaches late.
`runParticipantRuntime` installs its task subscriber before opening.

Live event frames and replay markers retain their arrival order behind history.
History pages and held frames share the configured delivery item and byte limits.
`waitForReplayComplete()` resolves only after historical handlers and the queued
wire replay marker complete. The task runner also loads the active-task snapshot
before its post-replay hook and task dispatch. This recovers pending tasks whose
request events precede a persisted cursor. REST task execution is serial, with
one active claim flow. Pending candidates, running work, and snapshot-touched IDs
have a separate task-state budget equal to the delivery count and byte limits.
Responses are bounded while reading, and raw snapshot row counts are checked
before validation. Selected tasks must fit the retained-state budget before
any dispatch. Claims still use the existing server claim, refresh, and
cancellation fences.

REST replay rejects any malformed snapshot row to avoid silently losing pending
work. Direct `RestParticipantTaskClient.listActiveTasks` callers retain their
existing tolerant behavior and receive `invalidRowCount`.

REST requests and the wait for wire control use `commandTimeoutMs`. Ending a
connection generation aborts its REST requests, including stalled bodies.
Transport and body-read failures, and HTTP 408, 429, 500, 502, 503, or 504, recover
through the existing reconnect backoff from the handled cursor. Consecutive
recovery failures grow the delay up to `maxDelayMs`, including refused upgrades
and failures after a socket opens. Handled progress or completed recovery resets the delay. Error
responses are classified by status; their bodies are canceled without reading.
Direct `open()` still rejects discovery and opening errors. Other HTTP statuses,
including 501, authentication failures, invalid pages, sequence gaps, malformed
task rows, and resource overflow pause without skipping work.

A gap beyond the WebSocket replay window still fails closed. REST mode does not
provide exactly-once effects or increase any delivery limit.

## Delivery and Side-Effect Contract

Participant and observer handlers run serially in event sequence order. The
handled cursor advances only after every handler in that event's snapshot
completes. A synchronous throw, asynchronous rejection, or timeout keeps the
handled cursor fixed and prevents later delivery. A replacement WebSocket can
open while the previous handler is still running. Its callbacks and replay
completion wait for that handler to settle, even if the handler timed out or
another socket replaced it.

Delivery is at least once across reconnects and process restarts. Handler code
that calls external systems must therefore make side effects idempotent using a
stable key such as the Tether event id, task id, or provider operation id.

Participant delivery uses finite defaults:

| Policy | Default |
| --- | ---: |
| Handler timeout | 30,000 ms |
| Delivery queue | 2,000 entries |
| Recovery attempts per sequence | 5 |
| Cursor write timeout | 5,000 ms |
| Cursor write attempts | 5 |
| Cursor retry backoff | 100 ms exponential, capped at 2,000 ms |
| Graceful shutdown timeout | 30,000 ms |

Override these with `eventDelivery.handlerTimeoutMs`,
`eventDelivery.maxQueueSize`, `eventDelivery.maxRecoveryAttempts`,
`cursorPersist.writeTimeoutMs`, `cursorPersist.retryAttempts`,
`cursorPersist.retryBaseDelayMs`, `cursorPersist.retryMaxDelayMs`, and
`shutdownTimeoutMs`.

## Recovery, Errors, and Diagnostics

Delivery failure starts bounded reconnect recovery from the handled cursor. If
one poison event exhausts its recovery budget, or the server reports an
unrepairable replay condition, the participant enters Paused State. Repair the
handler or replay condition, then call `reconnect()` explicitly. The client does
not skip the failed event or reconnect indefinitely.

Use the exported typed errors for safe control flow and logging:

- `ParticipantRuntimeEventDeliveryError` for handler rejection or timeout.
- `ParticipantRuntimeTerminalStreamError` for Paused State and terminal replay failures, including `rest_replay_failed` for REST authentication or malformed-response failures.
- `ParticipantRuntimeCursorPersistError` after one bounded cursor-write cycle exhausts.
- `ParticipantRuntimeCommandOutcomeUnknownError` when recovery interrupts a command whose server-side outcome may already have occurred. Do not blindly retry that command.
- `ParticipantRuntimeShutdownError` when graceful delivery, socket, or cursor settlement remains incomplete.

These errors expose safe correlation metadata. Do not log raw event payloads,
authorization tokens, or arbitrary provider error bodies. `debugInfo()` exposes
received, handled, and persisted cursors, pending cursor progress, queue and
active delivery state, recovery counters, failure counters, Paused State, and
socket state.

## Durable Cursors and Recent Events

When `cursorStore.read()` returns a non-null sequence, that durable value is the
authoritative startup resume point even when it is below configured `afterSeq`.
`afterSeq` seeds startup only when the store is empty or absent. Cursor writes
are serialized and coalesced, and `lastPersistedSeq` advances only after the
store acknowledges the write. If the event count reaches the write threshold
as a previous write settles, the client still writes the newer progress.
A stop requested inside `write()` joins that write.

The cursor store must implement `write(seq)` as an atomic maximum operation,
such as `stored = max(stored, seq)`. A write that exceeds its client deadline
can still complete later, so a plain last-writer-wins assignment can regress
durable state after a newer sequence has already been acknowledged.

`lastHandledSeq` is the runtime's safe resume cursor. `lastObservedSeq` remains a
deprecated alias of `lastHandledSeq` through the 0.2.x line. Recent events are
unique, bounded, successfully handled history only. Received but unhandled
events never enter recent-event context or durable progress.

## Graceful Shutdown

`close()` remains an immediate stop signal with a best-effort cursor flush. Use
`closeAndWait()` when the host can await shutdown. It waits, under one overall
deadline, for the active event handler to settle, the socket to close, and the
final serialized cursor write to be acknowledged. This includes handlers on
replaced connections.

The client saves already handled events while it waits for a running handler.
If the handler finishes in time, the client also saves its new progress.
If a write cycle was running when shutdown began, the client waits for it.
Pending progress then gets one final cycle with the configured attempt limit,
even when `closeAndWait()` runs inside the persistence error callback.
A retry uses the latest handled sequence and shares the cycle's remaining
attempts. If the handler advances beyond the last attempted sequence, the
new progress gets a fresh cycle within the same deadline.

Exhausting the final cycle rejects shutdown as `incomplete`. The overall
deadline stops further retries and rejects shutdown as `timeout`. Repeated
calls share one result, including calls from `onClose`. The error's
`pendingPhases` lists only work still outstanding. The `cursor` phase
requires handled progress that the store has yet to acknowledge.

A store write already in progress can still finish later. After the shutdown
deadline, a handler timer no longer keeps Node running. If the host stays
alive, the handler still receives its timeout signal.

For lower-level startup that needs the same subscriber-first ordering, use
`ParticipantRuntimeClient.create()`, register handlers, then call `open()`.

```ts
const client = await ParticipantRuntimeClient.create(config);
const unsubscribe = client.onEvent(handleEvent);

try {
  await client.open();
  await client.waitForReplayComplete();
} finally {
  unsubscribe();
  await client.closeAndWait();
}
```
