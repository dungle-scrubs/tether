/**
 * ParticipantRuntimeClient.runClaimableTasks must reconcile REST snapshots
 * with live events and unfinished work across connections.
 *
 *   const loop = client.runClaimableTasks({ ...options, once: true })
 *   await client.open()          // history, snapshot, then replayBarrier
 *   client.disconnect()         // resume at the handled cursor
 *   await loop                  // all eligible work has settled
 *
 * README, Replay-Safe Startup and Replay long sessions. Wait for the snapshot
 * and hook before dispatch. Run one selected task at a time, without duplicates.
 * Temporary read failures retry from the handled cursor. Retired connections
 * cannot supply work. Terminal errors pause and intentional shutdown ends retry.
 * The raw snapshot must fit the row limit. Charge only selected records to
 * the retained byte budget. A running task and waiting retry share one
 * identity but both records consume bytes. Reject overflow before dispatch
 * and free cancelled identities after the snapshot merges.
 *
 * Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12: cancellation
 * aborts active work and wins over an older snapshot even after cleanup.
 * A released or expired task still eligible on reconnect gets one retry
 * after its previous execution settles, even if its event was already handled.
 *
 * The model counts eligible attempts by task and connection, independently
 * of cleanup timing. The driver holds responses, the replay hook and execution
 * separately. Compare commands, execution, cancellation, cursor and loop exit.
 * The server is synthetic. Cover up to two replacements, successful claim replies
 * for eligible tasks and finite cleanup. No exactly-once external effects.
 */
import { EventEmitter } from "node:events";
import { differs, oracleProperty, pass, type Observation } from "@tanstack/oracles";
import { vi } from "vitest";
import {
  ParticipantRuntimeClient,
  type ParticipantRuntimeWebSocketFactory,
  type SessionEvent,
  type TaskRecord,
  shouldClaimParticipantTask,
} from "../src/index.js";

const date = "2026-12-12T00:00:00.000Z";
const identity = { participantId: "p", instanceId: "i", sessionId: "s" };
const temporary = [408, 429, 500, 502, 503, 504] as const;
type Failure = number | "malformed" | "disconnect" | "closing" | "stop" | "backoff";
type Change = "cancel" | "release" | "expire" | "unchanged";
type Schedule =
  | {
      readonly kind: "live";
      readonly size: number;
      readonly once: boolean;
      readonly hold: "claim" | "execute" | "complete";
    }
  | {
      readonly kind: "merge";
      readonly size: number;
      readonly live: "create" | "cancel" | "complete";
    }
  | {
      readonly kind: "budget";
      readonly size: number;
      readonly bytes: boolean;
      readonly margin: number;
      readonly ignored: boolean;
    }
  | { readonly kind: "transport"; readonly head: number; readonly failure: Failure }
  | {
      readonly kind: "running";
      readonly change: Change;
      readonly early: boolean;
      readonly once: boolean;
      readonly replay: boolean;
      readonly refill?: boolean;
      readonly retryMargin?: number;
      readonly repeat?: {
        readonly settle: "before" | "during" | "after";
        readonly staleFirst: boolean;
      };
    };

/** Ordered task identities include a multibyte record at the byte boundary. */
function row(taskId: string): TaskRecord {
  return {
    taskId,
    sessionId: identity.sessionId,
    createdAt: date,
    objective: taskId,
    kind: "text",
    input: null,
    claimExpiredAt: null,
    claimExpiredBy: null,
    claimExpiresAt: null,
    claimId: null,
    claimedBy: null,
    claimedAt: null,
    cancelledAt: null,
    completedAt: null,
    failedAt: null,
    failure: null,
    result: null,
    releasedAt: null,
    releasedBy: null,
  };
}

/** The finite server inventory. A stored cursor can cover every creation event. */
function inventory(p: Schedule): TaskRecord[] {
  const size =
    p.kind === "running" || p.kind === "live"
      ? 1
      : p.kind === "transport"
        ? Math.max(1, p.head)
        : p.size;
  return Array.from({ length: size }, (_, i) => row(i === 0 ? "a" : `試験${i}`));
}

/** Charge UTF-8 bytes for selected records and all rows for the raw read limit. */
function limits(p: Schedule, tasks: readonly TaskRecord[]) {
  if (p.kind === "merge" || p.kind === "live") return { maxQueueSize: p.size };
  if (p.kind === "running" && p.refill) return { maxQueueSize: 1 };
  if (p.kind === "running" && p.retryMargin !== undefined) {
    const active = row("a");
    const waiting = { ...active, releasedAt: date, releasedBy: "p" };
    return {
      maxQueueSize: 1,
      maxQueueBytes:
        Buffer.byteLength(JSON.stringify(active)) +
        Buffer.byteLength(JSON.stringify(waiting)) +
        p.retryMargin,
    };
  }
  if (p.kind !== "budget") return {};
  const bytes = tasks.reduce((sum, task) => sum + Buffer.byteLength(JSON.stringify(task)), 0);
  return p.bytes ? { maxQueueBytes: bytes + p.margin } : { maxQueueSize: tasks.length + p.margin };
}

/** The last lifecycle decision wins. A replacement cannot erase an unconsumed retry. */
function model(p: Schedule) {
  const ids = inventory(p).map((t) => t.taskId);
  let work = ids;
  let generation = 1;
  let cursor = 0;
  let pause: string | null = null;
  let stop = false;
  let abort = false;
  let original = false;
  switch (p.kind) {
    case "live": {
      const overflow = p.size < 2;
      const executions = overflow ? (p.hold === "claim" ? [] : ["a"]) : ["a", "new"];
      return {
        generation: 1,
        cursor: overflow ? 0 : 1,
        pause: overflow ? "delivery_queue_overflow" : null,
        result: overflow ? "rejected" : p.once ? "done" : "running",
        hooks: [1],
        attempts: overflow ? ["1.a"] : ["1.a", "1.new"],
        executions,
        aborted: false,
        completions: overflow ? Number(p.hold === "complete") : 2,
        peak: Number(executions.length > 0),
        premature: false,
        stale: false,
      };
    }
    case "merge":
      cursor = p.live === "create" ? 1 : 2;
      if (p.live !== "create") {
        // The removed task frees a slot for a new one during the post-replay hook.
        work = [...ids.slice(1), "new"];
        cursor++;
      }
      break;
    case "budget":
      if (p.margin < 0) pause = p.bytes ? "delivery_byte_overflow" : "delivery_queue_overflow";
      break;
    case "running":
      original = true;
      generation = p.repeat ? 3 : 2;
      cursor = p.change === "unchanged" ? 1 : 2;
      abort = p.change !== "unchanged";
      work = p.change === "release" || p.change === "expire" ? ids : [];
      if (p.retryMargin !== undefined) {
        cursor = 1;
        if (p.retryMargin < 0) pause = "delivery_byte_overflow";
      }
      if (p.refill) {
        work = ["new"];
        cursor++;
      }
      break;
    case "transport":
      cursor = p.head;
      stop = p.failure === "stop" || p.failure === "backoff";
      if (
        p.failure === "disconnect" ||
        p.failure === "closing" ||
        temporary.some((status) => p.failure === status)
      )
        generation = 2;
      else if (!stop) pause = "rest_replay_failed";
      break;
  }
  const ready = !pause && !stop;
  if (!ready) work = [];
  const attempts = [...(original ? ["1.a"] : []), ...work.map((id) => `${generation}.${id}`)];
  return {
    generation,
    cursor,
    pause,
    result: pause ? "rejected" : p.kind === "running" && !p.once ? "running" : "done",
    hooks: [...(original ? [1] : []), ...(ready ? [generation] : [])],
    attempts,
    executions: attempts.map((key) => key.slice(2)),
    aborted: abort,
    completions: work.length + Number(original && !abort),
    peak: Number(attempts.length > 0),
    premature: false,
    stale: false,
  };
}

/** Each case controls which side of the merge owns the latest task state. */
function running(changes: readonly Change[]): Schedule[] {
  const cases: Schedule[] = [];
  for (const change of changes)
    for (const early of [false, true])
      for (const once of [true, false]) {
        for (const replay of change === "release" || change === "expire"
          ? [false, true]
          : [false]) {
          cases.push({ kind: "running", change, early, once, replay });
        }
      }
  return cases;
}

/** Interrupt the replacement snapshot on either side of executor cleanup. */
function repeated(): Schedule[] {
  const cases: Schedule[] = [];
  for (const once of [true, false])
    for (const change of ["cancel", "release", "expire"] as const)
      for (const settle of ["before", "during", "after"] as const)
        for (const staleFirst of [true, false])
          cases.push({
            kind: "running",
            once,
            change,
            early: false,
            replay: false,
            repeat: { settle, staleFirst },
          });
  return cases;
}

/** Include a fully handled history and an empty one for each response class. */
function failures(...kinds: Failure[]): Schedule[] {
  return kinds.flatMap((failure) =>
    [0, 2].map((head) => ({ kind: "transport" as const, head, failure })),
  );
}

const merges: Schedule[] = [1, 2, 4].flatMap((size) =>
  (["create", "cancel", "complete"] as const).map((live) => ({
    kind: "merge" as const,
    size,
    live,
  })),
);
const boundaries: Schedule[] = [];
for (const size of [1, 2, 4])
  for (const margin of [0, -1, 1]) {
    if (size + margin > 0)
      boundaries.push({ kind: "budget", size, margin, bytes: false, ignored: false });
    for (const ignored of [false, true])
      boundaries.push({ kind: "budget", size, margin, bytes: true, ignored });
  }

for (const retryMargin of [-1, 0, 1]) {
  boundaries.push({
    kind: "running",
    change: "release",
    early: false,
    once: true,
    replay: false,
    retryMargin,
  });
}

for (const once of [false, true])
  for (const size of [1, 2, 3])
    for (const hold of ["claim", "execute", "complete"] as const)
      boundaries.push({ kind: "live", size, once, hold });

/** Hold an operation until its position in the history. */
function gate() {
  let release = () => {};
  const wait = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { wait, release };
}

/** Only in-memory responses and promise continuations run between gates. */
function drain() {
  return new Promise<void>((resolve) => setImmediate(resolve));
}

/** Build a canonical event for either transport. */
function event(type: string, task: TaskRecord, seq: number): SessionEvent {
  return {
    type,
    createdAt: date,
    producerId: "tether",
    sessionId: identity.sessionId,
    eventId: `e${seq}`,
    seq,
    payload: { task, participantId: "p", reason: {}, previousClaimedBy: "p" },
  };
}

/** A won claim has a different identity on each connection. */
function held(task: TaskRecord, generation: number): TaskRecord {
  return {
    ...task,
    claimedAt: date,
    claimedBy: "p",
    claimId: `claim${generation}`,
    claimExpiresAt: "2099-01-01T00:00:00.000Z",
  };
}

/** Supply wire frames and capture outgoing commands through the public factory. */
class Socket extends EventEmitter {
  readyState = 0;
  constructor(readonly send: (data: string) => void) {
    super();
    queueMicrotask(() => {
      this.readyState = 1;
      this.emit("open");
    });
  }
  /** Deliver one server envelope. */
  frame(data: unknown) {
    this.emit("message", JSON.stringify(data));
  }
  /** Release wire replay for this connection. */
  replay() {
    this.frame({ op: "replay.complete", controlEpoch: 7, ...identity });
  }
  /** End this transport exactly once. */
  close() {
    if (this.readyState !== 3) {
      this.readyState = 3;
      this.emit("close");
    }
  }
  /** Simulate transport loss. */
  terminate() {
    this.close();
  }
}

/** Exercise the public runtime with synthetic HTTP, sockets and a controlled refresh clock. */
async function drive(p: Schedule, observe: (name: string, value: unknown) => void) {
  const tasks = inventory(p),
    first = row("a");
  const sockets: Socket[] = [],
    hooks: number[] = [],
    attempts: string[] = [],
    executions: string[] = [];
  const retired = gate(),
    reply = gate(),
    snapshot = gate(),
    barrier = gate(),
    cleanup = gate();
  const history: SessionEvent[] =
    p.kind === "transport"
      ? tasks.slice(0, p.head).map((t, i) => event("task.created", t, i + 1))
      : [];
  const source = globalThis.fetch;
  const delay = p.kind === "transport" && p.failure === "backoff" ? 100 : 0;
  const reads: AbortSignal[] = [];
  let cursor = 0,
    stale = false,
    premature = false,
    pending = 0,
    peak = 0,
    completions = 0,
    allowed = 0;
  let result = "running",
    active: AbortSignal | undefined;
  let current: TaskRecord = first;
  let replacement = first;
  let lost = false;
  let client: ParticipantRuntimeClient | undefined;
  const factory: ParticipantRuntimeWebSocketFactory = () => {
    const generation = sockets.length + 1;
    if (generation > 3) throw new RangeError("Unexpected repeated reconnect");
    const socket = new Socket((data) => {
      const { op, taskId, requestId } = JSON.parse(data) as {
        op: string;
        taskId: string;
        requestId: string;
      };
      if (op === "task.claim") {
        if (attempts.length > 10) throw new RangeError("Excessive claims");
        attempts.push(`${generation}.${taskId}`);
        if (allowed !== generation || pending > 0) premature = true;
      }
      if (op === "task.complete") completions++;
      const task =
        taskId === first.taskId
          ? current
          : taskId === "new"
            ? row("new")
            : tasks.find((t) => t.taskId === taskId);
      const won =
        task && !task.cancelledAt && !task.completedAt && !(op === "task.refresh" && lost);
      const response = {
        op: "command.result",
        command: op,
        requestId,
        ...(op === "task.claim" || op === "task.refresh"
          ? { task: won ? held(task, generation) : null }
          : {}),
      };
      if (p.kind === "live" && taskId === "a" && op === `task.${p.hold}`) {
        void reply.wait.then(() => {
          if (socket.readyState === 1) socket.frame(response);
        });
      } else socket.frame(response);
    });
    sockets.push(socket);
    return socket as unknown as ReturnType<ParticipantRuntimeWebSocketFactory>;
  };
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  globalThis.fetch = async (input, init) => {
    const url = new URL(String(input));
    if (url.pathname.endsWith("/tasks")) {
      const signal = init?.signal;
      if (!signal) throw new TypeError("Missing snapshot signal");
      reads.push(signal);
      if (p.kind === "running") {
        if (reads.length === 1) return Response.json({ tasks });
        if (p.repeat && reads.length === 2) {
          await retired.wait;
          return Response.json({ tasks: [held(first, 1), row("stale")] });
        }
        if (p.repeat && p.change === "cancel") {
          await snapshot.wait;
          return Response.json({ tasks: [] });
        }
        await snapshot.wait;
        return Response.json({ tasks: [replacement] });
      }
      if (p.kind === "merge") await snapshot.wait;
      if (p.kind === "transport" && reads.length === 1) {
        if (p.failure === "disconnect" || p.failure === "closing" || p.failure === "stop") {
          await snapshot.wait;
          return Response.json({ tasks: [row("stale")] });
        }
        if (p.failure === "malformed") return Response.json({ tasks: [{}] });
        return Response.json({}, { status: p.failure === "backoff" ? 503 : p.failure });
      }
      const ignored = { ...row("ignored"), kind: "other", input: { padding: "x".repeat(1000) } };
      return Response.json({
        tasks: p.kind === "budget" && p.ignored ? [ignored, ...tasks] : tasks,
      });
    }
    const after = Number(url.searchParams.get("after")),
      limit = Number(url.searchParams.get("limit"));
    if (sockets.at(-1)?.readyState === 3 && after < cursor) stale = true;
    const events = history.filter((e) => e.seq > after).slice(0, limit);
    const nextAfterSeq = events.at(-1)?.seq ?? after;
    return Response.json({
      events,
      pagination: {
        afterSeq: after,
        limit,
        returned: events.length,
        nextAfterSeq,
        hasMore: nextAfterSeq < history.length,
      },
    });
  };
  try {
    const runtime = await ParticipantRuntimeClient.create({
      ...identity,
      afterSeq: 0,
      authToken: null,
      displayName: "Probe",
      runtimeKind: "generic_agent",
      capabilities: { workKinds: ["text"] },
      serviceUrl: "https://example.invalid",
      replayMode: "rest",
      webSocketFactory: factory,
      eventDelivery: limits(p, tasks),
      reconnect: { baseDelayMs: delay, maxDelayMs: delay },
      cursorPersist: { eventCount: 1 },
      cursorStore: {
        read: () => null,
        write: (seq) => {
          cursor = seq;
        },
      },
    });
    client = runtime;
    runtime.onError(() => {});
    runtime.onEvent((e) => {
      if (e.seq <= cursor) stale = true;
    });
    const loop = runtime.runClaimableTasks({
      once: (p.kind !== "running" && p.kind !== "live") || p.once,
      claimRefreshMs: 10,
      shouldClaimTask: (t) => {
        if (t.taskId === "stale") stale = true;
        return shouldClaimParticipantTask(t, ["text"], "p");
      },
      replayBarrier: async () => {
        const generation = sockets.length;
        hooks.push(generation);
        if (p.kind === "merge" || (p.kind === "running" && p.refill && generation === 2))
          await barrier.wait;
        allowed = generation;
      },
      executor: async ({ task, signal }) => {
        executions.push(task.taskId);
        peak = Math.max(peak, ++pending);
        if (executions.length === 1) {
          active = signal;
          await cleanup.wait;
        }
        pending--;
        return { result: {} };
      },
    });
    const settled = loop.then(
      () => {
        result = "done";
      },
      () => {
        result = "rejected";
      },
    );
    await runtime.open();
    const initial = sockets[0];
    if (!initial) throw new Error("Missing initial connection");
    initial.replay();
    await drain();
    switch (p.kind) {
      case "live": {
        if (p.hold === "complete") {
          cleanup.release();
          await drain();
        }
        if (
          attempts.length !== 1 ||
          executions.length !== Number(p.hold !== "claim") ||
          completions !== Number(p.hold === "complete")
        )
          premature = true;
        initial.frame({ op: "event", event: event("task.created", row("new"), 1) });
        await drain();
        if (attempts.length !== 1) premature = true;
        reply.release();
        break;
      }
      case "merge": {
        initial.frame({ op: "event", event: event("task.created", first, 1) });
        await drain();
        if (p.live !== "create") {
          const cancel = p.live === "cancel";
          current = cancel ? { ...first, cancelledAt: date } : { ...first, completedAt: date };
          initial.frame({
            op: "event",
            event: event(cancel ? "control.cancel" : "task.completed", current, 2),
          });
          await drain();
        }
        snapshot.release();
        await drain();
        if (p.live !== "create") {
          initial.frame({ op: "event", event: event("task.created", row("new"), 3) });
          await drain();
        }
        barrier.release();
        break;
      }
      case "running": {
        replacement = held(first, 1);
        initial.frame({ op: "event", event: event("task.claimed", replacement, 1) });
        await drain();
        if (p.repeat) {
          runtime.disconnect();
          await drain();
          sockets[1]?.replay();
          await drain();
        }
        if (p.change === "release" || p.change === "expire") {
          const release = p.change === "release";
          if (release) await runtime.releaseTask(first.taskId, "claim1");
          lost = true;
          current = release
            ? { ...first, releasedAt: date, releasedBy: "p" }
            : { ...first, claimExpiredAt: date, claimExpiredBy: "p" };
          replacement = current;
          const update = event(release ? "task.released" : "task.claim_expired", current, 2);
          if (p.replay) history.push(update);
          // The snapshot can see the release before its wire event arrives.
          else if (p.retryMargin === undefined)
            sockets.at(-1)?.frame({ op: "event", event: update });
          await vi.advanceTimersByTimeAsync(10);
        }
        if (!p.repeat) {
          runtime.disconnect();
          await drain();
          sockets[1]?.replay();
          await drain();
        }
        if (p.change === "cancel") {
          current = { ...replacement, cancelledAt: date };
          sockets[1]?.frame({ op: "event", event: event("control.cancel", current, 2) });
          await drain();
        }
        if (p.repeat) {
          if (p.repeat.settle === "before") {
            cleanup.release();
            await drain();
          }
          runtime.disconnect();
          await drain();
          sockets[2]?.replay();
          await drain();
          if (reads.length !== 3 || !reads[1]?.aborted || cursor !== 2) stale = true;
          if (p.repeat.staleFirst) {
            retired.release();
            await drain();
          }
        }
        if (p.early || p.repeat?.settle === "during") {
          cleanup.release();
          await drain();
        }
        snapshot.release();
        if (p.repeat) {
          await drain();
          retired.release();
          await drain();
        }
        if (p.refill) {
          await drain();
          sockets[1]?.frame({ op: "event", event: event("task.created", row("new"), 3) });
          await drain();
          barrier.release();
        }
        break;
      }
      case "transport":
        if (p.failure === "disconnect") runtime.disconnect();
        if (p.failure === "closing") {
          initial.readyState = 2;
          snapshot.release();
          await drain();
          initial.close();
        }
        if (p.failure === "backoff" || p.failure === "stop") {
          runtime.close();
          await vi.advanceTimersByTimeAsync(200);
        }
        await drain();
        if (sockets[1]) {
          initial.frame({ op: "event", event: event("task.created", row("stale"), p.head + 1) });
          sockets[1].replay();
        }
        snapshot.release();
        await drain();
        if (!reads[0]?.aborted) stale = true;
        break;
      case "budget":
        break;
    }
    await drain();
    cleanup.release();
    await drain();
    const info = runtime.debugInfo();
    observe("recovery", {
      generation: sockets.length,
      cursor,
      pause: info.pausedReason,
      result,
      hooks: [...hooks],
      attempts: [...attempts],
      executions: [...executions],
      aborted: active?.aborted ?? false,
      completions,
      peak,
      premature,
      stale: stale || cursor !== info.lastHandledSeq,
    });
    runtime.close();
    await Promise.race([settled, drain()]);
  } finally {
    retired.release();
    reply.release();
    snapshot.release();
    barrier.release();
    cleanup.release();
    client?.close();
    globalThis.fetch = source;
    vi.useRealTimers();
  }
}

const decision = "Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12";
type Outcome = ReturnType<typeof model>;

/** Name the lifecycle ordering or boundary exercised by each schedule. */
function scenario(p: Schedule): string {
  switch (p.kind) {
    case "live":
      return `live-${p.hold}-capacity-${p.size}-${p.once ? "once" : "continuous"}`;
    case "merge":
      return `live-${p.live}`;
    case "transport":
      return `response-${p.failure}`;
    case "budget":
      return `${p.bytes ? "bytes" : "rows"}-${p.margin}`;
    case "running":
      if (p.retryMargin !== undefined) return `retry-bytes-${p.retryMargin}`;
      if (p.repeat) return `two-drops-${p.change}-${p.repeat.settle}`;
      if (p.refill) return "refill-after-cancel";
      return `${p.change}-${p.early ? "cleanup" : "snapshot"}-first-${p.replay ? "history" : "live"}`;
  }
}

/** Compare the entire public trace. Calibrate each law with a plausible incorrect observation. */
function recovery(law: string, enumerated: Schedule[], corrupt: (value: Outcome) => Outcome) {
  return {
    id: `rest-${law}`,
    histories: { enumerated, states: [...new Set(enumerated.map(scenario))] },
    reached: (p: Schedule) => [scenario(p)],
    model,
    driver: drive,
    check: (_: Schedule, trace: readonly Observation[], owed: Outcome) =>
      differs("recovery", law, trace[0]?.value, owed) ?? pass,
    calibrations: [
      {
        name: `wrong ${law}`,
        law,
        history: { enumerated: 0 },
        corrupt: (trace: readonly Observation[]) =>
          trace.map((o) => ({ ...o, value: corrupt(o.value as Outcome) })),
      },
    ],
  };
}
oracleProperty({
  ...recovery("dispatch", merges, (v) => ({ ...v, premature: true })),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "packages/client/src/participant-recovery-task-state.ts",
  ],
  law: {
    statement:
      "For every valid merge, dispatch eligible work serially once after the snapshot and hook without errors.",
    authority: "README, Replay-Safe Startup and Replay long sessions",
    limits: "Successful claims, live creation and terminal updates, one to four rows.",
  },
});
oracleProperty({
  ...recovery(
    "cancel",
    [
      ...running(["cancel"]),
      { kind: "running", change: "cancel", early: true, once: true, replay: false, refill: true },
    ],
    (v) => ({ ...v, attempts: [...v.attempts, "2.a"] }),
  ),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "packages/client/src/participant-recovery-task-state.ts",
    "packages/client/src/task-cancellation-registry.ts#TaskCancellationRegistry.observe",
  ],
  law: {
    statement:
      "For every observed cancellation, abort execution and suppress claims from a stale snapshot.",
    authority: `${decision} and participant-runtime-client.test.ts, live terminal state`,
    limits: "One active task with cancellation during a replacement snapshot.",
  },
});
oracleProperty({
  ...recovery(
    "retry",
    [
      ...running(["unchanged"]).filter((p) => p.kind === "running" && !p.early),
      ...running(["release", "expire"]),
    ],
    (v) => ({ ...v, attempts: [...v.attempts, "2.a"] }),
  ),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "packages/client/src/participant-recovery-task-state.ts",
  ],
  law: {
    statement:
      "For every released or expired task still eligible after reconnect, dispatch one retry after cleanup. Never duplicate a live claim.",
    authority: `${decision} and README, Replay long sessions`,
    limits:
      "Release or expiry before disconnect or in replacement history. The previous executor eventually settles.",
  },
});
oracleProperty({
  ...recovery("replacement", [...failures("disconnect", "closing"), ...repeated()], (v) => ({
    ...v,
    stale: true,
  })),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.runClaimableTasks",
    "packages/client/src/participant-recovery-task-state.ts",
  ],
  law: {
    statement:
      "For every replacement ignore superseded responses and resume at the handled cursor.",
    authority: "README, Replay long sessions",
    limits:
      "One or two dropped connections, stale frames and snapshots, and cleanup before, during or after replacement.",
  },
});
oracleProperty({
  ...recovery(
    "transport",
    failures(...temporary, 400, 404, 409, 501, "malformed", "stop", "backoff"),
    (v) => ({ ...v, generation: 1 }),
  ),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.runClaimableTasks",
    "packages/client/src/participant-rest-replay.ts#isTransientRestReplayFailure",
  ],
  law: {
    statement:
      "For every temporary snapshot failure retry while running, pause on terminal errors, and never reopen after shutdown.",
    authority: "README, Replay long sessions",
    limits:
      "One HTTP failure, invalid row, stop during read or stop during backoff. Exact delay and jitter are separate.",
  },
});
oracleProperty({
  ...recovery("budget", boundaries, (v) => ({ ...v, pause: "delivery_queue_overflow" })),
  owns: [
    "packages/client/src/participant-recovery-task-state.ts",
    "packages/client/src/participant-rest-replay.ts#checkRecoveryBudget",
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
  ],
  law: {
    statement:
      "For every recovery retain the active reservation through completion. Queue live work serially within both budgets or pause before advancing past overflow.",
    authority: "README, Replay long sessions",
    limits:
      "Raw count, selected bytes, running and retry bytes, and one arrival during claim, execution or completion. At the boundary and one unit either side.",
  },
});
