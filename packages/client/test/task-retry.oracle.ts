/**
 * runParticipantRuntime keeps one retry per task on either transport.
 *
 *   throw new ParticipantTaskExecutionError("busy", {retryable:true})
 *   // → task.release. Only a fresh eligible event can lead to another claim.
 *   // → a terminal event or stop removes a pending retry.
 *
 * For every release during an earlier claim, defer the next attempt until
 * the claim settles. A retry must survive either reply ordering and leave
 * capacity for unrelated work. Coalesce updates, back off repeated failures
 * and keep a one-shot worker alive until idle. Decision by Kevin Frilot
 * (GitHub dungle-scrubs), 2026-12-12. The model allows an immediate first
 * retry, then doubles the delay from 100 ms up to 2 seconds.
 *
 * A synthetic server grants every attempted claim and publishes releases
 * before, with or after the reply. Separately, a terminal failure during
 * task.complete must reject runClaimableTasks even before socket close.
 * A confirmed release remains pending across idle socket replacement.
 * New replay can cancel it. No lease refreshes or lost command replies.
 * Observe wire commands, executor starts, virtual time and worker settlement.
 */
import { oracleProperty } from "@tanstack/oracles";
import { vi } from "vitest";
import {
  ParticipantTaskExecutionError,
  runParticipantRuntime,
  ParticipantRuntimeClient,
  type ParticipantRuntimeWebSocketFactory,
} from "../src/index.js";
import {
  TaskSocket,
  date,
  identity,
  row,
  scheduledLaw,
  tick,
  gate,
} from "./participant-oracle-fixture.js";

const modes = ["rest", "websocket"] as const;
const changes = ["none", "cancel", "failed", "completed", "other", "replace", "stop"] as const;
type History = {
  readonly mode: (typeof modes)[number];
  readonly once: boolean;
  readonly firstReleaseMs?: number;
  readonly reconnects?: number;
  readonly throwOnRetry?: boolean;
  readonly failures: number;
  readonly order: "before" | "same" | "later" | "held";
  readonly change: (typeof changes)[number];
};
const retries: History[] = [],
  interruptions: History[] = [];
for (const mode of modes)
  for (const firstReleaseMs of [1999, 2001])
    retries.push({
      mode,
      once: false,
      firstReleaseMs,
      failures: 2,
      order: "later",
      change: "none",
    });
for (const mode of modes)
  for (const once of [true, false]) {
    for (const order of ["before", "same", "later", "held"] as const)
      for (const failures of [1, 2, 8])
        retries.push({ mode, once, order, failures, change: "none" });
    for (const change of changes)
      if (change !== "none")
        for (const order of ["before", "held"] as const)
          interruptions.push({ mode, once, order, failures: 2, change });
  }
const replacements: History[] = [];
for (const once of [true, false])
  for (const reconnects of [1, 2])
    for (const change of ["none", "cancel", "completed", "other"] as const)
      replacements.push({
        mode: "websocket",
        once,
        failures: 2,
        order: "before",
        reconnects,
        change,
      });
const selection: History[] = [];
for (const once of [true, false])
  for (const failures of [1, 2])
    selection.push({
      mode: "websocket",
      once,
      failures,
      change: "none",
      order: "before",
      throwOnRetry: true,
    });
const schedule = scheduledLaw("task-retry", "retry");
const authority = "Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12";

/** Compute eligible attempts directly from the time of the previous failure. */
function expected(h: History) {
  const releasedLate = h.once && h.order === "later";
  const cut = h.throwOnRetry || (h.change !== "none" && h.change !== "replace");
  const attempts = releasedLate ? 1 : h.failures + Number(!cut);
  const times = [0];
  let delay = 0;
  for (let n = 1; n < attempts; n++) {
    const lag = n === 1 ? (h.firstReleaseMs ?? 0) : 0;
    times.push((times.at(-1) ?? 0) + Math.max(delay, lag));
    delay = lag > delay + 2000 ? 0 : delay === 0 ? 100 : Math.min(2000, delay * 2);
  }
  const other = !releasedLate && h.failures >= 2 && !h.firstReleaseMs;
  return {
    sockets: 1 + (h.reconnects ?? 0),
    times,
    claims: attempts,
    releases: Math.min(h.failures, attempts),
    completions: Number(!cut && !releasedLate),
    second: other ? [10] : [],
    otherComplete: Number(other),
    heldEarly: false,
    waiting: other || (h.firstReleaseMs !== undefined && (times[2] ?? 0) > h.firstReleaseMs),
    timersOnWithdrawal: 0,
    timers: 0,
    result: h.throwOnRetry ? "rejected" : h.once || h.change === "stop" ? "done" : "running",
  };
}

/** Use an empty active snapshot and a live stream with no earlier events. */
function emptySnapshot() {
  globalThis.fetch = async (input) => {
    const url = new URL(String(input));
    return Response.json(
      url.pathname.endsWith("/tasks")
        ? { tasks: [] }
        : {
            events: [],
            pagination: {
              limit: Number(url.searchParams.get("limit")),
              afterSeq: 0,
              nextAfterSeq: 0,
              returned: 0,
              hasMore: false,
            },
          },
    );
  };
}
/** Return lifecycle events on the same socket as the worker's pending commands. */
async function drive(h: History) {
  let sockets = 0;
  const times: number[] = [],
    second: number[] = [];
  let client: ParticipantRuntimeClient | undefined, socket: TaskSocket | undefined;
  let result = "running",
    claims = 0,
    releases = 0,
    completions = 0,
    otherComplete = 0,
    timersOnWithdrawal = 0,
    seq = 1,
    heldEarly = false;
  const held = gate(),
    late: (() => void)[] = [];
  const change = (kind: History["change"] | "release") => {
    const type =
      kind === "cancel"
        ? "control.cancel"
        : kind === "other"
          ? "task.claimed"
          : kind === "failed"
            ? "task.failed"
            : kind === "completed"
              ? "task.completed"
              : "task.released";
    const fields =
      kind === "cancel"
        ? { cancelledAt: date }
        : kind === "other"
          ? {
              claimedBy: "other",
              claimedAt: date,
              claimId: "other",
              claimExpiresAt: "2099-01-01T00:00:00.000Z",
            }
          : kind === "failed"
            ? { failedAt: date, failure: {} }
            : kind === "completed"
              ? { completedAt: date, result: {} }
              : { releasedAt: date, releasedBy: "p" };
    seq++;
    socket?.frame({
      op: "event",
      event: {
        type,
        seq,
        eventId: `e${seq}`,
        producerId: "tether",
        sessionId: "s",
        createdAt: date,
        payload: { participantId: "p", reason: {}, task: { ...row(1), ...fields } },
      },
    });
  };
  const factory: ParticipantRuntimeWebSocketFactory = () => {
    const current: TaskSocket = new TaskSocket(++sockets, (data) => {
      const { op, requestId, taskId } = JSON.parse(data) as {
        op: string;
        requestId: string;
        taskId?: string;
      };
      const reply = () =>
        current.frame({
          op: "command.result",
          requestId,
          command: op,
          ...(op === "task.claim"
            ? {
                task: {
                  ...row(taskId === "job1" ? 1 : 2),
                  claimedBy: "p",
                  claimedAt: date,
                  claimId: `c${seq}`,
                  claimExpiresAt: "2099-01-01T00:00:00.000Z",
                },
              }
            : {}),
        });
      if (op === "task.claim" && taskId === "job1") claims++;
      if (op === "task.complete") {
        if (taskId === "job1") completions++;
        else otherComplete++;
      }
      if (op !== "task.release") {
        reply();
        return;
      }
      releases++;
      if (h.order === "later") {
        reply();
        late.push(() => change("release"));
        return;
      }
      if (h.order === "same") reply();
      change("release");
      if (h.order === "held" && releases === 1) {
        change("release");
        void held.wait.then(reply);
      } else if (h.order !== "same") reply();
    });
    socket = current;
    return current as unknown as ReturnType<ParticipantRuntimeWebSocketFactory>;
  };
  emptySnapshot();
  void runParticipantRuntime({
    ...identity,
    afterSeq: 0,
    authToken: null,
    capabilities: { workKinds: ["text"] },
    displayName: "Test",
    runtimeKind: "generic_agent",
    serviceUrl: "https://demo.invalid",
    replayMode: h.mode,
    reconnect: { baseDelayMs: 0, maxDelayMs: 0 },
    once: h.once,
    workKinds: ["text"],
    webSocketFactory: factory,
    claimRefreshMs: 30000,
    shutdownTimeoutMs: 40,
    hooks: {
      onClientReady(c) {
        client = c;
      },
      onError: () => {},
    },
    ...(h.throwOnRetry
      ? {
          shouldClaimTask: (task: ReturnType<typeof row>) => {
            if (task.taskId === "job1" && times.length === h.failures)
              throw new Error("selector declined with an error");
            return true;
          },
        }
      : {}),
    executor: async ({ task }) => {
      if (task.taskId === "job1") {
        times.push(Date.now());
        if (times.length <= h.failures)
          throw new ParticipantTaskExecutionError("busy", { retryable: true });
      } else second.push(Date.now());
      return { result: {} };
    },
  }).then(
    () => {
      result = "done";
    },
    () => {
      result = "rejected";
    },
  );
  /** Deliver delayed release events only after the previous claim has settled. */
  const settle = async (ms = 0) => {
    await tick(ms);
    while (late.length && socket?.readyState === 1) {
      if (releases === 1 && h.firstReleaseMs) await tick(h.firstReleaseMs);
      late.shift()?.();
      await tick();
    }
  };
  try {
    await tick();
    if (!client || !socket) throw new Error("missing worker");
    socket.event(1);
    socket.frame({ op: "replay.complete", controlEpoch: 1, ...identity });
    await settle();
    if (h.order === "held") {
      heldEarly = claims !== 1 || result !== "running";
      held.release();
      await settle();
    }
    const waiting =
      h.failures >= 2 && result === "running" && socket.readyState === 1 && claims === 2;
    if (h.failures >= 2 && !h.firstReleaseMs) {
      await settle(10);
      if (socket.readyState === 1) {
        seq++;
        socket.frame({
          op: "event",
          event: {
            type: "task.created",
            eventId: `e${seq}`,
            seq,
            createdAt: date,
            sessionId: "s",
            producerId: "tether",
            payload: { task: row(2) },
          },
        });
        await settle();
        if (h.reconnects) {
          for (let round = 1; round <= h.reconnects; round++) {
            const previous: TaskSocket = socket;
            previous.close();
            await settle();
            if (socket === previous) break;
            if (round === h.reconnects && h.change !== "none") change(h.change);
            socket.frame({ op: "replay.complete", controlEpoch: round + 1, ...identity });
            await settle();
          }
        } else if (h.change === "stop") client.close();
        else if (h.change !== "none") change(h.change);
        await settle();
        if (["cancel", "failed", "completed", "stop"].includes(h.change))
          timersOnWithdrawal = vi.getTimerCount();
      }
    }
    for (const target of [100, 300, 700, 1500, 3100, 5100, 7100, 9100])
      if (target > Date.now()) await settle(target - Date.now());
    return {
      sockets,
      times,
      claims,
      releases,
      completions,
      second,
      otherComplete,
      heldEarly,
      waiting,
      timersOnWithdrawal,
      timers: vi.getTimerCount(),
      result,
    };
  } finally {
    held.release();
    client?.close();
    await tick();
  }
}
const states = (h: History) => [
  h.mode,
  h.order,
  h.change,
  String(h.failures),
  h.once ? "once" : "continuous",
  String(h.firstReleaseMs ?? 0),
];
oracleProperty({
  ...schedule("backoff", retries, states, expected, drive, (v) => ({ ...v, claims: 0 })),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "packages/client/src/participant-recovery-task-state.ts#RecoveryTaskState.take",
    "packages/client/src/participant-claimable-task-runner.ts#TaskRetryDelays.failed",
    "packages/client/src/participant-claimable-task-runner.ts#TaskRetryDelays.clear",
    "packages/client/src/participant-claimable-task-runner.ts#TaskRetryDelays.close",
  ],
  law: {
    authority,
    statement:
      "For every eligible retry wait for prior settlement, retain one candidate and delay repeated failures without delaying unrelated work. Reset after two idle seconds of eligibility.",
    limits:
      "One to eight failures on one task, one unrelated task and no disconnect. One-shot arrivals after exit do not count.",
  },
});
oracleProperty({
  ...schedule("withdraw", interruptions, states, expected, drive, (v) => ({
    ...v,
    otherComplete: 0,
  })),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "packages/client/src/participant-recovery-task-state.ts#RecoveryTaskState.observe",
  ],
  law: {
    authority,
    statement:
      "For every delayed retry drop superseded or terminal work and cancel timers immediately on a terminal event or stop. Coalesce another release without skipping the wait.",
    limits: "Two failures preceding an update, cancellation, another claimant or shutdown.",
  },
});

/** Hold the peer's close response after a terminal event inside task completion. */
async function pause(mode: (typeof modes)[number]) {
  emptySnapshot();
  let socket: TaskSocket | undefined;
  let result = "waiting",
    completions = 0;
  const factory: ParticipantRuntimeWebSocketFactory = () => {
    const current: TaskSocket = new TaskSocket(1, (data) => {
      const { op, requestId } = JSON.parse(data) as { op: string; requestId: string };
      if (op === "task.complete") {
        completions++;
        current.holdClose = true;
        current.event(3);
      } else
        current.frame({
          op: "command.result",
          command: op,
          requestId,
          ...(op === "task.claim"
            ? {
                task: {
                  ...row(1),
                  claimedAt: date,
                  claimedBy: "p",
                  claimId: "c",
                  claimExpiresAt: "2099-01-01T00:00:00.000Z",
                },
              }
            : {}),
        });
    });
    socket = current;
    return current as unknown as ReturnType<ParticipantRuntimeWebSocketFactory>;
  };
  const client = await ParticipantRuntimeClient.create({
    ...identity,
    afterSeq: 0,
    authToken: null,
    capabilities: { workKinds: ["text"] },
    displayName: "Test",
    runtimeKind: "generic_agent",
    serviceUrl: "https://demo.invalid",
    replayMode: mode,
    webSocketFactory: factory,
  });
  client.onError(() => {});
  void client
    .runClaimableTasks({
      once: true,
      shouldClaimTask: () => true,
      claimRefreshMs: 30000,
      executor: async () => ({ result: {} }),
    })
    .then(
      () => {
        result = "done";
      },
      () => {
        result = "rejected";
      },
    );
  try {
    await client.open();
    if (!socket) throw new Error("missing socket");
    socket.event(1);
    socket.frame({ op: "replay.complete", ...identity, controlEpoch: 1 });
    await tick();
    return { result, completions, reason: client.debugInfo().pausedReason };
  } finally {
    if (socket) {
      socket.holdClose = false;
      socket.close();
    }
    client.close();
    await tick();
  }
}
oracleProperty({
  ...schedule(
    "pause",
    [...modes],
    (mode) => [mode],
    (): Awaited<ReturnType<typeof pause>> => ({
      result: "rejected",
      completions: 1,
      reason: "non_contiguous_event",
    }),
    pause,
    (v) => ({ ...v, result: "waiting" }),
  ),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
  ],
  law: {
    authority: "participant-runtime-client.test.ts, terminal pause wins before drain",
    statement:
      "For every terminal pause during a one-shot completion, reject the loop after work settles without waiting for the close handshake.",
    limits: "One active task, one missing event, unresponsive peer.",
  },
});

oracleProperty({
  ...schedule("replace", replacements, states, expected, drive, (v) => ({ ...v, sockets: 0 })),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
  ],
  law: {
    authority,
    statement:
      "For every confirmed retry waiting behind backoff, preserve the pending task across idle reconnects, subject to replacement replay and the original delay.",
    limits:
      "WebSocket replay from a handled release with no pending command. One or two disconnects.",
  },
});

oracleProperty({
  ...schedule("selector", selection, states, expected, drive, (v) => ({ ...v, result: "running" })),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
  ],
  law: {
    authority: "ParticipantRuntimeClient.runClaimableTasks and replay selector rejection",
    statement:
      "For every selector exception on deferred dispatch, reject the worker without another claim or an exception escaping the worker.",
    limits: "WebSocket immediate and delayed retries, one-shot and continuous workers.",
  },
});
