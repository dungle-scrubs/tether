/**
 * The shared participant loop and SessionSummaryWorkerRuntime must respect
 * BoundedExecutionPool's active and waiting limits during replay. Observe
 * claims, the peak queue before jobs settle, and each final disposition.
 *
 *   await worker.run() // one active and one waiting slot admit two jobs
 *   worker.debugInfo() // no waiting jobs after all claims settle
 *
 * A long replay can outlive the reservation window before dispatch begins.
 * For every replay the active and waiting counts must stay within their own
 * budgets (execution-pool.ts, BoundedExecutionPool). For every won claim
 * local backpressure alone must never fail it terminally (runReserved and
 * participant-task-claim-flow.ts, retryable execution errors).
 * Hold work until all successful claims have arrived. A list of contenders
 * and the two capacities predict how much work fits. A claim that loses its
 * place while in flight may be released for another attempt. Record final
 * dispositions only after the one-shot loop and all claim flows finish.
 * The WebSocket transport and task results are synthetic. No REST recovery, retries, model
 * generation, lease expiry, or persistent store participate in this test.
 */
import type {
  SessionSummaryGenerationJob,
  TaskRecord,
  SessionEvent,
} from "@dungle-scrubs/tether-protocol";
import { differs, oracleProperty, pass, type Observation } from "@tanstack/oracles";
import { Effect } from "effect";
import fc from "fast-check";
import { buildParticipantClaimableTaskLoop } from "../../../packages/client/src/participant-claimable-task-runner.js";
import { runParticipantTaskClaimFlow } from "../../../packages/client/src/participant-task-claim-flow.js";
import type { EvaluatedSessionSummarySelection } from "../../session-summary-worker/src/executor.js";
import { SessionSummaryWorkerRuntime } from "../../session-summary-worker/src/runtime.js";

const config = {
  sessionId: "demo",
  instanceId: "worker",
  participantId: "worker",
  serviceUrl: "https://demo.invalid",
  displayName: "Demo",
  afterSeq: 0,
  claimRefreshMs: 10000,
  authToken: "",
};
/** Use a synthetic evaluated model without starting a provider. */
function enabledSelection(): EvaluatedSessionSummarySelection {
  return {
    candidate: {
      identity: {
        contextSize: 1,
        model: "model",
        quantization: "q",
        revision: "revision",
        thinkingMode: "disabled",
      },
      outputSchemaVersion: "v1",
      promptVersion: "v1",
    },
    status: "enabled",
  };
}

/** Build the smallest useful two-event job using the worker test contract. */
function generationJob(taskId: string): SessionSummaryGenerationJob {
  return {
    budgetClass: "standard",
    deadlineAt: "2099-07-17T00:00:00.000Z",
    expectedPrevious: { coversSeqTo: null, summaryId: null },
    inputLimitBytes: 64_000,
    kind: "session_summary.generate.v1",
    ollama: {
      contextSize: 32_768,
      model: "evaluated-model",
      quantization: "Q4_K_M",
      revision: `sha256:${"a".repeat(64)}`,
      thinkingMode: "disabled",
    },
    outputLimitBytes: 64_000,
    outputSchemaVersion: "session-summary.v1",
    previousSummary: null,
    producer: { id: "session-summary-worker", version: "1" },
    promptVersion: "session-summary.v1",
    range: { from: 10, to: 11 },
    sessionId: config.sessionId,
    source: {
      eventCount: 2,
      firstEventId: "event-10",
      lastEventId: "event-11",
      rangeHash: "b".repeat(64),
    },
    summaryId: "summary-1",
    taskId,
  };
}
/** Emit an unclaimed, nonterminal job. */
function claimableTask(taskId: string): TaskRecord {
  return {
    cancelledAt: null,
    claimExpiredAt: null,
    claimExpiredBy: null,
    claimExpiresAt: null,
    claimId: null,
    claimedAt: null,
    claimedBy: null,
    completedAt: null,
    createdAt: "2026-07-17T00:00:00.000Z",
    failedAt: null,
    failure: null,
    input: { ...generationJob(taskId) },
    kind: "session_summary_generation",
    objective: "test",
    releasedAt: null,
    releasedBy: null,
    result: null,
    sessionId: config.sessionId,
    taskId,
  };
}

const schedules = fc.record({
  concurrency: fc.integer({ min: 1, max: 3 }),
  queueSize: fc.integer({ min: 1, max: 3 }),
  delay: fc.integer({ min: 0, max: 60000 }),
  late: fc.boolean(),
  extra: fc.integer({ min: 0, max: 3 }),
});
type Schedule = typeof schedules extends fc.Arbitrary<infer Value> ? Value : never;
const edges = [0, 29999, 30000, 30001] as const;
const histories = {
  arbitrary: schedules,
  runs: 25,
  fixedSeeds: [1212],
  bases: 1,
  states: ["replay", "claim", "release"],
  constructed: edges.flatMap((delay) =>
    [false, true].map((late) => ({
      name: (late ? "claim" : "replay") + delay,
      enters: late && delay >= 30000 ? ["claim", "release"] : [late ? "claim" : "replay"],
      build: (s: Schedule): Schedule => ({ ...s, delay, late, extra: 1 }),
    })),
  ),
};

/** Replay a full pool, then offer more jobs before dispatch or during the first claim. */
async function run(s: Schedule, observe: (checkpoint: string, value: unknown) => void) {
  const slots = s.concurrency + s.queueSize;
  const claimed: string[] = [],
    completed: string[] = [],
    released: string[] = [],
    failed: string[] = [],
    executed: string[] = [];
  let unlock = () => {};
  const gate = new Promise<void>((resolve) => {
    unlock = resolve;
  });
  let drained = false;
  const now = Date.now;
  let time = Date.UTC(2026, 11, 12);
  const runtime = new SessionSummaryWorkerRuntime({
    config: { ...config, concurrency: s.concurrency, queueSize: s.queueSize },
    selection: enabledSelection(),
    executor: async ({ task }) => {
      executed.push(task.taskId);
      await gate;
      return { result: {} };
    },
    runner: async (options) => {
      const flows: Promise<void>[] = [];
      const abort = new Set<() => void>();
      let replayed = false;
      let emit: (event: SessionEvent) => void = () => {};
      function offer(seq: number) {
        emit({
          type: "task.created",
          seq,
          sessionId: "demo",
          eventId: `ev${seq}`,
          producerId: "demo",
          createdAt: new Date(time).toISOString(),
          payload: { task: claimableTask(`task-${seq}`) },
        });
      }
      function more() {
        time += s.delay;
        for (let i = 1; i <= s.extra; i++) offer(slots + i);
      }
      const loop = Effect.runPromise(
        buildParticipantClaimableTaskLoop(
          {
            close() {},
            isPaused: () => false,
            isStopped: () => false,
            isTransportClosed: () => false,
            connectionGeneration: () => 1,
            reconnectAfterClose: async () => {},
            waitForClose: () => new Promise<void>(() => {}),
            onEvent: (fn) => {
              emit = fn;
              return () => {};
            },
            waitForReplayComplete: async () => {
              if (replayed) throw new RangeError("Unexpected second replay");
              replayed = true;
              for (let seq = 1; seq <= slots; seq++) offer(seq);
              if (!s.late) more();
            },
            runTaskClaimFlow: (input) => {
              const flow = runParticipantTaskClaimFlow(
                {
                  claimTask: async (id) => {
                    claimed.push(id);
                    if (claimed.length === 1 && s.late) queueMicrotask(more);
                    return {
                      ...input.task,
                      claimedBy: "worker",
                      claimedAt: new Date(time).toISOString(),
                      claimId: `claim-${id}`,
                      claimExpiresAt: new Date(time + 180000).toISOString(),
                    };
                  },
                  appendEvent: async () => {},
                  refreshTaskClaim: async () => null,
                  completeTask: async (id) => {
                    completed.push(id);
                  },
                  failTask: async (id) => {
                    failed.push(id);
                  },
                  releaseTask: async (id) => {
                    released.push(id);
                  },
                },
                { ...config, recentEvents: [], lastObservedSeq: slots + s.extra },
                { debug() {} },
                input,
              );
              abort.add(input.cancellation.abortActive);
              flows.push(flow);
              return flow;
            },
          },
          { ...options, once: true, shouldClaimTask: options.shouldClaimTask ?? (() => false) },
        ),
      );
      await new Promise<void>((resolve) => setImmediate(resolve));
      const { active, queued } = runtime.debugInfo();
      observe("peak", { active, queued, claims: claimed.length });
      unlock();
      // Every transport operation resolves in memory. After the gate opens,
      // a missing completion must be observable even if a queued job is stranded.
      const settled = Promise.all([loop, ...flows]).then(() => true);
      drained = await Promise.race([
        settled,
        new Promise<false>((resolve) => setImmediate(() => resolve(false))),
      ]);
      if (!drained) {
        for (const cancel of abort) cancel();
      }
    },
  });
  try {
    Date.now = () => time;
    await runtime.run();
    const { active, queued } = runtime.debugInfo();
    observe(
      "settled",
      drained ? { active, queued, claimed, completed, released, failed, executed } : null,
    );
  } finally {
    unlock();
    Date.now = now;
  }
}

/** A late offer must actually exercise claim release for the expiry witnesses. */
function reached(s: Schedule, trace: readonly Observation[]) {
  const result = trace[1]?.value as { released: readonly string[] } | undefined;
  const phase = s.late ? "claim" : "replay";
  return result?.released.length ? [phase, "release"] : [phase];
}

/** A changed peak and a terminal failure must each be visible to the corresponding check. */
function corrupt(checkpoint: string) {
  return (trace: readonly Observation[]) =>
    trace.map((entry) => {
      if (entry.checkpoint !== checkpoint) return entry;
      const value = entry.value as { queued: number };
      const change = checkpoint === "peak" ? { queued: value.queued + 1 } : { failed: ["task-1"] };
      return { checkpoint, value: { ...value, ...change } };
    });
}
oracleProperty({
  id: "worker-bounds",
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "apps/session-summary-worker/src/execution-pool.ts#BoundedExecutionPool.runReserved",
    "apps/session-summary-worker/src/execution-pool.ts#BoundedExecutionPool.tryReserve",
  ],
  law: {
    statement: "For every replay respect the active and queue limits separately.",
    authority: "BoundedExecutionPool class contract and tryReserve",
    limits: "Distinct valid jobs, one WebSocket replay, successful claims, blocked executors.",
  },
  histories,
  reached,
  driver: run,
  model: (s: Schedule) => ({
    active: s.concurrency,
    queued: s.queueSize,
    slots: s.concurrency + s.queueSize,
  }),
  check: (s, trace, m) => {
    const peak = trace[0]?.value as { active: number; queued: number; claims: number } | null;
    return (
      differs("peak", "capacity", peak && [peak.active, peak.queued], [m.active, m.queued]) ??
      (!s.late ? differs("claims", "capacity", peak?.claims, m.slots) : undefined) ??
      pass
    );
  },
  calibrations: [
    {
      name: "one extra queued job",
      law: "capacity",
      history: { constructed: "replay0" },
      corrupt: corrupt("peak"),
    },
  ],
});
oracleProperty({
  id: "worker-disposition",
  owns: [
    "apps/session-summary-worker/src/execution-pool.ts#BoundedExecutionPool.runReserved",
    "packages/client/src/participant-task-claim-flow.ts#buildParticipantTaskClaimFlow",
  ],
  law: {
    statement: "For every won valid claim, capacity alone never causes terminal failure.",
    authority: "BoundedExecutionPool.runReserved and the shared client's retryable error contract",
    limits: "WebSocket replay without cancellation, claim loss, transport failure or job failure.",
  },
  histories,
  reached,
  driver: run,
  model: (s: Schedule) =>
    Array.from({ length: s.concurrency + s.queueSize }, (_, i) => `task-${i + 1}`),
  check: (s, trace, base) => {
    const end = trace[1]?.value as {
      active: number;
      queued: number;
      claimed: string[];
      completed: string[];
      released: string[];
      failed: string[];
      executed: string[];
    } | null;
    if (!end) return differs("settled", "claims", end, base) ?? pass;
    return (
      differs("failed", "claims", end.failed, []) ??
      differs("duplicates", "claims", new Set(end.claimed).size, end.claimed.length) ??
      differs("completed", "claims", end.completed.length, base.length) ??
      (!s.late || s.delay < 30000 ? differs("released", "claims", end.released, []) : undefined) ??
      differs(
        "claimed",
        "claims",
        base.filter((id) => !end.claimed.includes(id)),
        [],
      ) ??
      differs("executed", "claims", [...end.executed].sort(), [...end.completed].sort()) ??
      differs(
        "disposition",
        "claims",
        [...end.completed, ...end.released].sort(),
        [...end.claimed].sort(),
      ) ??
      differs("settled", "claims", [end.active, end.queued], [0, 0]) ??
      pass
    );
  },
  calibrations: [
    {
      name: "terminal failure",
      law: "claims",
      history: { constructed: "claim0" },
      corrupt: corrupt("settled"),
    },
  ],
});
