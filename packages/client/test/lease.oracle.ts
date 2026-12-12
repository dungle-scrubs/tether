/**
 * A worker can act only during its last confirmed task lease.
 *
 *   const run = runParticipantRuntime({ ...options, once: true })
 *   // task.claim returns a 120 ms lease, task.refresh stalls
 *   // abort the executor at 120 ms, reject after bounded cleanup
 *
 * A synthetic server can delay setup, a renewal or an output reply.
 * Virtual time starts at zero. Model only confirmed deadlines and observe
 * executor entry, abort, commands, cleanup and the result of the public run.
 * Wall clocks agree. No retry without a fresh eligible lifecycle event.
 */
import { oracleProperty } from "@tanstack/oracles";
import { vi } from "vitest";
import {
  runParticipantRuntime,
  ParticipantTaskExecutionError,
  type ParticipantRuntimeClient,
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

const phases = [
  "expired",
  "exact",
  "progress",
  "stalled",
  "late",
  "renew",
  "renew-expire",
  "missing-renewal",
  "late-clock",
  "disabled",
  "short",
  "output",
  "completion",
  "settled",
  "peer",
  "renew-edge",
  "failure",
  "busy",
  "blocked",
  "retry",
  "clock-jump",
] as const;
type History = {
  readonly mode: "rest" | "websocket";
  readonly once: boolean;
  readonly phase: (typeof phases)[number];
};
const histories: History[] = [];
for (const mode of ["rest", "websocket"] as const)
  for (const once of [true, false])
    for (const phase of phases)
      if (phase !== "retry" || !once) histories.push({ mode, once, phase });
const schedule = scheduledLaw("claim-lease", "lease");
const authority = "Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12";

/** Predict the wire effects permitted by the last reply received in time. */
function model({ once, phase, mode }: History) {
  const stale = phase === "expired" || phase === "exact";
  const started = !stale && phase !== "progress";
  const peer = phase === "peer";
  const valid = peer || phase === "renew" || phase === "settled" || phase === "renew-edge";
  const retry = phase === "retry";
  const deadline = phase === "renew-expire" ? 300 : phase === "short" ? 20 : 120;
  return {
    starts: Number(started) + Number(retry || peer),
    abortAt: started && !valid ? deadline : null,
    writes: peer
      ? mode === "websocket"
        ? ["publish", "publish", "publish", "task.complete", "publish", "task.complete"]
        : ["publish", "publish", "task.complete", "publish", "publish", "task.complete"]
      : stale
        ? []
        : valid || retry || phase === "completion"
          ? ["publish", ...(retry ? ["publish"] : []), "publish", "task.complete"]
          : phase === "output"
            ? ["publish", "publish"]
            : ["publish"],
    claims: 1 + Number(retry || peer),
    refreshes:
      !started || ["short", "disabled", "clock-jump", "settled", "peer"].includes(phase)
        ? 0
        : phase === "renew-expire"
          ? 2
          : 1,
    beforeCleanup: once && phase === "blocked" ? ["running", "rejected"] : null,
    cleaned: Number(once),
    timersAfterSuccess: 0,
    result: once ? (valid ? "done" : "rejected") : "running",
  };
}

/** Drive the shared public runtime without an external service. */
async function drive(h: History) {
  const { phase } = h;
  let socket: TaskSocket | undefined, client: ParticipantRuntimeClient | undefined;
  let starts = 0,
    refreshes = 0,
    claims = 0,
    cleaned = 0,
    abortAt: number | null = null,
    result = "running";
  const writes: string[] = [];
  let afterSettlement: (() => Promise<void>) | undefined;
  const execution = gate(),
    pending = gate();
  globalThis.fetch = async (input) => {
    const url = new URL(String(input));
    return Response.json(
      url.pathname.endsWith("/tasks")
        ? { tasks: [] }
        : {
            events: [],
            pagination: {
              afterSeq: 0,
              nextAfterSeq: 0,
              returned: 0,
              hasMore: false,
              limit: Number(url.searchParams.get("limit")),
            },
          },
    );
  };
  const factory: ParticipantRuntimeWebSocketFactory = () => {
    const current: TaskSocket = new TaskSocket(1, (data) => {
      const { op, requestId } = JSON.parse(data) as {
        op: string;
        requestId: string;
      };
      const claim = op === "task.claim",
        refresh = op === "task.refresh";
      if (claim) claims++;
      else if (refresh) refreshes++;
      else writes.push(op);
      const deadline =
        claims > 1
          ? 1000
          : refresh
            ? 300
            : phase === "expired"
              ? -1
              : phase === "exact"
                ? 0
                : phase === "short"
                  ? 20
                  : 120;
      const reply = () => {
        if (current.readyState === 1)
          current.frame({
            op: "command.result",
            command: op,
            requestId,
            ...(claim || refresh
              ? {
                  task: {
                    ...row(phase === "peer" ? claims : 1),
                    claimedBy: "p",
                    claimedAt: new Date(-100).toISOString(),
                    claimId: `c${claims}`,
                    claimExpiresAt:
                      refresh && phase === "missing-renewal"
                        ? null
                        : new Date(deadline).toISOString(),
                  },
                }
              : {}),
          });
      };
      if (refresh) {
        if (
          (phase === "renew" || phase === "renew-expire" || phase === "missing-renewal") &&
          refreshes === 1
        )
          reply();
        else if (phase === "late" || phase === "late-clock" || phase === "renew-edge")
          void pending.wait.then(reply);
      } else if (op === "task.complete" && phase === "completion") void pending.wait.then(reply);
      else if (
        op === "publish" &&
        ((phase === "progress" && writes.length === 1) ||
          (phase === "output" && writes.length === 2))
      )
        void pending.wait.then(reply);
      else reply();
    });
    socket = current;
    return current as unknown as ReturnType<ParticipantRuntimeWebSocketFactory>;
  };
  void runParticipantRuntime({
    ...identity,
    afterSeq: 0,
    authToken: null,
    capabilities: { workKinds: ["text"] },
    displayName: "Test",
    runtimeKind: "generic_agent",
    serviceUrl: "https://demo.invalid",
    replayMode: h.mode,
    once: h.once,
    workKinds: ["text"],
    webSocketFactory: factory,
    claimRefreshMs: phase === "disabled" ? 0 : 5000,
    shutdownTimeoutMs: 40,
    commandTimeoutMs: 1000,
    hooks: {
      onError: () => {},
      onClientReady(c) {
        client = c;
        return () => {
          cleaned++;
        };
      },
    },
    executor: async (context) => {
      starts++;
      if (starts === 2 && phase === "peer") {
        context.signal.addEventListener(
          "abort",
          () => {
            abortAt = Date.now();
          },
          { once: true },
        );
        await execution.wait;
      }
      if (starts === 1) {
        context.signal.addEventListener(
          "abort",
          () => {
            abortAt = Date.now();
          },
          { once: true },
        );
        if (phase === "settled" || phase === "peer") afterSettlement = context.publishProgress;
        if (!["settled", "output", "completion", "peer"].includes(phase)) await execution.wait;
        if (phase === "failure" || phase === "busy")
          throw new ParticipantTaskExecutionError("failed", {
            retryable: phase === "busy",
          });
        if (phase === "clock-jump") await context.publishProgress();
      }
      return { output: "ok", result: {} };
    },
  }).then(
    () => {
      result = "done";
    },
    () => {
      result = "rejected";
    },
  );
  try {
    await tick();
    if (!socket || !client) throw new Error("missing client");
    socket.event(1);
    if (phase === "peer") socket.event(2);
    socket.frame({ op: "replay.complete", controlEpoch: 1, ...identity });
    await tick();
    if (phase === "renew-edge") {
      await tick(119);
      pending.release();
      await tick(1);
    } else if (phase === "late-clock") {
      await tick(60);
      vi.setSystemTime(120);
    } else if (phase === "clock-jump") vi.setSystemTime(120);
    else await tick(phase === "renew-expire" ? 300 : phase === "short" ? 20 : 120);
    pending.release();
    if (phase === "settled" || phase === "peer") await afterSettlement?.();
    await tick();
    let beforeCleanup: string[] | null = null;
    if (h.once && phase === "blocked") {
      await tick(39);
      beforeCleanup = [result];
      await tick(1);
      beforeCleanup.push(result);
    }
    execution.release();
    await tick();
    if (phase === "retry") {
      socket.frame({
        op: "event",
        event: {
          type: "task.claim_expired",
          seq: 2,
          sessionId: "s",
          eventId: "e2",
          producerId: "tether",
          createdAt: date,
          payload: {
            previousClaimedBy: "p",
            task: { ...row(1), claimExpiredAt: date, claimExpiredBy: "p" },
          },
        },
      });
      await tick();
    }
    return {
      starts,
      abortAt,
      writes,
      claims,
      refreshes,
      beforeCleanup,
      timersAfterSuccess: ["settled", "renew", "renew-edge", "peer"].includes(phase)
        ? vi.getTimerCount()
        : 0,
      cleaned,
      result,
    };
  } finally {
    pending.release();
    execution.release();
    client?.close();
    await tick();
  }
}
const states = (h: History) => [h.mode, h.once ? "once" : "continuous", h.phase];
oracleProperty({
  ...schedule("expiry", histories, states, model, drive, (v) => ({
    ...v,
    claims: 0,
  })),
  owns: [
    "packages/client/src/participant-task-claim-flow.ts",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.runTaskClaimFlow",
  ],
  law: {
    authority,
    statement:
      "For every claim stop at the last timely confirmed deadline. Skip expired starts and later writes, with or without refresh. Only new eligibility can start another claim. A one-shot worker rejects after bounded cleanup. A retired task cannot interrupt a peer.",
    limits:
      "Up to two tasks, aligned clocks, one successful renewal, a pending command and at most one new expiry event.",
  },
});
