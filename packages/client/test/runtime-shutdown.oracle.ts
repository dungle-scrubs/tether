/**
 * runParticipantRuntime owns the lifetime of adapter resources.
 *
 *   const worker = runParticipantRuntime({ ...config, once: true, hooks, executor })
 *   await worker // normal drain includes the final command reply and cleanup
 *
 * Each connection can acquire a cleanup through onReplayComplete. A retired
 * hook may finish after the worker returns. Never wait for that hook, but run
 * its cleanup exactly once when available. Unwind already acquired resources
 * in reverse order (participant-runtime-client.test.ts, lifecycle cleanup).
 *
 * On explicit stop or terminal pause abort active executors and wait for
 * settlement before releasing resources. At shutdownTimeoutMs report timeout
 * and release even if an executor ignored cancellation. Keep the pause reason
 * independent of the type of rejection. Decisions by Kevin Frilot (GitHub
 * dungle-scrubs), 2026-12-12. Low-level closeAndWait has its own contract.
 *
 * For every one-shot disconnect during a claim, execution or completion,
 * reject after bounded cleanup. Never repeat a command whose outcome may
 * be unknown. A final reply counts only once the local flow settles.
 * Drops before task acceptance can still recover. Decision by
 * Kevin Frilot (GitHub dungle-scrubs), 2026-12-12.
 *
 * A stalled adapter cleanup must not extend that deadline. Reject on time,
 * continue unwinding sequentially and report failures after return. Decision by
 * Kevin Frilot (GitHub dungle-scrubs), 2026-12-12.
 *
 * Synthetic REST and WebSocket transports, up to two retired connections,
 * controlled replies, manual clock and cooperative or stalled executors.
 * The model counts work and acquired resources at each public checkpoint.
 * Socket close may stall. The cursor store is responsive. No external side effects.
 */
import { TaskSocket as Socket, row, date, identity } from "./participant-oracle-fixture.js";
import { differs, oracleProperty, pass, type Observation } from "@tanstack/oracles";
import { vi } from "vitest";
import {
  type ParticipantRuntimeClient,
  ParticipantRuntimeShutdownError,
  type ParticipantRuntimeWebSocketFactory,
  runParticipantRuntime,
} from "../src/index.js";

const deadline = 40;
const decision = "Kevin Frilot (GitHub dungle-scrubs), 2026-12-12";
type Stop = "close" | "pause";
type History = {
  readonly transport: "rest" | "websocket";
  readonly drops: number;
  readonly once: boolean;
  readonly failure?: "socket-error" | "delivery" | "after-reply";
  readonly reconnectDuringWork?: boolean;
  readonly cleanup?: { readonly block: "client" | "replay"; readonly lateFailure: boolean };
} & (
  | {
      readonly kind: "hook";
      readonly end: Stop | "normal";
      readonly late: "before" | "during" | "after";
    }
  | {
      readonly kind: "active";
      readonly end: Stop | "drop";
      readonly stalled: boolean;
      readonly holdSocket?: boolean;
      readonly pair?: boolean;
    }
  | { readonly kind: "drain"; readonly end: "normal"; readonly lose: boolean }
  | {
      readonly kind: "drain";
      readonly end: "drop";
      readonly lose: false;
      readonly stage: "claim" | "complete";
    }
);

const hooks: History[] = [],
  active: History[] = [],
  drains: History[] = [],
  losses: History[] = [];
for (const transport of ["rest", "websocket"] as const) {
  for (const drops of [0, 1, 2]) {
    for (const stage of ["claim", "complete"] as const)
      losses.push({ kind: "drain", transport, drops, once: true, end: "drop", lose: false, stage });
    for (const stalled of [false, true]) {
      const loss = {
        kind: "active" as const,
        transport,
        drops,
        once: true,
        end: "drop" as const,
        stalled,
      };
      losses.push(loss);
      if (transport === "websocket" && drops === 0) losses.push({ ...loss, pair: true });
    }
    for (const lose of [false, true])
      drains.push({ kind: "drain", transport, drops, once: true, end: "normal", lose });
    for (const late of ["before", "during", "after"] as const) {
      if (drops) hooks.push({ kind: "hook", transport, drops, once: true, end: "normal", late });
      for (const end of ["close", "pause"] as const) {
        if (late !== "before")
          hooks.push({ kind: "hook", transport, drops, once: true, end, late });
      }
    }
  }
  active.push({
    kind: "active",
    transport,
    drops: 0,
    once: false,
    end: "close",
    stalled: false,
    reconnectDuringWork: true,
  });
  for (const once of [true, false])
    for (const end of ["close", "pause"] as const)
      for (const stalled of [false, true]) {
        const sample = { kind: "active" as const, transport, drops: 0, once, end, stalled };
        active.push(sample);
        if (stalled) active.push({ ...sample, holdSocket: true });
        if (transport === "websocket") active.push({ ...sample, pair: true });
      }
}

for (const history of [...losses]) {
  if (history.drops || (history.kind === "active" && history.pair)) continue;
  for (const failure of ["socket-error", "delivery"] as const) losses.push({ ...history, failure });
}

const disposalSchedules: History[] = [];
for (const h of losses) {
  if (h.drops || h.failure || (h.kind === "active" && h.pair)) continue;
  for (const block of ["client", "replay"] as const)
    for (const lateFailure of [true, false])
      disposalSchedules.push({ ...h, cleanup: { block, lateFailure } });
}

for (const h of [...losses]) {
  if (h.kind === "drain" && !h.failure && !h.drops) losses.push({ ...h, failure: "after-reply" });
}

/** Predict work and resources owed at normal exit, interruption and late arrival. */
function model(h: History) {
  const current = h.drops + 1;
  const normal = h.end === "normal";
  const pending = normal || h.end === "drop" ? h.drops : h.kind === "hook" ? current : 0;
  const before = h.kind !== "hook" || h.late === "before";
  const acquired = Array.from({ length: pending }, (_, i) => i + 1);
  const cleanups = [
    ...(pending === current ? [] : [current]),
    ...(before ? [...acquired].reverse() : []),
    0,
    ...(before ? [] : acquired),
  ];
  const running = h.kind === "active";
  const count = running && h.pair ? 2 : 1;
  const timeout = running && h.stalled;
  const finalReply = h.kind === "drain" && h.end === "drop" && h.stage === "complete";
  const executes = running || finalReply || (normal && (h.kind !== "drain" || !h.lose));
  return {
    ...(h.cleanup
      ? {
          atDeadline: {
            result: "rejected",
            timedOut: true,
            order: h.cleanup.block === "replay" ? [1] : [1, 0],
          },
          lateErrors: Number(h.cleanup.lateFailure),
        }
      : {}),
    sockets: current + Number(Boolean(h.reconnectDuringWork)),
    starts: current,
    claims: pending === current ? [] : Array<number>(count).fill(current),
    executions: executes ? count : 0,
    completions: Number(finalReply || (executes && normal)),
    aborted: running ? count : 0,
    beforeRelease: running || h.kind === "drain" ? "running" : "settled",
    releasedWhileActive: timeout,
    timedOut: timeout,
    early: false,
    result: timeout || h.end === "pause" || h.end === "drop" ? "rejected" : "done",
    paused: h.end === "pause" ? "non_contiguous_event" : null,
    cleanups,
    cleanedOnArrival: true,
  };
}

/** Pause a hook, command or executor independently of the virtual clock. */
function latch() {
  let release = () => {};
  const wait = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { wait, release };
}

/** Finish queued promise continuations without advancing a shutdown deadline. */
function turn() {
  return new Promise<void>((resolve) => setImmediate(resolve));
}

/** A pause can combine a stream failure and a shutdown timeout. */
function hasTimeout(error: unknown, phase: string = "executor"): boolean {
  return error instanceof ParticipantRuntimeShutdownError
    ? error.reason === "timeout" &&
        error.timeoutMs === deadline &&
        error.pendingPhases.some((p) => p === phase)
    : error instanceof AggregateError && error.errors.some((e) => hasTimeout(e, phase));
}

/** Observe only hook calls, executor signals, wire commands and the public result. */
async function drive(h: History, observe: (name: string, value: unknown) => void) {
  const source = globalThis.fetch;
  const unblock = latch();
  const lateError = new Error("delayed cleanup failed");
  let cleanupTimeout = false,
    lateErrors = 0;
  /** Keep the client cleanup behind replay cleanup even after timeout. */
  const delay = async (block: "client" | "replay") => {
    if (h.cleanup?.block !== block) return;
    await unblock.wait;
    if (h.cleanup.lateFailure) throw lateError;
  };
  const sockets: Socket[] = [],
    claims: number[] = [],
    cleanups: number[] = [];
  const waiting = latch(),
    work = latch(),
    disposal = latch(),
    claim = latch(),
    completion = latch();
  let client: ParticipantRuntimeClient | undefined;
  let starts = 0,
    executions = 0,
    completions = 0,
    running = 0;
  let result = "running",
    aborted = 0,
    early = false,
    timedOut = false,
    releasedWhileActive = false,
    cleanedOnArrival = true;
  const record = (id: number) => {
    releasedWhileActive ||= running > 0;
    cleanups.push(id);
  };
  const factory: ParticipantRuntimeWebSocketFactory = () => {
    const g = sockets.length + 1;
    const socket = new Socket(g, (data) => {
      const { op, requestId, taskId } = JSON.parse(data) as {
        op: string;
        requestId: string;
        taskId?: string;
      };
      if (op === "task.claim") claims.push(g);
      if (op === "task.complete") completions++;
      const finalReply =
        h.kind === "drain" &&
        h.end === "drop" &&
        h.failure === "after-reply" &&
        op === `task.${h.stage}`;
      const reply = () => {
        socket.frame({
          op: "command.result",
          command: op,
          requestId,
          ...(op === "task.claim"
            ? {
                task:
                  (h.kind === "drain" && h.lose) || finalReply
                    ? null
                    : {
                        ...row(taskId === "job2" ? 2 : g),
                        claimedBy: "p",
                        claimedAt: date,
                        claimId: "c",
                        claimExpiresAt: "2099-01-01T00:00:00.000Z",
                      },
              }
            : {}),
        });
        if (finalReply) socket.close();
        if (
          h.kind === "drain" &&
          h.end === "normal" &&
          op === (h.lose ? "task.claim" : "task.complete")
        )
          setImmediate(() => socket.close());
      };
      if (h.kind === "drain" && op === "task.claim") void claim.wait.then(reply);
      else if (h.kind === "drain" && op === "task.complete") void completion.wait.then(reply);
      else reply();
    });
    sockets.push(socket);
    return socket as unknown as ReturnType<ParticipantRuntimeWebSocketFactory>;
  };
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  globalThis.fetch = async (input) => {
    const url = new URL(String(input));
    const after = Number(url.searchParams.get("after"));
    return url.pathname.endsWith("/tasks")
      ? Response.json({ tasks: [row(sockets.length)] })
      : Response.json({
          events: [],
          pagination: {
            afterSeq: after,
            limit: Number(url.searchParams.get("limit")),
            returned: 0,
            hasMore: false,
            nextAfterSeq: after,
          },
        });
  };
  try {
    const runtime = runParticipantRuntime({
      ...identity,
      afterSeq: 0,
      authToken: null,
      capabilities: { workKinds: ["text"] },
      displayName: "Probe",
      runtimeKind: "generic_agent",
      serviceUrl: "https://example.invalid",
      replayMode: h.transport,
      webSocketFactory: factory,
      workKinds: ["text"],
      once: h.once,
      claimRefreshMs: 30000,
      shutdownTimeoutMs: deadline,
      reconnect: { baseDelayMs: 0, maxDelayMs: 0 },
      executor: async ({ signal }) => {
        executions++;
        running++;
        signal.addEventListener(
          "abort",
          () => {
            if (running > 0) aborted++;
          },
          { once: true },
        );
        await work.wait;
        running--;
        return { result: {} };
      },
      hooks: {
        onError: (e) => {
          if (e === lateError) lateErrors++;
        },
        onClientReady: (c) => {
          client = c;
          if (h.failure === "delivery")
            c.onEvent((event) => {
              if (event.seq === (h.transport === "rest" ? 1 : 2))
                throw new Error("delivery interrupted");
            });
          return async () => {
            record(0);
            await disposal.wait;
            if (h.cleanup) await delay("client");
          };
        },
        onReplayComplete: async () => {
          const g = ++starts;
          if (g <= h.drops || (h.kind === "hook" && h.end !== "normal")) await waiting.wait;
          return () => {
            record(g);
            if (h.cleanup) return delay("replay");
          };
        },
      },
    }).then(
      () => {
        result = "done";
      },
      (error: unknown) => {
        result = "rejected";
        timedOut = hasTimeout(error);
        cleanupTimeout = hasTimeout(error, "cleanup");
      },
    );
    await turn();
    for (let g = 1; g <= h.drops + 1; g++) {
      const socket = sockets[g - 1];
      if (!socket) break;
      if (h.transport === "websocket") socket.event(g);
      if (h.kind === "active" && h.pair) socket.event(2);
      if (h.kind === "active" && h.holdSocket) socket.holdClose = true;
      if ((h.kind !== "hook" || h.late === "before") && g > h.drops) {
        waiting.release();
        await turn();
      }
      socket.frame({ op: "replay.complete", controlEpoch: g, ...identity });
      await turn();
      if (g <= h.drops) {
        client?.disconnect();
        await turn();
      }
    }
    if (h.kind !== "hook") {
      waiting.release();
      await turn();
    }
    if (h.kind !== "hook" || h.late !== "during") disposal.release();
    if (h.kind === "hook" && h.end === "normal") work.release();
    /** A socket error may precede the close by a full turn. Delivery recovery replaces the socket itself. */
    const interrupt = async () => {
      const current = sockets.at(-1);
      if (h.failure === "after-reply" && h.kind === "drain" && h.end === "drop") {
        if (h.stage === "claim") claim.release();
        else completion.release();
        return;
      }
      if (h.failure === "delivery") {
        current?.event(h.transport === "rest" ? 1 : 2);
        await turn();
        return;
      }
      if (h.failure === "socket-error") {
        current?.emit("error", new Error("socket lost"));
        await turn();
      }
      current?.close();
    };
    if (h.kind === "active" && h.end === "drop") await interrupt();
    if (h.reconnectDuringWork) {
      await interrupt();
      await vi.advanceTimersByTimeAsync(0);
      await turn();
      early = aborted !== 0 || result !== "running" || cleanups.length > 0;
    }
    if (h.end === "close") client?.close();
    if (h.end === "pause") sockets.at(-1)?.event(h.drops + 4);
    await turn();
    if (h.kind === "active") {
      await vi.advanceTimersByTimeAsync(deadline - 1);
      early ||= result !== "running" || cleanups.length > 0 || !aborted;
    }
    if (h.kind === "hook" && h.late === "during") {
      waiting.release();
      await turn();
      cleanedOnArrival = cleanups.length === starts + 1;
      disposal.release();
      await turn();
    }
    const beforeRelease = result === "running" ? "running" : "settled";
    if (h.kind === "drain") {
      early = executions > 0 || claims.length !== 1;
      if (h.end === "drop" && h.stage === "claim") await interrupt();
      else {
        claim.release();
        await turn();
        if (!h.lose) early ||= result !== "running" || executions !== 1 || completions > 0;
        work.release();
        await turn();
        if (!h.lose) early ||= result !== "running" || completions !== 1;
        if (h.end === "drop") await interrupt();
      }
      if (h.end === "drop") {
        await turn();
        if (h.cleanup) {
          await vi.advanceTimersByTimeAsync(deadline - 1);
          early ||= result !== "running";
          await vi.advanceTimersByTimeAsync(1);
        } else await vi.advanceTimersByTimeAsync(deadline);
        claim.release();
      }
      completion.release();
    } else if (h.kind === "active" && h.stalled) await vi.advanceTimersByTimeAsync(1);
    else work.release();
    await turn();
    if (h.kind === "hook" && h.late === "after") {
      waiting.release();
      await turn();
      cleanedOnArrival = cleanups.length === starts + 1;
    }
    if (h.cleanup && h.kind === "active" && !h.stalled) {
      early ||= result !== "running";
      await vi.advanceTimersByTimeAsync(1);
      await turn();
    }
    const atDeadline = { result, timedOut: cleanupTimeout, order: [...cleanups] };
    unblock.release();
    await turn();
    observe("shutdown", {
      ...(h.cleanup ? { atDeadline, lateErrors } : {}),
      sockets: sockets.length,
      starts,
      claims,
      executions,
      completions,
      aborted,
      beforeRelease,
      releasedWhileActive,
      timedOut,
      early,
      result,
      paused: client?.debugInfo().pausedReason,
      cleanups: [...cleanups],
      cleanedOnArrival,
    });
    for (const socket of sockets)
      if (socket.holdClose) {
        socket.holdClose = false;
        socket.close();
      }
    work.release();
    waiting.release();
    disposal.release();
    await Promise.race([runtime, turn()]);
  } finally {
    for (const gate of [waiting, work, disposal, claim, completion, unblock]) gate.release();
    client?.close();
    await turn();
    globalThis.fetch = source;
    vi.useRealTimers();
  }
}
type Outcome = ReturnType<typeof model>;
/** Hold every checkpoint to the model, including when an executor refuses to stop. */
function shutdown(law: string, enumerated: History[], corrupt: (value: Outcome) => Outcome) {
  return {
    id: `runtime-${law}`,
    histories: { enumerated, states: ["rest", "websocket"] },
    reached: (h: History) => [h.transport],
    driver: drive,
    model,
    check: (_: History, trace: readonly Observation[], owed: Outcome) =>
      differs("shutdown", law, trace[0]?.value, owed) ?? pass,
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
  ...shutdown("hook", hooks, (v) => ({ ...v, cleanups: [] })),
  owns: ["packages/client/src/participant-runtime-client.ts#runParticipantRuntime"],
  law: {
    statement:
      "For every replay hook run its cleanup once, including callbacks returned after shutdown begins, without waiting for pending hooks.",
    authority: `${decision} and RunParticipantRuntimeHooks.onReplayComplete`,
    limits: "Up to two retired hooks and a held client cleanup. Successful disposals.",
  },
});
oracleProperty({
  ...shutdown("active", active, (v) => ({ ...v, aborted: 0 })),
  owns: [
    "packages/client/src/participant-runtime-client.ts#runParticipantRuntime",
    "packages/client/src/participant-runtime-client.ts#WorkerLifetime.run",
    "packages/client/src/participant-runtime-client.ts#WorkerLifetime.stop",
    "packages/client/src/participant-runtime-client.ts#WorkerLifetime.settle",
    "packages/client/src/participant-runtime-client.ts#withShutdownTimeout",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.close",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.enterPausedState",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.runClaimableTasks",
  ],
  law: {
    statement:
      "For every interrupted worker abort active execution and wait for settlement or report a timeout before releasing resources.",
    authority: decision,
    limits:
      "Explicit close and terminal pause, continuous reconnect, up to two executors and a stalled close handshake.",
  },
});
oracleProperty({
  ...shutdown("drain", drains, (v) => ({ ...v, early: true })),
  owns: [
    "packages/client/src/participant-runtime-client.ts#runParticipantRuntime",
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
  ],
  law: {
    statement:
      "For every successful one-shot run wait for the claim result, any execution and final reply before exit.",
    authority: "participant-runtime-client.test.ts, waits for replayed once-mode task settlement",
    limits: "One selected task on the last connection. Claim won or lost.",
  },
});

oracleProperty({
  ...shutdown("interruption", losses, (v) => ({ ...v, result: "done" })),
  owns: [
    "packages/client/src/participant-runtime-client.ts#runParticipantRuntime",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.attachPreparedTransport",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.endGeneration",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.interruptOneShot",
    "packages/client/src/participant-runtime-client.ts#WorkerLifetime.stop",
    "packages/client/src/participant-runtime-client.ts#WorkerLifetime.settle",
  ],
  law: {
    authority: decision,
    statement:
      "For every one-shot connection loss during a claim, execution or completion, abort active work, reject after bounded cleanup and never replay an uncertain command.",
    limits:
      "Up to two earlier recoverable disconnects, one lost or just received reply, up to two executors. Explicit stop and continuous workers have separate policies.",
  },
});

oracleProperty({
  ...shutdown("cleanup", disposalSchedules, (v) => ({ ...v, lateErrors: 7 })),
  owns: [
    "packages/client/src/participant-runtime-client.ts#runParticipantRuntime",
    "packages/client/src/participant-runtime-client.ts#withShutdownTimeout",
  ],
  law: {
    authority: decision,
    statement:
      "For every interrupted one-shot worker with stalled cleanup, reject at the shared deadline with a cleanup timeout, then finish callbacks sequentially and report any late error.",
    limits:
      "One held callback, up to two callbacks in reverse order. One stalled or cooperative executor, or an unanswered claim or completion.",
  },
});
