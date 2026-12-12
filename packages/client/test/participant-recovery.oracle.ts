/**
 * ParticipantRuntimeClient retries an unfinished event without overlapping its
 * handlers. This covers delivery and graceful close in participant-runtime-client
 * and serial-event-delivery, plus final acknowledgment in participant-cursor-writer.
 *
 *   client.onEvent(handle) // → ordered callbacks, one complete event at a time
 *   await client.reconnect() // → retry from the handled cursor after repair
 *   await client.waitForReplayComplete() // → past all prior handlers
 *   await client.closeAndWait() // → settled handlers and durable progress, or rejection
 *   await ParticipantRuntimeClient.create(config) // → resume from the store
 *
 * Why can a socket be open while replay is still waiting? A handler may ignore
 * its deadline. The transport can change before that invocation returns.
 * Likewise a failed write can still be reporting its error when a host closes.
 *
 * For every throw, rejection or timeout, only events whose entire handler
 * snapshot succeeded count as handled (README, Delivery and Side-Effect Contract).
 * For every failing sequence, pause at its limit and let explicit repair retry
 * that sequence with a fresh budget (Recovery, Errors, and Diagnostics).
 * For every replacement, hold callbacks and replay completion until the prior
 * handler settles, even across multiple sockets. For every graceful close,
 * include retired handlers under the same deadline (Graceful Shutdown).
 * For every restart, a non-null store outranks afterSeq and only acknowledged
 * writes advance persistence (Durable Cursors and Recent Events).
 * For every shutdown with pending progress after a preexisting failed cycle,
 * allow one fresh bounded cycle within the deadline, even inside onError.
 * Reject if progress remains. Decision by Kevin Frilot (GitHub dungle-scrubs),
 * 2026-12-12, on replacement, shutdown and final retries.
 *
 * The model counts successful prefixes, failures per event and write attempts
 * directly from each schedule. The driver supplies ordered frames, holds
 * promises across checkpoints and reads the callbacks, errors, cursor store
 * and public diagnostics. One atomic-maximum store, no process crashes or
 * network backoff. The separate worker oracle checks executor lifetimes.
 */
import { gate, tick, prepare, type Observe } from "./participant-oracle-fixture.js";
import { differs, oracleProperty, pass, type Observation } from "@tanstack/oracles";
import { vi } from "vitest";
import {
  type ParticipantRuntimeClient,
  ParticipantRuntimeCursorPersistError,
  ParticipantRuntimeShutdownError,
} from "../src/index.js";

const authority = "Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12";
const deadline = 40;
const modes = ["websocket", "rest"] as const;
type Mode = (typeof modes)[number];
type Retry = {
  readonly mode: Mode;
  readonly limit: number;
  readonly failures: number;
  readonly fault: "throw" | "reject" | "timeout";
  readonly index: number;
  readonly repair: boolean;
};
type Replace = {
  readonly route: "manual" | "worker";
  readonly timeout: boolean;
  readonly drops: number;
  readonly frames: "events" | "marker" | "none";
  readonly end: "release" | "reject" | "close" | "stall";
};
type Restart = {
  readonly mode: Mode;
  readonly stored: number | null;
  readonly hint: number;
  readonly ack: "late" | "current" | "never";
};
type Flush = {
  readonly mode: Mode;
  readonly attempts: number;
  readonly short?: boolean;
  readonly handler?: "stalled" | "finishes";
  readonly batched?: boolean;
  readonly timing: "callback" | "active" | "later";
  readonly fault: "throw" | "reject" | "timeout";
  readonly recover: "first" | "last" | "never";
};

/** Exercise both ends of the handler snapshot and the two sides of exhaustion. */
const prefixes: Retry[] = [],
  budgets: Retry[] = [],
  restarts: Restart[] = [],
  writes: Flush[] = [];
for (const mode of modes) {
  for (const fault of ["throw", "reject", "timeout"] as const) {
    for (const index of [0, 1]) {
      prefixes.push({
        mode,
        limit: 1,
        failures: 1,
        index,
        fault,
        repair: false,
      });
      for (const limit of [1, 2, 5]) {
        budgets.push({
          mode,
          limit,
          failures: limit - 1,
          index,
          fault,
          repair: false,
        });
        budgets.push({
          mode,
          limit,
          failures: limit,
          index,
          fault,
          repair: true,
        });
      }
    }
    for (const attempts of [1, 2, 4])
      for (const timing of ["callback", "active", "later"] as const)
        for (const recover of ["first", "last", "never"] as const)
          writes.push({ mode, attempts, timing, fault, recover });
  }
  for (const timing of ["callback", "active", "later"] as const)
    writes.push({
      mode,
      attempts: 2,
      timing,
      short: true,
      fault: "timeout",
      recover: "never",
    });
  for (const handler of ["stalled", "finishes"] as const)
    for (const batched of [false, true])
      writes.push({
        mode,
        handler,
        batched,
        attempts: 1,
        timing: "later",
        fault: "throw",
        recover: "first",
      });
  for (const stored of [null, 0, 2, 5])
    for (const hint of [0, 3, 8])
      for (const ack of ["current", "late", "never"] as const)
        restarts.push({ mode, stored, hint, ack });
}
const replacements: Replace[] = [],
  closes: Replace[] = [];
for (const route of ["manual", "worker"] as const)
  for (const timeout of [false, true])
    for (const drops of [1, 2]) {
      for (const frames of ["events", "marker"] as const)
        for (const end of ["release", "reject"] as const)
          replacements.push({ route, timeout, drops, frames, end });
      for (const frames of ["none", "events"] as const)
        for (const end of ["close", "stall"] as const)
          closes.push({ route, timeout, drops, frames, end });
    }

/** The README makes sequence 1 safe before either of two adjacent events can fail. */
function retryModel(h: Retry) {
  const calls = ["1.0", "1.1"],
    attempts: string[] = [],
    resumes = [0];
  let handled = 1;
  const exhausted = h.failures >= h.limit;
  for (const seq of [2, 3]) {
    for (let n = 1; n <= Math.min(h.failures, h.limit); n++) {
      calls.push(`${seq}.0`);
      if (h.index === 1) calls.push(`${seq}.1`);
      attempts.push(
        `${seq}.${h.index}.${n}.${h.fault === "timeout" ? "event_handler_timeout" : "event_handler_failed"}`,
      );
      if (n < h.limit || h.repair) resumes.push(seq - 1);
    }
    if (exhausted && !h.repair) break;
    calls.push(`${seq}.0`, `${seq}.1`);
    handled = seq;
  }
  return {
    calls,
    attempts,
    resumes,
    handled,
    persisted: handled,
    pauses: exhausted ? (h.repair ? [1, 2] : [1]) : [],
    paused: exhausted && !h.repair ? "delivery_retry_exhausted" : null,
  };
}

/** Opening changes the peer, never the lifetime of the held invocation. */
function replacementModel(h: Replace) {
  const closing = h.end === "close" || h.end === "stall";
  const delivered = !closing && h.frames === "events";
  return {
    opens: h.drops + 1,
    held: [1],
    heldReplay: "waiting",
    heldCursor: 0,
    calls: delivered ? [1, 1, 2] : [1],
    persisted: delivered ? 2 : 0,
    replay: closing ? "waiting" : "ready",
    beforeDeadline: "waiting",
    result: !closing ? "waiting" : h.end === "stall" ? "timeout" : "ok",
  };
}

/** Only the atomic maximum survives a restart. A missing value selects the hint. */
function restartModel(h: Restart) {
  const initial = h.stored ?? h.hint;
  const head = initial + 2;
  const persisted = h.ack === "never" ? initial : head;
  return {
    initial,
    held: initial,
    handled: head,
    persisted,
    pending: h.ack === "never" ? head : null,
    status: h.ack === "never" ? "incomplete" : "ok",
    resume: persisted,
  };
}

/** The final budget starts after all attempts in the earlier cycle. */
function flushModel(h: Flush) {
  const success = h.recover !== "never";
  const head = h.timing === "active" || h.handler === "finishes" ? 2 : 1;
  const earlier = h.batched ? 0 : h.attempts;
  const final = h.short ? Number(h.timing !== "active") : h.recover === "first" ? 1 : h.attempts;
  return {
    targets: [
      ...Array<number>(earlier).fill(1),
      ...Array<number>(final).fill(h.handler ? 1 : head),
      ...(h.handler === "finishes" ? [2] : []),
    ],
    cycles: h.batched ? 0 : h.short ? Number(h.timing !== "active") : success ? 1 : 2,
    handled: head,
    persisted: success ? head : 0,
    pending: success ? null : head,
    result: h.short || h.handler === "stalled" ? "timeout" : success ? "ok" : "incomplete",
  };
}

/** Keep a missing resolution observable instead of hanging the driver. */
function resultOf(p: Promise<unknown>, success = "ok") {
  let result = "waiting";
  void p.then(
    () => {
      result = success;
    },
    (e: unknown) => {
      result = e instanceof ParticipantRuntimeShutdownError ? e.reason : "rejected";
    },
  );
  return () => result;
}

/** Retry from the requested cursor, never from a prediction of the failed event. */
async function retry(h: Retry, observe: Observe) {
  const { client, sockets, reads, errors } = await prepare({
    mode: h.mode,
    limit: h.limit,
    timeout: 5,
  });
  const calls: string[] = [],
    pauses: number[] = [],
    resumes: number[] = [];
  const counts = new Map<number, number>();
  let held = gate();
  for (const index of [0, 1])
    client.onEvent(({ seq }) => {
      calls.push(`${seq}.${index}`);
      if (seq === 1 || index !== h.index) return;
      const count = (counts.get(seq) ?? 0) + 1;
      counts.set(seq, count);
      if (count > h.failures) return;
      if (h.fault === "throw") throw Error("handler");
      if (h.fault === "reject") return Promise.reject(Error("handler"));
      return held.wait;
    });
  try {
    await client.open();
    for (let g = 0; g <= 2 * h.limit + 1; g++) {
      const socket = sockets[g];
      if (!socket) break;
      const after = h.mode === "rest" ? reads[g] : socket.after;
      if (after === undefined) break;
      resumes.push(after);
      socket.marker();
      await tick();
      for (let seq = after + 1; seq <= 3; seq++) socket.push(seq);
      await tick(5);
      held.release();
      held = gate();
      await tick();
      if (client.debugInfo().pausedReason !== null) {
        pauses.push(client.debugInfo().lastHandledSeq);
        if (!h.repair) break;
        resultOf(client.reconnect());
        await tick();
      }
    }
    const d = client.debugInfo();
    observe("delivery", {
      calls,
      attempts: errors,
      resumes,
      handled: d.lastHandledSeq,
      persisted: d.lastPersistedSeq,
      pauses,
      paused: d.pausedReason,
    });
  } finally {
    held.release();
    client.close();
    await tick();
  }
}

/** Let the task loop or an explicit reconnect replace an occupied connection. */
async function replace(h: Replace, observe: Observe) {
  const { client, sockets } = await prepare({
    mode: "websocket",
    timeout: h.timeout ? 5 : 200,
  });
  const held = gate(),
    calls: number[] = [];
  client.onEvent(async ({ seq }) => {
    calls.push(seq);
    if (calls.length > 1) return;
    await held.wait;
    if (h.end === "reject") throw Error("retired");
  });
  const worker =
    h.route === "worker"
      ? client.runClaimableTasks({
          once: false,
          claimRefreshMs: 1000,
          shouldClaimTask: () => false,
          executor: async () => ({ result: {} }),
        })
      : undefined;
  if (worker) resultOf(worker);
  try {
    await client.open();
    sockets[0]?.marker();
    await tick();
    sockets[0]?.push(1);
    await tick(h.timeout ? 5 : 0);
    for (let i = 1; i <= h.drops; i++) {
      if (h.route === "manual") resultOf(client.reconnect());
      else if (i > 1 || !h.timeout) client.disconnect();
      await tick();
    }
    const replay = resultOf(client.waitForReplayComplete(), "ready");
    const last = sockets[h.drops];
    if (h.frames === "events") {
      last?.push(1);
      last?.push(2);
    }
    if (h.frames !== "none") last?.marker();
    await tick();
    const before = {
      opens: sockets.length,
      held: [...calls],
      heldReplay: replay(),
      heldCursor: client.debugInfo().lastHandledSeq,
    };
    const closing = h.end === "close" || h.end === "stall";
    const result = closing ? resultOf(client.closeAndWait()) : () => "waiting";
    await tick(deadline - 1);
    const beforeDeadline = result();
    if (h.end !== "stall") held.release();
    await tick(1);
    observe("replacement", {
      ...before,
      calls: [...calls],
      persisted: client.debugInfo().lastPersistedSeq,
      replay: closing ? before.heldReplay : replay(),
      beforeDeadline,
      result: result(),
    });
  } finally {
    held.release();
    client.close();
    await tick();
    if (worker) await Promise.race([worker.catch(() => {}), tick()]);
  }
}

/** Let a timed-out write arrive after the coalesced high-water mark. */
async function restart(h: Restart, observe: Observe) {
  const store = { value: h.stored },
    hold = gate();
  const { client, sockets } = await prepare({
    mode: h.mode,
    store,
    hint: h.hint,
    attempts: 2,
    write: (n, ack) => {
      if (h.ack === "never") throw Error("offline");
      if (n === 1) return hold.wait.then(ack);
      ack();
    },
  });
  client.onEvent(() => {});
  try {
    await client.open();
    const initial = client.debugInfo().lastHandledSeq;
    sockets[0]?.marker();
    await tick();
    const base = h.stored ?? h.hint;
    sockets[0]?.push(base + 1);
    sockets[0]?.push(base + 2);
    await tick();
    const held = client.debugInfo().lastPersistedSeq;
    if (h.ack === "late") await tick(7);
    hold.release();
    await tick(3);
    const status = resultOf(client.closeAndWait());
    await tick(deadline);
    const d = client.debugInfo();
    const next = await prepare({ mode: h.mode, hint: h.hint, store });
    try {
      next.client.onEvent(() => {});
      await next.client.open();
      observe("restart", {
        initial,
        held,
        handled: d.lastHandledSeq,
        persisted: d.lastPersistedSeq,
        pending: d.pendingCursorSeq,
        status: status(),
        resume: h.mode === "rest" ? next.reads[0] : next.sockets[0]?.after,
      });
    } finally {
      next.client.close();
    }
  } finally {
    hold.release();
    client.close();
    await tick();
  }
}

/** Enter shutdown on the last write, in its error callback, or after it unwinds. */
async function flush(h: Flush, observe: Observe) {
  const hold = gate(),
    handler = gate();
  let result: (() => string) | undefined,
    cycles = 0;
  const close = (client: ParticipantRuntimeClient) => {
    result ??= resultOf(client.closeAndWait());
  };
  const { client, sockets, targets } = await prepare({
    mode: h.mode,
    attempts: h.attempts,
    eventCount: h.batched ? 3 : 1,
    shutdown: h.short ? 3 : deadline,
    error: (e, c) => {
      if (e instanceof ParticipantRuntimeCursorPersistError) {
        cycles++;
        if (h.timing === "callback" && cycles === 1) close(c);
      }
    },
    write: (n, ack) => {
      if (
        (h.batched || n > h.attempts) &&
        (h.recover === "first" || (h.recover === "last" && n === 2 * h.attempts))
      ) {
        ack();
        return;
      }
      if (h.timing === "active" && n === h.attempts)
        return hold.wait.then(() => {
          throw Error("offline");
        });
      if (h.fault === "timeout") return new Promise<void>(() => {});
      if (h.fault === "throw") throw Error("offline");
      return Promise.reject(Error("offline"));
    },
  });
  client.onEvent(({ seq }) => {
    if (h.handler && seq === 2) return handler.wait;
  });
  try {
    await client.open();
    sockets[0]?.marker();
    await tick();
    sockets[0]?.push(1);
    const lastStart = (h.attempts - 1) * (h.fault === "timeout" ? 6 : 1);
    await tick(lastStart);
    if (h.timing === "active") {
      sockets[0]?.push(2);
      await tick();
      close(client);
      if (!h.short) hold.release();
    } else if (h.timing === "later") {
      await tick(6);
      if (h.handler) {
        sockets[0]?.push(2);
        await tick();
      }
      close(client);
      if (h.handler === "finishes") {
        await tick(deadline - 1);
        handler.release();
      }
    }
    await tick(deadline + 6);
    const d = client.debugInfo();
    observe("flush", {
      targets: [...targets],
      cycles,
      handled: d.lastHandledSeq,
      persisted: d.lastPersistedSeq,
      pending: d.pendingCursorSeq,
      result: result?.(),
    });
  } finally {
    hold.release();
    handler.release();
    client.close();
    await tick();
  }
}

/** Every enumerated boundary gets a named reach count. */
function states(h: Retry | Replace | Restart | Flush) {
  if ("route" in h)
    return [h.route, h.frames, h.end, `drops-${h.drops}`, h.timeout ? "timeout" : "busy"];
  if ("timing" in h)
    return [
      h.handler ?? "idle",
      h.batched ? "throttled" : "immediate",
      h.mode,
      h.fault,
      h.timing,
      h.recover,
      h.short ? "deadline" : "budget",
    ];
  if ("stored" in h)
    return [
      h.mode,
      h.ack,
      h.stored === null ? "empty" : h.stored < h.hint ? "below" : "at-or-above",
    ];
  return [
    h.mode,
    h.fault,
    `index-${h.index}`,
    `limit-${h.limit}`,
    h.repair ? "repair" : "automatic",
  ];
}

/** Isolate each transport and clock. Only the check compares public observations. */
function recovery<H extends Retry | Replace | Restart | Flush, T>(
  law: string,
  enumerated: H[],
  model: (h: H) => T,
  drive: (h: H, observe: Observe) => Promise<void>,
  corrupt: (v: T) => T,
) {
  return {
    id: `participant-recovery-${law}`,
    histories: { enumerated, states: [...new Set(enumerated.flatMap(states))] },
    reached: states,
    model,
    driver: async (h: H, observe: Observe) => {
      const source = globalThis.fetch;
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
      try {
        await drive(h, observe);
      } catch (error) {
        observe("error", String(error));
      } finally {
        globalThis.fetch = source;
        vi.useRealTimers();
      }
    },
    check: (_: H, trace: readonly Observation[], owed: T) =>
      differs(
        "recovery",
        law,
        trace.map((o) => o.value),
        [owed],
      ) ?? pass,
    calibrations: [
      {
        name: `wrong ${law}`,
        law,
        history: { enumerated: 0 },
        corrupt: (trace: readonly Observation[]) =>
          trace.map((o) => ({ ...o, value: corrupt(o.value as T) })),
      },
    ],
  };
}
oracleProperty({
  ...recovery("prefix", prefixes, retryModel, retry, (v) => ({
    ...v,
    handled: 3,
  })),
  owns: [
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.handleDeliveryOutcome",
  ],
  law: {
    statement: "For every failed handler only the fully successful prefix advances the cursor.",
    authority: "Client README, Delivery and Side-Effect Contract",
    limits: "Two handlers, throw, rejection or timeout at either index.",
  },
});
oracleProperty({
  ...recovery("budget", budgets, retryModel, retry, (v) => ({
    ...v,
    paused: "delivery_retry_exhausted",
  })),
  owns: [
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.recoverFromDeliveryFailure",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.reconnect",
  ],
  law: {
    statement:
      "For every failing sequence pause at its limit and resume at the failed event on explicit repair.",
    authority: "Client README, Recovery, Errors, and Diagnostics",
    limits: "Limits 1, 2 and 5, adjacent events on both live transports.",
  },
});
oracleProperty({
  ...recovery("serial", replacements, replacementModel, replace, (v) => ({
    ...v,
    held: [1, 1],
  })),
  owns: [
    "packages/protocol/src/serial-event-delivery.ts",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.replaceDelivery",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.handleMessage",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.onEvent",
  ],
  law: {
    statement:
      "For every replacement hold callbacks and replay completion until the prior invocation settles.",
    authority,
    limits: "One or two WebSocket replacements, explicit or through the task loop.",
  },
});
oracleProperty({
  ...recovery("close", closes, replacementModel, replace, (v) => ({
    ...v,
    beforeDeadline: "ok",
  })),
  owns: [
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.closeAndWait",
    "packages/protocol/src/serial-event-delivery.ts#SerialEventDelivery.waitForSettlement",
  ],
  law: {
    statement:
      "For every graceful close wait for retired invocations under the same deadline and report timeout if still running.",
    authority,
    limits: "One occupied connection, up to two replacements and an immediate socket close.",
  },
});
oracleProperty({
  ...recovery("restart", restarts, restartModel, restart, (v) => ({
    ...v,
    resume: -1,
  })),
  owns: [
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.create",
    "packages/client/src/participant-cursor-writer.ts#ParticipantCursorWriter.update",
  ],
  law: {
    statement:
      "For every restart resume from the durable maximum when present and advance persistence only on acknowledgment.",
    authority: "Client README, Durable Cursors and Recent Events",
    limits: "Two events, coalesced writes, missing or late acknowledgment.",
  },
});
oracleProperty({
  ...recovery("flush", writes, flushModel, flush, (v) => ({
    ...v,
    targets: [],
  })),
  owns: [
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.settleGracefulShutdown",
    "packages/client/src/participant-cursor-writer.ts",
  ],
  law: {
    statement:
      "For every graceful close with progress pending after an earlier failed cycle give it one fresh bounded cycle within the deadline and reject if unacknowledged.",
    authority,
    limits:
      "One or two events, 1, 2 or 4 attempts, outages lasting through the final attempt or clearing in time.",
  },
});
