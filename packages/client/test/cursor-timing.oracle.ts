/**
 * ParticipantRuntimeClient must persist handled progress through overlapping
 * notifications, failed attempts and shutdown. The client owns the deadline
 * and diagnostics. ParticipantCursorWriter owns the serialized write budget.
 *
 *   client.onEvent(handle) // → reaching the event threshold requests a write
 *   client.close() // → joins an unexpired write even inside the store
 *   client.onError(report) // → one terminal error after capped exponential waits
 *   client.debugInfo() // → failed attempts counted, only confirmed writes persisted
 *   await client.closeAndWait() // → final progress saved or incomplete phases reported
 *
 * For every threshold crossing, even during write settlement, give newer
 * progress a write opportunity (ParticipantRuntimeCursorPersistPolicy).
 * For every stop inside a write, preserve serialization and the final retry
 * cycle (README, Durable Cursors and Graceful Shutdown). For every retry,
 * double the delay from the prior failure up to the cap (Delivery and
 * Side-Effect Contract). For every exhausted budget, count every failure
 * and report the last attempt once (ParticipantRuntimeCursorPersistError).
 *
 * For every graceful close, repeated calls share settlement. A newer target
 * shares remaining attempts, getting a fresh cycle only if never attempted.
 * The deadline ends cursor retries and releases timer references without
 * suppressing a later handler abort. For every rejection, report only open
 * sockets, unsettled delivery and actually unacknowledged cursor work.
 * Decisions by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12.
 *
 * The model projects timed attempts, acknowledged prefixes and unsettled
 * obligations from each schedule. The public client runs with ordered frames,
 * one atomic-maximum store and a virtual Node clock. Ties at the shutdown
 * deadline and stores that regress durable state are outside these histories.
 */
import { oracleProperty } from "@tanstack/oracles";
import { vi } from "vitest";
import {
  ParticipantRuntimeCursorPersistError,
  ParticipantRuntimeShutdownError,
  type ParticipantRuntimeClient,
} from "../src/index.js";
import { gate, prepare, scheduledLaw, tick } from "./participant-oracle-fixture.js";

const authority = "Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12";
const modes = ["websocket", "rest"] as const;
type Mode = (typeof modes)[number];

const timing = scheduledLaw("cursor-timing", "cursor");

/** Public progress must match both the write log and the next startup position. */
function progress(client: ParticipantRuntimeClient) {
  const d = client.debugInfo();
  return {
    handled: d.lastHandledSeq,
    persisted: d.lastPersistedSeq,
    pending: d.pendingCursorSeq,
    failures: d.cursorPersistFailureCount,
  };
}
type Crossing = { mode: Mode; fail: boolean; offset: number };
const crossings: Crossing[] = [];
for (const mode of modes)
  for (const fail of [false, true])
    for (const offset of [-8, -1, 0, 1, 8]) crossings.push({ mode, fail, offset });

/** Vary the relative promise turns without advancing a timer between completions. */
async function crossing(h: Crossing) {
  const first = gate(),
    second = gate(),
    store = { value: null as number | null };
  const { client, sockets, targets } = await prepare({
    mode: h.mode,
    store,
    policy: { intervalMs: 2 },
    write: (n, ack) => {
      // A third call is observable even if a broken writer would repeat forever.
      if (n > 2) throw Error("unexpected extra write");
      if (n === 2) return ack();
      return first.wait.then(() => {
        if (h.fail) throw Error("offline");
        ack();
      });
    },
  });
  client.onEvent((e) => (e.seq === 2 ? second.wait : undefined));
  try {
    await client.open();
    sockets[0]?.marker();
    await tick();
    sockets[0]?.push(1);
    sockets[0]?.push(2);
    await tick();
    const [early, late] = h.offset < 0 ? ([second, first] as const) : ([first, second] as const);
    early.release();
    for (let n = 0; n < Math.abs(h.offset); n++) await Promise.resolve();
    late.release();
    await tick(3);
    const next = await prepare({ mode: h.mode, store });
    try {
      await next.client.open();
      next.sockets[0]?.marker();
      await tick();
      const beforeClose = progress(client);
      const resume = h.mode === "rest" ? next.reads[0] : next.sockets[0]?.after;
      client.close();
      await tick();
      return { ...beforeClose, targets: [...targets], resume };
    } finally {
      next.client.close();
    }
  } finally {
    first.release();
    second.release();
    client.close();
    await tick();
  }
}
oracleProperty({
  ...timing(
    "crossing",
    crossings,
    (h) => [h.mode, h.fail ? "failed" : "healthy", String(h.offset)],
    (h): Awaited<ReturnType<typeof crossing>> => ({
      handled: 2,
      persisted: 2,
      pending: null,
      targets: [1, 2],
      resume: 2,
      failures: Number(h.fail),
    }),
    crossing,
    (v) => ({ ...v, resume: 1 }),
  ),
  owns: [
    "packages/client/src/participant-cursor-writer.ts",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.scheduleCursorPersist",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.persistCursor",
  ],
  law: {
    authority,
    statement:
      "For every threshold crossing, give newer progress a write opportunity even as a previous attempt settles.",
    limits: "Two events, one attempt per cycle, the second write succeeds before restart.",
  },
});

/** Observe rejection promptly even when shutdown starts synchronously in write(). */
function shutdown(client: ParticipantRuntimeClient) {
  const promise = client.closeAndWait();
  const shared = promise === client.closeAndWait();
  let result = "waiting",
    phases: string[] = [],
    at = -1;
  void promise.then(
    () => {
      result = "ok";
      at = Date.now();
    },
    (e: unknown) => {
      at = Date.now();
      result = e instanceof ParticipantRuntimeShutdownError ? e.reason : "unexpected";
      if (e instanceof ParticipantRuntimeShutdownError) phases = [...e.pendingPhases].sort();
    },
  );
  return () => ({ shared, result, phases, at });
}
type Stop = {
  mode: Mode;
  stop: "close" | "await";
  inside: boolean;
  fault: "success" | "reject" | "timeout";
  limit: number;
};
const stops: Stop[] = [];
for (const mode of modes)
  for (const inside of [true, false])
    for (const stop of ["close", "await"] as const)
      for (const limit of [1, 2, 4])
        for (const fault of ["success", "reject", "timeout"] as const)
          stops.push({ mode, inside, stop, fault, limit });

/** Only a graceful stop owes a fresh cycle if the active one fails. */
function stopModel(h: Stop) {
  const failed = h.fault !== "success",
    saved = !failed || h.stop === "await";
  return {
    peak: 1,
    targets: Array<number>(failed ? h.limit + Number(saved) : 1).fill(1),
    result: h.stop === "await" ? "ok" : "immediate",
    handled: 1,
    persisted: Number(saved),
    pending: saved ? null : 1,
    failures: failed ? h.limit : 0,
  };
}
/** Count nested calls before the store returns, excluding expired attempts. */
async function stopping(h: Stop) {
  const hold = gate();
  let active = 0,
    peak = 0,
    read: ReturnType<typeof shutdown> | undefined;
  const stop = () => {
    if (h.stop === "close") client.close();
    else read = shutdown(client);
  };
  const { client, sockets, targets } = await prepare({
    mode: h.mode,
    attempts: h.limit,
    shutdown: 80,
    write: (n, ack) => {
      peak = Math.max(peak, ++active);
      try {
        if (n === 1) {
          if (h.inside) stop();
          else queueMicrotask(stop);
        }
        if (n > h.limit || h.fault === "success") return ack();
        if (h.fault === "timeout") return hold.wait.then(ack);
        return Promise.reject(Error("offline"));
      } finally {
        active--;
      }
    },
  });
  client.onEvent(() => {});
  try {
    await client.open();
    sockets[0]?.marker();
    await tick();
    sockets[0]?.push(1);
    await tick(81);
    return {
      ...progress(client),
      peak,
      targets: [...targets],
      result: read?.().result ?? "immediate",
    };
  } finally {
    hold.release();
    client.close();
    await tick();
  }
}
oracleProperty({
  ...timing(
    "stop",
    stops,
    (h) => [h.mode, h.stop, h.fault, String(h.limit), h.inside ? "inside" : "later"],
    stopModel,
    stopping,
    (v) => ({ ...v, peak: 2 }),
  ),
  owns: [
    "packages/client/src/participant-cursor-writer.ts",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.close",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.closeAndWait",
  ],
  law: {
    authority,
    statement:
      "For every stop inside a write, join the active cycle and preserve the final graceful retry if it fails.",
    limits: "One sequence, up to four attempts, recovered store after the original budget.",
  },
});

type Fault = "throw" | "reject" | "delay" | "timeout";
type Retry = { limit: number; base: number; cap: number; fault: Fault | "mixed"; success: number };
const retries: Retry[] = [];
for (const limit of [1, 2, 4, 7])
  for (const [base, cap] of [
    [2, 20],
    [7, 3],
    [3, 8],
  ] as const)
    for (const fault of ["throw", "reject", "delay", "timeout", "mixed"] as const)
      for (const success of new Set([0, 1, limit]))
        retries.push({ limit, base, cap, fault, success });
const mixed: readonly Fault[] = ["timeout", "throw", "reject", "delay"];
/** A time-ordered fault script shared as input, independent of the predicted schedule. */
function faultAt(h: Retry, n: number) {
  return h.fault === "mixed" ? mixed[(n - 1) % mixed.length] : h.fault;
}
const writeTimeout = 11;
/** Build attempt slots from the total cost of earlier failed attempts. */
function slots(limit: number, base: number, cap: number, duration: (n: number) => number) {
  const starts = [0];
  let delay = base;
  for (let n = 1; n < limit; n++) {
    starts.push((starts.at(-1) ?? 0) + duration(n) + Math.min(delay, cap));
    delay *= 2;
  }
  return starts;
}
function retryModel(h: Retry) {
  const duration = (n: number) =>
    faultAt(h, n) === "delay" ? 4 : faultAt(h, n) === "timeout" ? writeTimeout : 0;
  const times = slots(h.success || h.limit, h.base, h.cap, duration);
  const errors = h.success
    ? []
    : [
        {
          at: (times.at(-1) ?? 0) + duration(h.limit),
          reason: faultAt(h, h.limit) === "timeout" ? "write_timeout" : "write_failed",
          target: 1,
          attempts: h.limit,
          timeout: writeTimeout,
        },
      ];
  return {
    times,
    errors,
    handled: 1,
    persisted: h.success ? 1 : 0,
    pending: h.success ? null : 1,
    failures: h.success ? h.success - 1 : h.limit,
    timers: 0,
  };
}
/** Store completions after a timeout may affect disk but never the writer's acknowledgment. */
async function retry(h: Retry) {
  const times: number[] = [],
    errors: ReturnType<typeof retryModel>["errors"] = [],
    hold = gate();
  let cleaning = false;
  const { client, sockets } = await prepare({
    mode: "websocket",
    attempts: h.limit,
    policy: { retryBaseDelayMs: h.base, retryMaxDelayMs: h.cap, writeTimeoutMs: writeTimeout },
    write: (n, ack) => {
      if (cleaning) return ack();
      times.push(Date.now());
      if (n === h.success) return ack();
      switch (faultAt(h, n)) {
        case "throw":
          throw Error("offline");
        case "reject":
          return Promise.reject(Error("offline"));
        case "delay":
          return new Promise<void>((_, reject) => setTimeout(() => reject(Error("offline")), 4));
        default:
          return hold.wait.then(ack);
      }
    },
    error: (e) => {
      if (e instanceof ParticipantRuntimeCursorPersistError)
        errors.push({
          at: Date.now(),
          reason: e.reason,
          target: e.targetSeq,
          attempts: e.attempts,
          timeout: e.writeTimeoutMs,
        });
      else throw e;
    },
  });
  client.onEvent(() => {});
  try {
    await client.open();
    sockets[0]?.marker();
    await tick();
    sockets[0]?.push(1);
    await tick(500);
    hold.release();
    await tick();
    return { times, errors, ...progress(client), timers: vi.getTimerCount() };
  } finally {
    cleaning = true;
    hold.release();
    client.close();
    await tick();
  }
}
function retryStates(h: Retry) {
  return [
    h.fault,
    `attempts-${h.limit}`,
    h.success ? "saved" : "exhausted",
    h.cap < h.base ? "capped-first" : "growing",
  ];
}
oracleProperty({
  ...timing(
    "delay",
    retries,
    retryStates,
    (h) => retryModel(h).times,
    async (h) => (await retry(h)).times,
    (v) => [...v, 999],
  ),
  owns: ["packages/client/src/participant-cursor-writer.ts"],
  law: {
    authority,
    statement:
      "For every retry measure capped exponential backoff from the preceding failure or timeout.",
    limits: "One to seven attempts with immediate, delayed, mixed and timed-out writes.",
  },
});
oracleProperty({
  ...timing("exhaustion", retries, retryStates, retryModel, retry, (v) => ({
    ...v,
    failures: v.failures + 1,
  })),
  owns: ["packages/client/src/participant-cursor-writer.ts"],
  law: {
    authority,
    statement:
      "For every exhausted cycle count each failure and report one error naming the last target, reason, attempts and timeout.",
    limits: "One sequence, including first and last attempt success controls.",
  },
});

type Late = { limit: number; finish: number; recover: number };
const late: Late[] = [];
for (const limit of [1, 2, 3])
  for (const finish of [1, 3, 5, 7, 9, 13, 19, 23, 29, 31])
    for (const recover of [1, 2, 0]) late.push({ limit, finish, recover });
/** Project one budget onto the first slot that can include sequence two. If none
 * can, the untouched progress gets its own budget after the failed prefix. */
function lateModel(h: Late) {
  const initial = slots(h.limit, 2, 4, () => 2);
  const prefix = initial.filter((t) => t < h.finish);
  const exhausted = prefix.length === h.limit;
  const start = Math.max(h.finish, (prefix.at(-1) ?? 0) + 2);
  const available = exhausted ? initial.map((t) => start + t) : initial.slice(prefix.length);
  const eligible = available.filter((t) => t < 30);
  const success = h.recover > 0 ? eligible[h.recover - 1] : undefined;
  const attempts = eligible.slice(0, h.recover || eligible.length);
  const writes = [...prefix.map((t) => [t, 1]), ...attempts.map((t) => [t, 2])];
  const last = (attempts.at(-1) ?? 0) + 2;
  const result =
    success !== undefined
      ? "ok"
      : attempts.length < h.limit - (exhausted ? 0 : prefix.length) || last >= 30
        ? "timeout"
        : "incomplete";
  return {
    writes,
    result,
    at: result === "timeout" ? 30 : (success ?? last),
    failures: prefix.length + attempts.filter((t) => t + 2 < 30 && t !== success).length,
    persisted: success === undefined ? 0 : 2,
    handled: 2,
    pending: success === undefined ? 2 : null,
  };
}
/** Hold the second handler while close saves the first handled event. */
async function laterProgress(h: Late) {
  const hold = gate(),
    writes: number[][] = [];
  let second = 0;
  const { client, sockets, targets } = await prepare({
    mode: "websocket",
    attempts: h.limit,
    eventCount: 10,
    shutdown: 30,
    policy: { retryBaseDelayMs: 2, retryMaxDelayMs: 4, intervalMs: 100 },
    write: (n, ack) => {
      const seq = targets[n - 1] ?? -1;
      writes.push([Date.now(), seq]);
      if (seq === 2 && ++second === h.recover) return ack();
      return new Promise<void>((_, reject) => setTimeout(() => reject(Error("offline")), 2));
    },
  });
  client.onEvent((e) => (e.seq === 2 ? hold.wait : undefined));
  try {
    await client.open();
    sockets[0]?.marker();
    await tick();
    sockets[0]?.push(1);
    sockets[0]?.push(2);
    await tick();
    const read = shutdown(client);
    await tick(h.finish);
    hold.release();
    await tick(100);
    const { result, at } = read();
    return { writes, result, at, ...progress(client) };
  } finally {
    hold.release();
    client.close();
    await tick();
  }
}
oracleProperty({
  ...timing(
    "late",
    late,
    (h) => [String(h.limit), `recover-${h.recover}`, `finish-${h.finish}`],
    lateModel,
    laterProgress,
    (v) => ({ ...v, writes: [] }),
  ),
  owns: [
    "packages/client/src/participant-cursor-writer.ts",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.settleGracefulShutdown",
  ],
  law: {
    authority,
    statement:
      "For every final cycle share remaining attempts with newer progress, granting a fresh budget only to a target not yet attempted before the deadline.",
    limits:
      "Two events, one to three attempts, two millisecond failures, one overall thirty millisecond deadline.",
  },
});

type Boundary = {
  mode: Mode;
  kind: "write" | "backoff" | "failed" | "saved" | "handler" | "no-store" | "disabled" | "both";
  socket: "closed" | "closing" | "held" | "callback";
};
const boundaries: Boundary[] = [];
for (const mode of modes)
  for (const kind of [
    "write",
    "backoff",
    "failed",
    "saved",
    "handler",
    "no-store",
    "disabled",
    "both",
  ] as const)
    for (const socket of ["closed", "closing", "held", "callback"] as const)
      boundaries.push({ mode, kind, socket });
const handlerDeadline = 25;
function boundaryModel(h: Boundary) {
  const handler = ["handler", "no-store", "both"].includes(h.kind);
  const waiting = ["write", "backoff", "both"].includes(h.kind);
  const pending = waiting || h.kind === "failed";
  const open = h.socket === "held";
  const phases = [
    ...(pending ? ["cursor"] : []),
    ...(handler ? ["delivery"] : []),
    ...(open ? ["socket"] : []),
  ];
  const timeout = handler || waiting || open;
  const result = timeout ? "timeout" : pending ? "incomplete" : "ok";
  return {
    shared: true,
    result,
    listener: h.socket === "callback" ? result : null,
    phases,
    at: timeout ? 4 : h.socket === "closing" ? 3 : 0,
    timers: handler ? 1 : 0,
    referenced: false,
    aborted: handler,
    earlyAbort: false,
    targets: (handler && !waiting) || h.kind === "disabled" ? [] : [1],
    failures: Number(h.kind === "failed" || h.kind === "backoff"),
    handled: handler && !waiting ? 0 : 1,
    persisted: h.kind === "saved" ? 1 : 0,
    pending: pending ? 1 : null,
  };
}
/** Inspect Node's public timer reference state at expiry, then keep the virtual host
 * running until the handler deadline to distinguish unref from cancellation. */
async function boundary(h: Boundary) {
  const hold = gate(),
    captured = vi.spyOn(globalThis, "setTimeout");
  const { client, sockets, targets } = await prepare({
    mode: h.mode,
    shutdown: 4,
    timeout: handlerDeadline,
    noStore: h.kind === "no-store" || h.kind === "disabled",
    eventCount: 5,
    attempts: h.kind === "backoff" ? 3 : 1,
    policy: { retryBaseDelayMs: 12, retryMaxDelayMs: 20, writeTimeoutMs: 19, intervalMs: 50 },
    write: (_, ack) => {
      if (h.kind === "backoff" || h.kind === "failed") throw Error("offline");
      if (h.kind === "saved") return ack();
      return hold.wait.then(ack);
    },
  });
  let aborted = false;
  client.onEvent((e, signal?: AbortSignal) => {
    if (h.kind === "handler" || h.kind === "no-store" || (h.kind === "both" && e.seq === 2)) {
      signal?.addEventListener(
        "abort",
        () => {
          aborted = true;
        },
        { once: true },
      );
      return hold.wait;
    }
  });
  try {
    await client.open();
    const socket = sockets[0];
    if (!socket) throw Error("missing socket");
    socket.marker();
    await tick();
    socket.push(1);
    if (h.kind === "both") socket.push(2);
    await tick();
    const close = socket.close.bind(socket);
    let listener: ReturnType<typeof shutdown> | undefined;
    if (h.socket === "callback") {
      client.onClose(() => {
        listener = shutdown(client);
      });
    } else if (h.socket !== "closed") socket.close = () => {};
    const read = shutdown(client);
    await tick(3);
    if (h.socket === "closing") close();
    await tick(1);
    const timers = vi.getTimerCount(),
      earlyAbort = aborted;
    // The first handler in a two-event history has already cleared its timer.
    const index = captured.mock.calls.map((args) => args[1]).lastIndexOf(handlerDeadline);
    const timer = captured.mock.results[index]?.value as NodeJS.Timeout | undefined;
    const referenced = timers > 0 && timer?.hasRef() === true;
    close();
    await tick(handlerDeadline);
    hold.release();
    await tick(100);
    return {
      ...read(),
      listener: listener?.().result ?? null,
      timers,
      referenced,
      earlyAbort,
      aborted,
      targets: [...targets],
      ...progress(client),
    };
  } finally {
    hold.release();
    captured.mockRestore();
    client.close();
    await tick();
  }
}
function boundaryStates(h: Boundary) {
  return [h.mode, h.kind, h.socket];
}
/** Independently test the rejection details and the lifecycle of remaining work. */
function lifecycle({ phases: _, ...state }: ReturnType<typeof boundaryModel>) {
  return state;
}
oracleProperty({
  ...timing(
    "deadline",
    boundaries,
    boundaryStates,
    (h) => lifecycle(boundaryModel(h)),
    async (h) => lifecycle(await boundary(h)),
    (v) => ({ ...v, referenced: true }),
  ),
  owns: [
    "packages/client/src/participant-cursor-writer.ts",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.closeAndWait",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.createDelivery",
    "packages/protocol/src/serial-event-delivery.ts#SerialEventDelivery.invokeHandler",
  ],
  law: {
    authority,
    statement:
      "For every graceful close share settlement, release cursor timers and let Node exit at the deadline while preserving handler timeout signals.",
    limits: "One socket and one or two events. The handler can remain open beyond shutdown.",
  },
});
oracleProperty({
  ...timing(
    "phases",
    boundaries,
    boundaryStates,
    (h) => boundaryModel(h).phases,
    async (h) => (await boundary(h)).phases,
    (v) => [...v, "extra"],
  ),
  owns: [
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.closeAndWait",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.settleGracefulShutdown",
    "packages/client/src/participant-runtime-client.ts#withShutdownTimeout",
  ],
  law: {
    authority,
    statement:
      "For every rejected close report only unsettled delivery, unclosed sockets and actual unacknowledged progress.",
    limits: "One socket, optional store, up to one active handler.",
  },
});

type Queued = { mode: Mode; stop: "callback" | "active" | "later"; newer: boolean };
const queued: Queued[] = [];
for (const mode of modes)
  for (const stop of ["callback", "active", "later"] as const)
    for (const newer of [true, false]) queued.push({ mode, stop, newer });
/** A failed first attempt has a newer write waiting. Only the later host lets
 * that normal write finish before asking for one final shutdown attempt. */
async function queuedClose(h: Queued) {
  const held = gate();
  let end: ReturnType<typeof shutdown> | undefined;
  const { client, sockets, targets } = await prepare({
    mode: h.mode,
    write: (n) => {
      if (n === 1)
        return held.wait.then(() => {
          throw Error("offline");
        });
      throw Error("offline");
    },
    error: (_e, c) => {
      if (h.stop === "callback") end ??= shutdown(c);
    },
  });
  client.onEvent(() => {});
  try {
    await client.open();
    sockets[0]?.marker();
    await tick();
    sockets[0]?.push(1);
    if (h.newer) sockets[0]?.push(2);
    await tick();
    if (h.stop === "active") end = shutdown(client);
    held.release();
    await tick();
    if (h.stop === "later") end = shutdown(client);
    await tick(50);
    return { targets: [...targets], result: end?.().result };
  } finally {
    held.release();
    client.close();
    await tick();
  }
}
oracleProperty({
  ...timing(
    "queued",
    queued,
    (h) => [h.mode, h.stop, h.newer ? "advanced" : "same"],
    (h): Awaited<ReturnType<typeof queuedClose>> => ({
      targets: h.newer ? (h.stop === "later" ? [1, 2, 2] : [1, 2]) : [1, 1],
      result: "incomplete",
    }),
    queuedClose,
    (v) => ({ ...v, targets: [1] }),
  ),
  owns: [
    "packages/client/src/participant-cursor-writer.ts",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.closeAndWait",
  ],
  law: {
    authority,
    statement:
      "For every graceful close, a queued threshold crossing shares the final cycle when the active attempt fails.",
    limits: "A one-attempt budget, offline store and up to two handled events.",
  },
});
