/**
 * SerialEventDelivery must stop at the active event and advance its cursor
 * only after the last successful handler. Check the callbacks and final
 * settlement of SerialEventDelivery.stop and SerialEventDelivery.drain.
 *
 *   queue.enqueueEvent({ seq: 1 }, 10) // handlers see 1 before the cursor does
 *   queue.enqueueReplayComplete()      // follows event 1
 *   queue.stop()                       // no waiting work starts
 *
 * A replay callback can close the stream while live events already wait.
 * For every stop, discard waiting work, including markers, and refuse later
 * work (stop's contract). The current handler snapshot can still finish.
 * For every event, advance only on success of the entire snapshot (client
 * README, Delivery and Side-Effect Contract). Failure blocks later delivery.
 * The model takes a prefix of a burst and compares calls, outcomes and
 * progress. Check the failure cause or deadline and that timed-out work
 * is aborted and settles before the queue reports settlement (module contract).
 * A controlled deadline covers timeout without a wall clock.
 * The histories fit the queue. Transport retries and persistence are separate.
 */
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import fc from "fast-check";
import { SerialEventDelivery } from "../src/serial-event-delivery.js";

const burst = fc.record({
  start: fc.integer({ min: 0, max: 1000 }),
  handlers: fc.integer({ min: 1, max: 3 }),
  tail: fc.integer({ min: 0, max: 5 }),
  markers: fc.integer({ min: 1, max: 3 }),
  twice: fc.boolean(),
  failEvent: fc.nat(5),
  failHandler: fc.nat(2),
});
type Sample<T> = T extends fc.Arbitrary<infer Value> ? Value : never;
type Burst = Sample<typeof burst>;
type Stop = "idle" | "active" | "event" | "marker" | "never";
type Failure = "success" | "throw" | "reject" | "timeout";
type Observe = (key: string, value: unknown) => void;

/** Queue the burst in one turn so nothing behind the first handler can run early. */
async function deliver(b: Burst, stop: Stop, failure: Failure, observe: Observe) {
  const calls: string[] = [];
  let expire = () => {};
  const cause = new Error("synthetic handler failure");
  let timeoutSignal: AbortSignal | undefined;
  let finished = false;
  const halt = () => {
    queue.stop();
    if (b.twice) queue.stop();
  };
  const queue = new SerialEventDelivery<{ readonly seq: number }>({
    initialSeq: b.start,
    handlerTimeoutMs: 100,
    maxQueueSize: 16,
    maxQueueBytes: 1024,
    clock: {
      setTimeout(fn) {
        expire = fn;
        return fn;
      },
      clearTimeout() {},
    },
    onOutcome(result) {
      if (result.kind === "event-handled") {
        calls.push([result.kind, result.event.seq, result.handlerCount].join("/"));
      } else if (result.kind === "handler-failed" || result.kind === "handler-timeout") {
        const detail =
          result.kind === "handler-timeout" ? result.timeoutMs : result.cause === cause;
        calls.push([result.kind, result.event.seq, result.handlerIndex, detail].join("/"));
      } else calls.push(result.kind);
      if (
        (result.kind === "replay-complete" && stop === "marker") ||
        (result.kind === "event-handled" && stop === "event")
      )
        halt();
    },
  });
  if (stop === "idle") {
    queue.enqueueEvent({ seq: b.start + 1 }, 10);
    queue.enqueueReplayComplete();
    halt();
  }
  for (let h = 0; h < b.handlers; h++) {
    queue.onEvent(({ seq }, signal) => {
      calls.push([seq, h, queue.debugInfo().lastHandledSeq].join("/"));
      if (stop === "active" && h === 0) halt();
      if (
        seq !== b.start + 1 + Math.min(b.failEvent, b.tail) ||
        h !== Math.min(b.failHandler, b.handlers - 1)
      )
        return;
      if (failure === "throw") throw cause;
      if (failure === "reject") return Promise.reject(cause);
      if (failure === "timeout") {
        timeoutSignal = signal;
        expire();
        return new Promise<void>((resolve) =>
          setImmediate(() => {
            finished = true;
            resolve();
          }),
        );
      }
    });
  }
  queue.enqueueEvent({ seq: b.start + 1 }, 10);
  for (let i = 0; i < b.markers; i++) queue.enqueueReplayComplete();
  for (let i = 0; i < b.tail; i++) queue.enqueueEvent({ seq: b.start + 2 + i }, 10);
  await queue.waitForSettlement();
  if (failure === "timeout")
    calls.push(["timeout settled", timeoutSignal?.aborted, finished].join("/"));
  if (stop !== "never") {
    queue.enqueueEvent({ seq: b.start + 2 + b.tail }, 10);
    queue.enqueueReplayComplete();
    await queue.waitForSettlement();
  }
  const { lastHandledSeq, halted, queueSize, queueBytes } = queue.debugInfo();
  observe("settled", {
    calls,
    lastHandledSeq,
    halted,
    ...(failure === "success" ? { queueSize, queueBytes } : {}),
  });
}

/** Successful events form a prefix. A failed snapshot contributes calls but no progress. */
function expected(b: Burst, stop: Stop, failure: Failure) {
  const success = failure === "success";
  const count =
    stop === "idle"
      ? 0
      : stop !== "never"
        ? 1
        : success
          ? b.tail + 1
          : Math.min(b.failEvent, b.tail) + 1;
  const calls: string[] = [];
  for (let i = 0; i < count; i++) {
    const failed = !success && i === count - 1;
    const handlers = failed ? Math.min(b.failHandler + 1, b.handlers) : b.handlers;
    const seq = b.start + i + 1;
    for (let h = 0; h < handlers; h++) calls.push([seq, h, seq - 1].join("/"));
    if (failed) {
      const kind = failure === "timeout" ? "handler-timeout" : "handler-failed";
      calls.push([kind, seq, handlers - 1, failure === "timeout" ? 100 : true].join("/"));
    } else calls.push(["event-handled", seq, handlers].join("/"));
    if (i === 0 && !failed) {
      const markers = stop === "never" ? b.markers : stop === "marker" ? 1 : 0;
      calls.push(...Array<string>(markers).fill("replay-complete"));
    }
  }
  if (failure === "timeout") calls.push("timeout settled/true/true");
  return {
    calls,
    lastHandledSeq: b.start + count - (success ? 0 : 1),
    halted: !success || stop !== "never",
    ...(success ? { queueSize: 0, queueBytes: 0 } : {}),
  };
}

const stops = fc.record({
  burst,
  stop: fc.constantFrom<Stop>("never", "active", "event", "marker", "idle"),
});
type Stopping = Sample<typeof stops>;
const stopPoints = ["never", "active", "event", "marker", "idle"] as const;
oracleProperty({
  id: "delivery-stop",
  work: { ratio: 1.01 },
  owns: [
    "packages/protocol/src/serial-event-delivery.ts#SerialEventDelivery.stop",
    "packages/protocol/src/serial-event-delivery.ts#SerialEventDelivery.drain",
  ],
  law: {
    statement:
      "For every stop only the active snapshot may finish, including when stop repeats inside a callback.",
    authority: "SerialEventDelivery.stop JSDoc",
    limits: "Contiguous bursts within both queue limits.",
  },
  histories: {
    arbitrary: stops,
    runs: 40,
    fixedSeeds: [1212],
    states: stopPoints,
    constructed: stopPoints.map((stop) => ({
      name: stop,
      enters: [stop],
      build: ({ burst }: Stopping): Stopping => ({
        burst: { ...burst, tail: 1, markers: 2 },
        stop,
      }),
    })),
  },
  reached: ({ stop }) => [stop],
  model: ({ burst, stop }) => expected(burst, stop, "success"),
  driver: ({ burst, stop }, observe) => deliver(burst, stop, "success", observe),
  check: (_, trace, owed) => differs("settled", "stop", trace[0]?.value, owed) ?? pass,
  calibrations: [
    {
      name: "retained work",
      law: "stop",
      history: { constructed: "active" },
      corrupt: (_, p) => [
        { checkpoint: "settled", value: { ...expected(p.burst, p.stop, "success"), queueSize: 1 } },
      ],
    },
  ],
});

const failures = fc.record({
  burst,
  failure: fc.constantFrom<Failure>("throw", "reject", "timeout", "success"),
});
type Failing = Sample<typeof failures>;
const results = ["success", "throw", "reject", "timeout"] as const;
oracleProperty({
  id: "delivery-cursor",
  work: { ratio: 1 },
  owns: ["packages/protocol/src/serial-event-delivery.ts#SerialEventDelivery.drain"],
  law: {
    statement:
      "For every event only a complete, successful handler snapshot advances the cursor, and failures prevent later delivery.",
    authority: "packages/client/README.md, Delivery and Side-Effect Contract",
    limits: "Failure at any subscriber of any event in the burst. No reconnect.",
  },
  histories: {
    arbitrary: failures,
    runs: 40,
    fixedSeeds: [1212],
    states: results,
    constructed: results.map((failure) => ({
      name: failure,
      enters: [failure],
      build: ({ burst }: Failing): Failing => ({
        burst: { ...burst, tail: 2, failEvent: 0, failHandler: 2 },
        failure,
      }),
    })),
  },
  reached: ({ failure }) => [failure],
  model: ({ burst, failure }) => expected(burst, "never", failure),
  driver: ({ burst, failure }, observe) => deliver(burst, "never", failure, observe),
  check: (_, trace, owed) => differs("settled", "cursor", trace[0]?.value, owed) ?? pass,
  calibrations: [
    {
      name: "advance past rejection",
      law: "cursor",
      history: { constructed: "reject" },
      corrupt: (_, p) => [
        {
          checkpoint: "settled",
          value: { ...expected(p.burst, "never", p.failure), lastHandledSeq: p.burst.start + 1 },
        },
      ],
    },
  ],
});

/**
 * A terminal admission failure while a handler runs permits that snapshot
 * to finish. Keep queued work visible for diagnostics until explicit stop.
 *
 *   queue.enqueueEvent({seq: 1}, 1) // hold handler 1
 *   queue.enqueueReplayComplete() // must not fire after a terminal error
 *   queue.enqueueEvent({seq: 2}, 1) // must not reach a handler
 *
 * One active event, one pending event and one marker in either order.
 * The no-error case drains both and reports replay at its original position.
 */
const faults = [
  "none",
  "invalid-server-envelope",
  "non-contiguous-event",
  "delivery-queue-overflow",
  "delivery-byte-overflow",
] as const;
const halts = faults.flatMap((fault) =>
  [true, false].map((markerFirst) => ({ fault, markerFirst })),
);
type Halt = (typeof halts)[number];
/** Observe the public cursor and retained items on both sides of explicit stop. */
async function haltDuringDelivery({ fault, markerFirst }: Halt, observe: Observe) {
  const log: string[] = [];
  let release = () => {},
    started = () => {};
  const active = new Promise<void>((resolve) => {
    started = resolve;
  });
  const wait = new Promise<void>((resolve) => {
    release = resolve;
  });
  const queue = new SerialEventDelivery<{ readonly seq: number }>({
    initialSeq: 0,
    maxQueueSize: fault === "delivery-queue-overflow" ? 3 : 8,
    maxQueueBytes: 1024,
    handlerTimeoutMs: 1000,
    onOutcome: (e) => log.push(e.kind),
  });
  queue.onEvent(async ({ seq }) => {
    log.push(`run${seq}`);
    if (seq === 1) {
      started();
      await wait;
    }
  });
  queue.enqueueEvent({ seq: 1 }, 1);
  await active;
  if (markerFirst) queue.enqueueReplayComplete();
  queue.enqueueEvent({ seq: 2 }, 1);
  if (!markerFirst) queue.enqueueReplayComplete();
  if (fault === "invalid-server-envelope") queue.rejectInvalidEnvelope();
  if (fault === "non-contiguous-event") queue.enqueueEvent({ seq: 4 }, 1);
  if (fault === "delivery-queue-overflow") queue.enqueueReplayComplete();
  if (fault === "delivery-byte-overflow") queue.enqueueEvent({ seq: 3 }, 1024);
  release();
  await queue.waitForSettlement();
  const { halted, queueSize, lastHandledSeq } = queue.debugInfo();
  queue.stop();
  observe("prefix", {
    log,
    halted,
    queueSize,
    lastHandledSeq,
    afterStop: queue.debugInfo().queueSize,
  });
}
oracleProperty({
  id: "delivery-halt",
  owns: [
    "packages/protocol/src/serial-event-delivery.ts#SerialEventDelivery.drain",
    "packages/protocol/src/serial-event-delivery.ts#SerialEventDelivery.rejectInvalidEnvelope",
    "packages/protocol/src/serial-event-delivery.ts#SerialEventDelivery.enqueueEvent",
    "packages/protocol/src/serial-event-delivery.ts#SerialEventDelivery.enqueueReplayComplete",
  ],
  law: {
    statement:
      "For every terminal admission failure, let the active snapshot finish and keep the remaining backlog halted until stop.",
    authority:
      "SerialEventDeliveryDebugInfo.halted, serial-event-delivery.test.ts overflow checks and participant delivery contract",
    limits: "Single active snapshot, one marker and one queued event.",
  },
  histories: { enumerated: halts, states: [...faults, "early", "late"] },
  reached: ({ fault, markerFirst }: Halt) => [fault, markerFirst ? "early" : "late"],
  model: ({ fault, markerFirst }: Halt) => {
    const halted = fault !== "none";
    const tail = ["run2", "event-handled"];
    tail.splice(markerFirst ? 0 : 2, 0, "replay-complete");
    return {
      log: ["run1", ...(halted ? [fault] : []), "event-handled", ...(halted ? [] : tail)],
      halted,
      queueSize: halted ? 2 : 0,
      lastHandledSeq: halted ? 1 : 2,
      afterStop: 0,
    };
  },
  driver: haltDuringDelivery,
  check: (_, trace, owed) => differs("prefix", "halt", trace[0]?.value, owed) ?? pass,
  calibrations: [
    {
      name: "ignored halt",
      law: "halt",
      history: { enumerated: 2 },
      corrupt: () => [{ checkpoint: "prefix", value: { lastHandledSeq: 2 } }],
    },
  ],
});
