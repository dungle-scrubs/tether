/** Shared public transport and atomic cursor store for participant oracles. */
import { EventEmitter } from "node:events";
import { differs, pass, type Observation } from "@tanstack/oracles";
import { vi } from "vitest";
import {
  ParticipantRuntimeClient,
  type TaskRecord,
  ParticipantRuntimeEventDeliveryError,
  type ParticipantRuntimeWebSocketFactory,
  type ParticipantRuntimeCursorPersistPolicy,
} from "../src/index.js";

export const date = "2026-12-12T00:00:00.000Z";
export const identity = { sessionId: "s", participantId: "p", instanceId: "i" };

/** Control completion independently of both the handler and the shutdown clock. */
export function gate() {
  let release = () => {};
  const wait = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { wait, release };
}
/** Drain continuations and zero-delay reconnects without spending a deadline. */
export async function tick(ms = 0) {
  await new Promise<void>((resolve) => setImmediate(resolve));
  await vi.advanceTimersByTimeAsync(ms);
  await new Promise<void>((resolve) => setImmediate(resolve));
}

/** Capture resume positions from the transport and inject protocol frames. */
class Socket extends EventEmitter {
  readyState = 0;
  constructor(
    readonly after: number,
    manual = false,
  ) {
    super();
    if (manual) return;
    queueMicrotask(() => {
      this.readyState = 1;
      this.emit("open");
    });
  }
  /** End replay without a task or command. */
  marker() {
    this.emit("message", JSON.stringify({ op: "replay.complete", ...identity, controlEpoch: 1 }));
  }
  /** Deliver a valid message on the live participant stream. */
  push(seq: number) {
    this.emit(
      "message",
      JSON.stringify({
        op: "event",
        event: {
          seq,
          sessionId: "s",
          eventId: `e${seq}`,
          type: "message.created",
          producerId: "p",
          createdAt: "2026-12-12T00:00:00.000Z",
          payload: { message: "hello" },
        },
      }),
    );
  }
  /** Complete the handshake immediately. */
  close() {
    if (this.readyState === 3) return;
    this.readyState = 3;
    this.emit("close");
  }
  /** Simulate a dropped connection. */
  terminate() {
    this.close();
  }
}

export type Observe = (name: string, value: unknown) => void;
type Store = { value: number | null };
type Setup = {
  readonly mode: "rest" | "websocket";
  readonly noStore?: boolean;
  readonly manual?: boolean;
  readonly policy?: ParticipantRuntimeCursorPersistPolicy;
  readonly store?: Store;
  readonly hint?: number;
  readonly eventCount?: number;
  readonly shutdown?: number;
  readonly timeout?: number;
  readonly limit?: number;
  readonly attempts?: number;
  readonly write?: (n: number, ack: () => void) => void | Promise<void>;
  readonly error?: (error: Error, client: ParticipantRuntimeClient) => void;
};

/** Both transports have empty history at startup. The driver controls live input. */
export async function prepare(o: Setup) {
  const sockets: Socket[] = [],
    reads: number[] = [],
    targets: number[] = [],
    errors: string[] = [];
  const store = o.store ?? { value: null };
  const factory: ParticipantRuntimeWebSocketFactory = (url) => {
    const socket = new Socket(Number(new URL(url).searchParams.get("after")), o.manual);
    sockets.push(socket);
    return socket as unknown as ReturnType<ParticipantRuntimeWebSocketFactory>;
  };
  globalThis.fetch = async (input) => {
    const url = new URL(String(input)),
      after = Number(url.searchParams.get("after"));
    reads.push(after);
    return Response.json({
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
  const client = await ParticipantRuntimeClient.create({
    ...identity,
    afterSeq: o.hint ?? 0,
    authToken: null,
    capabilities: { workKinds: ["text"] },
    displayName: "Oracle",
    runtimeKind: "generic_agent",
    serviceUrl: "https://example.invalid",
    replayMode: o.mode,
    webSocketFactory: factory,
    reconnect: { baseDelayMs: 0, maxDelayMs: 0 },
    shutdownTimeoutMs: o.shutdown ?? 40,
    eventDelivery: {
      maxRecoveryAttempts: o.limit ?? 3,
      handlerTimeoutMs: o.timeout ?? 200,
    },
    cursorPersist: {
      eventCount: o.eventCount ?? 1,
      retryAttempts: o.attempts ?? 1,
      retryBaseDelayMs: 1,
      retryMaxDelayMs: 1,
      writeTimeoutMs: 5,
      ...o.policy,
    },
    ...(o.noStore
      ? {}
      : {
          cursorStore: {
            read: () => store.value,
            write: (seq) => {
              targets.push(seq);
              const ack = () => {
                store.value = Math.max(store.value ?? 0, seq);
              };
              if (o.write) return o.write(targets.length, ack);
              ack();
            },
          },
        }),
  });
  client.onError((e) => {
    if (e instanceof ParticipantRuntimeEventDeliveryError)
      errors.push(`${e.seq}.${e.handlerIndex}.${e.attempt}.${e.reason}`);
    o.error?.(e, client);
  });
  return { client, sockets, reads, targets, errors };
}

/** A current task on this connection, with a fresh id after replacement. */
export function row(g: number): TaskRecord {
  return {
    taskId: `job${g}`,
    sessionId: "s",
    createdAt: date,
    objective: "job",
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

/** Delay either reply while still delivering wire events through the public transport. */
export class TaskSocket extends EventEmitter {
  readyState = 0;
  holdClose = false;
  constructor(
    readonly generation: number,
    readonly send: (data: string) => void,
  ) {
    super();
    queueMicrotask(() => {
      this.readyState = 1;
      this.emit("open");
    });
  }
  /** Deliver an inbound server frame. */
  frame(data: unknown) {
    this.emit("message", JSON.stringify(data));
  }
  /** Offer a task or introduce a sequence gap. */
  event(seq: number) {
    this.frame({
      op: "event",
      event: {
        type: "task.created",
        eventId: `e${seq}`,
        seq,
        sessionId: "s",
        createdAt: date,
        producerId: "tether",
        payload: { task: row(seq) },
      },
    });
  }
  /** A delayed peer can leave the close handshake unfinished. */
  close() {
    if (this.holdClose) return;
    if (this.readyState !== 3) {
      this.readyState = 3;
      this.emit("close");
    }
  }
  /** Drop the transport between replay hooks. */
  terminate() {
    this.close();
  }
}

/** Give each law its own observable counterexample and calibrate a wrong answer. */
export function scheduledLaw(prefix: string, checkpoint: string) {
  return function schedule<H, T>(
    name: string,
    histories: H[],
    states: (h: H) => string[],
    model: (h: H) => T,
    drive: (h: H) => Promise<T>,
    corrupt: (t: T) => T,
    alternate?: (h: H) => T | undefined,
  ) {
    return {
      id: `${prefix}-${name}`,
      histories: { enumerated: histories, states: [...new Set(histories.flatMap(states))] },
      reached: states,
      model,
      driver: async (h: H, observe: (key: string, value: unknown) => void) => {
        const fetch = globalThis.fetch;
        vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"], now: 0 });
        try {
          observe(name, await drive(h));
        } catch (e) {
          observe("unexpected failure", String(e));
        } finally {
          vi.restoreAllMocks();
          globalThis.fetch = fetch;
          vi.useRealTimers();
        }
      },
      check: (h: H, trace: readonly Observation[], owed: T) => {
        const values = trace.map((o) => o.value);
        const other = alternate?.(h);
        if (other !== undefined && !differs(checkpoint, name, values, [other])) return pass;
        return differs(checkpoint, name, values, [owed]) ?? pass;
      },
      calibrations: [
        {
          name: `wrong ${name}`,
          law: name,
          history: { enumerated: 0 },
          corrupt: (trace: readonly Observation[]) =>
            trace.map((o) => ({ ...o, value: corrupt(o.value as T) })),
        },
      ],
    };
  };
}
