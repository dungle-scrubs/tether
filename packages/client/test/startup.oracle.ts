/**
 * Participant startup and one-shot shutdown through the public client.
 *
 *   await client.open() // a closed handshake cannot still succeed
 *   await client.waitForReplayComplete() // rejects if stopped first
 *   client.onEvent(handle) // only the admitted prefix may advance the store
 *   await runParticipantRuntime({ ...config, once: true }) // drain through idle
 *
 * Every closed attempt must settle its callers. A terminal stream error,
 * including an undecodable frame, must prevent new delivery. Unknown operations
 * in valid envelopes remain skippable. A replay hook requires a live connection
 * at entry (client README, Replay-Safe Startup and Recovery, Errors, and
 * Diagnostics, and the client invalid envelope and unknown operation tests).
 *
 * Every accepted task must settle, even when a live arrival races the last
 * replay task. Continued arrivals may defer exit. Decision by Kevin Frilot
 * (GitHub dungle-scrubs), 2026-12-12.
 *
 * Histories use one synthetic socket and empty REST snapshots. The model
 * predicts lifecycle outcomes, the durable prefix and outstanding work at
 * a held reply or executor. Across the idle boundary either side can win
 * admission. Only a worker with no second claim may finish early.
 */
import { oracleProperty } from "@tanstack/oracles";
import {
  runParticipantRuntime,
  type ParticipantRuntimeClient,
  type ParticipantRuntimeWebSocketFactory,
} from "../src/index.js";
import {
  date,
  gate,
  identity,
  prepare,
  row,
  scheduledLaw,
  TaskSocket,
  tick,
} from "./participant-oracle-fixture.js";

const startupAuthority =
  "packages/client/README.md, Replay-Safe Startup and Recovery, Errors, and Diagnostics";
const authority = "Decision by Kevin Frilot (GitHub dungle-scrubs), 2026-12-12";
const modes = ["websocket", "rest"] as const;

const startup = scheduledLaw("startup", "startup");

/** Observe hangs without placing the test runner itself behind a stuck waiter. */
function outcome(p: Promise<unknown>) {
  let status = "pending";
  void p.then(
    () => {
      status = "ok";
    },
    () => {
      status = "rejected";
    },
  );
  return () => status;
}
const openings = modes.flatMap((mode) =>
  (["success", "stop", "shutdown", "local", "remote", "error", "opened"] as const).map(
    (action) => ({ mode, action }),
  ),
);
type Opening = (typeof openings)[number];
/** End the transport before preparation, in the handshake, or after open. */
async function opening({ mode, action }: Opening) {
  const { client, sockets } = await prepare({ mode, manual: true });
  const replay = outcome(client.waitForReplayComplete()),
    closed = outcome(client.waitForClose());
  let open = () => "unused",
    shutdown = () => "unused";
  try {
    if (action === "stop") client.close();
    else if (action === "shutdown") shutdown = outcome(client.closeAndWait());
    else {
      open = outcome(client.open());
      await tick();
      const s = sockets[0];
      if (!s) throw new Error("missing socket");
      if (action === "local") shutdown = outcome(client.closeAndWait());
      else if (action === "remote" || action === "error") {
        if (action === "error") s.emit("error", new Error("handshake failed"));
        s.close();
      } else {
        s.readyState = 1;
        s.emit("open");
        await tick();
        if (action === "opened") s.close();
        else s.marker();
      }
    }
    await tick();
    return { open: open(), replay: replay(), closed: closed(), shutdown: shutdown() };
  } finally {
    client.close();
  }
}
oracleProperty({
  ...startup(
    "opening",
    openings,
    (h) => [h.mode, h.action],
    ({ action }) => ({
      open:
        action === "stop" || action === "shutdown"
          ? "unused"
          : action === "success" || action === "opened"
            ? "ok"
            : "rejected",
      replay: action === "success" ? "ok" : "rejected",
      closed: action === "success" ? "pending" : "ok",
      shutdown: action === "shutdown" || action === "local" ? "ok" : "unused",
    }),
    opening,
    (v) => ({ ...v, open: "pending" }),
  ),
  owns: [
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.attachPreparedTransport",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.stopTransport",
  ],
  law: {
    authority: startupAuthority,
    statement:
      "For every terminated startup, settle each opening and replay waiter according to the last successful step.",
    limits: "Single attempt, responsive local and remote closure, no retry.",
  },
});

const terminal = { op: "error", error: "no replay", reason: "replay_gap_unrepaired" };
const streams = modes.flatMap((mode) =>
  (["unknown", "duplicate", "syntax", "invalid", "pause", "queued", "retired"] as const).map(
    (action) => ({ mode, action }),
  ),
);
type Stream = (typeof streams)[number];
/** Model the only prefix admitted before closure or a terminal outcome. */
function prefix({ action, mode }: Stream) {
  const valid = action === "duplicate" || action === "unknown",
    active = action === "queued";
  const paused =
    valid || action === "retired"
      ? null
      : action === "pause" || active
        ? terminal.reason
        : action === "syntax" && mode === "rest"
          ? "rest_replay_failed"
          : "invalid_server_envelope";
  const handled = Number(valid || active);
  return {
    calls: handled ? [1] : [],
    writes: handled ? [1] : [],
    handled,
    paused,
    replay: valid || active || action === "retired" ? "ok" : "rejected",
  };
}
/** Compare actual handler entry, acknowledged writes and replay settlement. */
async function stream({ mode, action }: Stream) {
  const { client, sockets, targets } = await prepare({ mode });
  const hold = gate(),
    calls: number[] = [];
  client.onEvent((e) => {
    calls.push(e.seq);
    if (action === "queued" && e.seq === 1) return hold.wait;
  });
  const replay = outcome(client.waitForReplayComplete());
  try {
    await client.open();
    const s = sockets[0];
    if (!s) throw new Error("missing socket");
    if (action === "queued" || action === "retired") {
      s.marker();
      await tick();
      if (action === "queued") {
        s.push(1);
        await tick();
        s.push(2);
        s.emit("message", JSON.stringify(terminal));
        hold.release();
      } else {
        s.close();
        s.push(1);
      }
    } else {
      if (action === "syntax") s.emit("message", "{");
      if (action === "invalid")
        s.emit("message", JSON.stringify({ op: "event", event: { seq: 1 } }));
      if (action === "unknown") s.emit("message", JSON.stringify({ op: "presence.v2" }));
      if (action === "pause") s.emit("message", JSON.stringify(terminal));
      s.push(1);
      s.marker();
      if (action === "duplicate") s.marker();
    }
    await tick();
    const d = client.debugInfo();
    return {
      calls: [...calls],
      writes: [...targets],
      handled: d.lastHandledSeq,
      paused: d.pausedReason,
      replay: replay(),
    };
  } finally {
    hold.release();
    client.close();
  }
}
oracleProperty({
  ...startup(
    "prefix",
    streams,
    (h) => [h.mode, h.action],
    prefix,
    stream,
    (v) => ({ ...v, handled: 9 }),
  ),
  owns: [
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.handleMessage",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.attachPreparedTransport",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.enterPausedState",
  ],
  law: {
    authority: startupAuthority,
    statement:
      "For every terminal error or retired socket, keep new callbacks and writes behind the last admitted handler, skipping only valid unknown operations.",
    limits: "One active callback, one queued successor, immediate durable writes.",
  },
});

const hooks = modes.flatMap((mode) =>
  (["valid", "stop", "pause", "drop", "deferred"] as const).flatMap((action) =>
    (action === "deferred" ? [false] : [false, true]).map((select) => ({ mode, action, select })),
  ),
);
type Hook = (typeof hooks)[number];
const drains = modes.flatMap((mode) => [
  ...(["claim", "execute", "complete", "pair", "replay"] as const).map((hold) => ({
    mode,
    hold,
    offset: -1,
  })),
  ...Array.from({ length: 36 }, (_, offset) => ({ mode, hold: "race" as const, offset })),
]);
type Drain = (typeof drains)[number];

/** Capture wire commands and lifetimes while independently holding any stage of job two. */
async function worker(h: Hook | Drain) {
  const first = gate(),
    live = gate(),
    reply = gate(),
    claims: string[] = [],
    runs: string[] = [],
    completions: string[] = [],
    aborts: string[] = [];
  let client: ParticipantRuntimeClient | undefined,
    socket: TaskSocket | undefined,
    selections = 0,
    cleanups = 0,
    entries = 0;
  globalThis.fetch = async (input) => {
    const url = new URL(String(input));
    return Response.json(
      url.pathname.endsWith("/tasks")
        ? { tasks: "select" in h && h.select ? [row(1), row(2)] : [] }
        : {
            events: [],
            pagination: {
              afterSeq: 0,
              nextAfterSeq: 0,
              limit: Number(url.searchParams.get("limit")),
              returned: 0,
              hasMore: false,
            },
          },
    );
  };
  const factory: ParticipantRuntimeWebSocketFactory = () => {
    const s: TaskSocket = new TaskSocket(1, (data) => {
      const { op, taskId, requestId } = JSON.parse(data) as {
        op: string;
        taskId: string;
        requestId: string;
      };
      if (op === "task.claim") claims.push(taskId);
      if (op === "task.complete") completions.push(taskId);
      const respond = () =>
        s.frame({
          op: "command.result",
          command: op,
          requestId,
          ...(op === "task.claim"
            ? {
                task: {
                  ...row(Number(taskId.slice(3))),
                  claimedAt: date,
                  claimedBy: "p",
                  claimId: "c",
                  claimExpiresAt: "2099-01-01T00:00:00.000Z",
                },
              }
            : {}),
        });
      if ("hold" in h && taskId === "job2" && op === `task.${h.hold}`)
        void reply.wait.then(respond);
      else respond();
    });
    socket = s;
    return s as unknown as ReturnType<ParticipantRuntimeWebSocketFactory>;
  };
  /** A selector can stop its client synchronously before the next candidate. */
  const retire = (action: Hook["action"]) => {
    if (action === "deferred" && socket) socket.holdClose = true;
    if (action === "stop" || action === "deferred") client?.close();
    if (action === "pause") socket?.frame(terminal);
    if (action === "drop") socket?.close();
  };
  const result = outcome(
    runParticipantRuntime({
      ...identity,
      afterSeq: 0,
      replayMode: h.mode,
      authToken: null,
      capabilities: { workKinds: ["text"] },
      workKinds: ["text"],
      claimRefreshMs: 5000,
      once: true,
      serviceUrl: "https://demo.invalid",
      displayName: "s",
      runtimeKind: "generic_agent",
      webSocketFactory: factory,
      reconnect: { baseDelayMs: 999, maxDelayMs: 999 },
      shutdownTimeoutMs: 200,
      ...("select" in h && h.select
        ? {
            shouldClaimTask: () => {
              selections++;
              if (selections === 1) retire(h.action);
              return false;
            },
          }
        : {}),
      executor: async ({ task, signal }) => {
        runs.push(task.taskId);
        signal.addEventListener("abort", () => aborts.push(task.taskId));
        await (task.taskId === "job1" ? first : live).wait;
        return { result: {} };
      },
      hooks: {
        onClientReady(c) {
          client = c;
          return () => {
            cleanups++;
          };
        },
        onReplayComplete() {
          entries++;
        },
        onError: () => {},
      },
    }),
  );
  try {
    await tick();
    if (!socket || !client) throw new Error("missing worker");
    if ("hold" in h) {
      socket.event(1);
      if (h.hold === "replay") socket.event(2);
    }
    if ("select" in h && h.select && h.mode === "websocket") {
      socket.event(1);
      socket.event(2);
    }
    socket.frame({ op: "replay.complete", ...identity, controlEpoch: 1 });
    if ("action" in h) {
      if (!h.select) retire(h.action);
      if (socket.holdClose) {
        await tick();
        socket.holdClose = false;
        socket.close();
      }
    } else {
      await tick();
      if (h.hold === "race") {
        first.release();
        for (let i = 0; i < h.offset; i++) await Promise.resolve();
        if (socket.readyState === 1) socket.event(2);
      } else {
        if (h.hold !== "replay") socket.event(2);
        if (h.hold === "pair") socket.event(3);
        await tick();
        first.release();
        if (h.hold === "complete") live.release();
      }
    }
    await tick();
    const waiting = socket.readyState === 1 && result() === "pending" && cleanups === 0;
    live.release();
    reply.release();
    await tick();
    return {
      selections,
      entries,
      cleanups,
      result: result(),
      waiting,
      claims,
      runs,
      completions,
      aborts,
    };
  } finally {
    first.release();
    live.release();
    reply.release();
    client?.close();
    await tick();
  }
}
/** Inspect hook entry and disposal without advancing to a replacement socket. */
async function barrier(h: Hook) {
  const { selections, entries, cleanups, result } = await worker(h);
  const interrupted = h.action === "drop" && h.select && h.mode === "websocket";
  return {
    selections,
    entries,
    cleanups: interrupted ? null : cleanups,
    result: interrupted ? null : result,
  };
}
oracleProperty({
  ...startup(
    "barrier",
    hooks,
    (h) => [h.mode, h.action, h.select ? "selector" : "marker"],
    ({ action, select, mode }): Awaited<ReturnType<typeof barrier>> => {
      const afterHook = select && mode === "websocket";
      const interrupted = afterHook && action === "drop";
      return {
        selections: select ? (action === "valid" ? 2 : 1) : 0,
        entries: Number(action === "valid" || afterHook),
        cleanups: interrupted ? null : Number(action !== "drop"),
        result: interrupted
          ? null
          : action === "drop"
            ? "pending"
            : action === "pause"
              ? "rejected"
              : "ok",
      };
    },
    barrier,
    (v) => ({ ...v, entries: 2 }),
  ),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.runClaimableTasks",
  ],
  law: {
    authority: startupAuthority,
    statement:
      "For every retired connection, prevent entry into a new selector or replay hook after close, stop or pause.",
    limits:
      "Retire at the marker or inside selection. Exit policy after loss during WebSocket dispatch is unspecified.",
  },
});

/** Compare unordered identities because the WebSocket executes in parallel. */
async function drain(h: Drain) {
  const { claims, runs, completions, ...end } = await worker(h);
  return { ...end, claims: claims.sort(), runs: runs.sort(), completions: completions.sort() };
}
/** At the boundary, exit may win only before any further work is accepted. */
function drained(ids: string[]): Awaited<ReturnType<typeof drain>> {
  return {
    selections: 0,
    entries: 1,
    cleanups: 1,
    result: "ok",
    claims: ids,
    runs: ids,
    completions: ids,
    aborts: [],
    waiting: ids.length > 1,
  };
}
oracleProperty({
  ...startup(
    "drain",
    drains,
    (h) => [h.mode, h.hold, String(h.offset)],
    (h) => drained(h.hold === "pair" ? ["job1", "job2", "job3"] : ["job1", "job2"]),
    drain,
    (v) => ({ ...v, waiting: false }),
    (h) => (h.hold === "race" ? drained(["job1"]) : undefined),
  ),
  owns: [
    "packages/client/src/participant-claimable-task-runner.ts#buildParticipantClaimableTaskLoop",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.runClaimableTasks",
  ],
  law: {
    authority,
    statement:
      "For every successful one-shot drain, settle every accepted task through its final reply before closing, including arrivals during drain.",
    limits:
      "Up to three tasks, no failures or explicit stop. Boundary arrivals may be declined before claim.",
  },
});
