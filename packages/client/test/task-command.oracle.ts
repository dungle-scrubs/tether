/**
 * A failed or unanswered command is not a successful one-shot run.
 *
 *   await runParticipantRuntime({ ...options, once: true })
 *   // task.complete times out on an open socket. Reject after cleanup,
 *   // even when the late reply says the server applied it.
 *
 * Model one task, its command replies and the independent refresh budget.
 * Observe the wire, executor entry, abort time, cleanup, error hook and
 * public settlement. In continuous mode offer a second unrelated task.
 */
import { oracleProperty } from "@tanstack/oracles";
import { vi } from "vitest";
import {
  type ParticipantRuntimeClient,
  type ParticipantRuntimeWebSocketFactory,
  ParticipantTaskExecutionError,
  runParticipantRuntime,
} from "../src/index.js";
import {
  gate,
  identity,
  row,
  scheduledLaw,
  TaskSocket,
  tick,
} from "./participant-oracle-fixture.js";

const steps = [
  "claim",
  "progress",
  "output",
  "complete",
  "fail",
  "release",
  "stream",
  "update",
] as const;
type Reply =
  | "legacy-loss"
  | "typed-loss"
  | "different-reason"
  | "send"
  | "ok"
  | "lost"
  | "refused"
  | "timeout";
type Scenario =
  | {
      /** Command to interrupt. */
      readonly step: (typeof steps)[number];
      /** Outcome of that command alone. */
      readonly reply: Reply;
      /** Delay the cleanup past the worker deadline. */
      readonly stall?: boolean;
    }
  | {
      /** Exercise the renewal budget while the executor is active. */
      readonly step: "refresh";
      /** Outcomes in wire order. */
      readonly replies: readonly Reply[];
    };
type History = Scenario & {
  /** Replay mode for the initial task. */
  readonly mode: "websocket" | "rest";
  /** Stop at idle or stay available for the next task. */
  readonly once: boolean;
};
const schedule = scheduledLaw("task-command", "command");
const authority =
  "Kevin Frilot (GitHub dungle-scrubs), 2026-12-12, worker command failure decision";
const commands: History[] = [],
  renewals: History[] = [];
const sequences: readonly (readonly Reply[])[] = [
  ["ok"],
  ["send", "ok"],
  ["send", "send", "send"],
  ["refused", "timeout", "send"],
  ["lost"],
  ["legacy-loss"],
  ["typed-loss"],
  ["timeout", "refused", "legacy-loss"],
  ["refused", "timeout", "typed-loss"],
  ["different-reason", "ok"],
  ["refused", "timeout", "different-reason"],
  ["refused"],
  ["timeout", "refused"],
  ["refused", "timeout", "ok", "timeout", "refused"],
  ["timeout", "refused", "lost"],
  ["refused", "refused", "refused"],
  ["timeout", "timeout", "timeout"],
  ["timeout", "refused", "timeout"],
  ["refused", "ok", "refused", "timeout", "refused"],
];
for (const mode of ["websocket", "rest"] as const)
  for (const once of [true, false]) {
    for (const step of steps)
      for (const reply of ["ok", "timeout", "refused", "send"] as const)
        commands.push({ mode, once, step, reply });
    commands.push({ mode, once, step: "claim", reply: "lost" });
    commands.push({ mode, once, step: "complete", reply: "legacy-loss" });
    if (once)
      for (const reply of ["refused", "timeout"] as const)
        commands.push({ mode, once, step: "complete", reply, stall: true });
    for (const replies of sequences) renewals.push({ mode, once, step: "refresh", replies });
  }

/** Refusal is conclusive. A timeout leaves the command outcome unknown. */
const failure = (r: Reply) => r !== "lost" && r !== "ok";
/** Each refresh follows a 10 ms wait and has a 5 ms response budget. */
const elapsed = (replies: readonly Reply[]) =>
  replies.reduce((ms, reply) => ms + (reply === "timeout" ? 15 : 10), 0);

/** Predict the prefix that the server can see. No second attempt on a failed write. */
function model(h: History) {
  const { step, once } = h;
  const renew = step === "refresh";
  const lost = renew
    ? h.replies.some((r) => r === "lost" || r === "typed-loss" || r === "legacy-loss")
    : h.reply === "lost";
  const failed =
    !lost &&
    (renew ? h.replies.length >= 3 && h.replies.slice(-3).every(failure) : failure(h.reply));
  const stopped = failed || lost;
  const started = !(stopped && (step === "claim" || step === "progress"));
  const wire = ["claim"];
  if (started || step === "progress") wire.push("progress");
  if (renew) wire.push(...h.replies.map(() => "refresh"));
  if (step === "stream" || step === "update" || step === "fail" || step === "release")
    wire.push(step);
  if (step !== "fail" && step !== "release") {
    if (!stopped || step === "complete" || step === "output") wire.push("output");
    if (!stopped || step === "complete") wire.push("complete");
  }
  if (!once) wire.push("claim", "progress", "output", "complete");
  const last = renew ? h.replies.at(-1) : h.reply;
  return {
    wire,
    starts: Number(started) + Number(!once),
    abortAt: renew && stopped ? elapsed(h.replies) : null,
    cleaned: Number(once),
    errors:
      !once && failed
        ? [
            last === "timeout"
              ? "ParticipantRuntimeCommandTimeoutError"
              : last === "send"
                ? "ParticipantRuntimeCommandSendError"
                : "ParticipantRuntimeCommandError",
          ]
        : [],
    strayLogs: 0,
    result: once ? (failed ? "rejected" : "done") : "running",
    boundary: !renew && h.stall ? ["running", "rejected"] : [],
    pending: 0,
  };
}

/** Delay timeouts past the client's clock and then deliver their original replies. */
async function drive(h: History) {
  let socket: TaskSocket | undefined, client: ParticipantRuntimeClient | undefined;
  let starts = 0,
    cleaned = 0,
    refresh = 0,
    progress = 0,
    task = 0;
  let result = "running",
    abortAt: number | null = null;
  const errors: string[] = [],
    wire: string[] = [],
    boundary: string[] = [];
  const late: (() => void)[] = [];
  const finish = gate(),
    cleanup = gate();
  const stderr = vi.spyOn(console, "error").mockImplementation(() => {});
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
      const { op, requestId, type, payload } = JSON.parse(data) as {
        op: string;
        requestId: string;
        type?: string;
        payload?: { output?: string };
      };
      if (op === "task.claim") {
        task++;
        progress = 0;
      }
      let step = op.startsWith("task.") ? op.slice(5) : op;
      if (op === "publish" && type === "task.progress")
        step = ++progress === 1 ? "progress" : "update";
      if (op === "publish" && type === "agent.output")
        step = payload?.output === "partial" ? "stream" : "output";
      wire.push(step);
      const reply =
        task !== 1 || h.step !== step
          ? "ok"
          : h.step === "refresh"
            ? h.replies[refresh++]
            : h.reply;
      if (reply === "send") throw new Error("Socket send failed");
      if (reply === "legacy-loss" || reply === "typed-loss" || reply === "different-reason") {
        current.frame({
          op: "error",
          requestId,
          error:
            reply === "typed-loss" ? "Lease ended" : "Task claim is missing, expired, or terminal",
          ...(reply === "legacy-loss"
            ? {}
            : { reason: reply === "typed-loss" ? "task_claim_lost" : "another_reason" }),
        });
        return;
      }
      if (reply === "refused") {
        current.frame({ op: "error", command: op, requestId, error: "refused" });
        return;
      }
      const confirmed = {
        ...row(task),
        claimedBy: "p",
        claimedAt: new Date(0).toISOString(),
        claimId: `c${task}`,
        claimExpiresAt: new Date(1000).toISOString(),
      };
      /** Correlate even a late reply to its original command. */
      const ack = () =>
        current.frame({
          op: "command.result",
          command: op,
          requestId,
          ...(step === "claim" || step === "refresh"
            ? { task: reply === "lost" ? null : confirmed }
            : {}),
        });
      if (reply === "timeout") late.push(ack);
      else ack();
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
    claimRefreshMs: h.step === "refresh" ? 10 : 5000,
    shutdownTimeoutMs: 40,
    commandTimeoutMs: 5,
    hooks: {
      onError(error) {
        errors.push(error.name);
      },
      onClientReady(c) {
        client = c;
        return async () => {
          cleaned++;
          if (h.step !== "refresh" && h.stall) await cleanup.wait;
        };
      },
    },
    executor: async (context) => {
      starts++;
      if (context.task.taskId === "job1") {
        if (h.step === "refresh") {
          context.signal.addEventListener(
            "abort",
            () => {
              abortAt = Date.now();
            },
            { once: true },
          );
          await finish.wait;
        }
        if (h.step === "fail" || h.step === "release")
          throw new ParticipantTaskExecutionError("executor failed", {
            retryable: h.step === "release",
          });
        if (h.step === "stream") await context.publishOutput("partial");
        if (h.step === "update") await context.publishProgress();
      }
      return { output: "done", result: {} };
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
    socket.frame({ op: "replay.complete", ...identity, controlEpoch: 1 });
    await tick();
    if (h.step === "refresh") await tick(elapsed(h.replies) + 1);
    else if (h.reply === "timeout") await tick(5);
    for (const ack of late) ack();
    finish.release();
    await tick();
    if (h.step !== "refresh" && h.stall) {
      await tick(39);
      boundary.push(result);
      await tick(1);
      boundary.push(result);
      cleanup.release();
      await tick();
    }
    if (!h.once) {
      socket.event(2);
      await tick();
    }
    return {
      wire,
      starts,
      abortAt,
      cleaned,
      errors,
      strayLogs: stderr.mock.calls.length,
      result,
      boundary,
      pending: client.debugInfo().pendingCommandCount,
    };
  } finally {
    finish.release();
    cleanup.release();
    client?.close();
    await tick(50);
  }
}

/** Report which transport, lifetime and reply sequences ran. */
const states = (h: History) => [
  h.mode,
  h.once ? "once" : "continuous",
  h.step,
  h.step === "refresh" ? h.replies.join("-") : h.reply,
];
oracleProperty({
  ...schedule("settlement", commands, states, model, drive, (v) => ({ ...v, wire: [] })),
  owns: [
    "packages/client/src/participant-task-claim-flow.ts",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.runTaskClaimFlow",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.buildCommandRequest",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.handleMessage",
  ],
  law: {
    authority,
    statement:
      "For every command that fails to send, is refused or times out, reject a one-shot worker after bounded cleanup or report once and continue. Never repeat a command, convert a publish error into task failure, or treat a lost race as an error.",
    limits:
      "Open socket, one failed command, an optional late reply, an unrelated next task or one stalled cleanup.",
  },
});
oracleProperty({
  ...schedule("renewal", renewals, states, model, drive, (v) => ({ ...v, starts: 0 })),
  owns: [
    "packages/client/src/participant-task-claim-flow.ts",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.runTaskClaimFlow",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.buildCommandRequest",
    "packages/client/src/participant-runtime-client.ts#ParticipantRuntimeClient.handleMessage",
  ],
  law: {
    authority,
    statement:
      "For every refresh sequence stop on lost ownership or three consecutive failures. A typed loss or the legacy refresh message without a reason is equivalent to a null task. Only exhaustion is a command failure. Timely renewals reset the budget.",
    limits: "Up to five refreshes on a valid lease. The executor settles after the last attempt.",
  },
});
