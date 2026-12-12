import { randomUUID } from "node:crypto";

import { Effect, Result } from "effect";
import WebSocket from "ws";
import { resolveServiceAuthToken } from "./auth-token.js";
import { sleepUnrefEffect } from "./effect-timing.js";
import {
  type BoundaryDebugInfo,
  ModuleObservability,
  readModuleObservabilityOptions,
} from "./observability.js";
import {
  buildParticipantClaimableTaskLoop,
  type TaskCancellationContext,
} from "./participant-claimable-task-runner.js";
import { ParticipantCursorWriter } from "./participant-cursor-writer.js";
import {
  isTransientRestReplayFailure,
  type ParticipantOverflowDetails,
  ParticipantRestReplay,
  ParticipantRestReplayError,
} from "./participant-rest-replay.js";
import { runParticipantTaskClaimFlow } from "./participant-task-claim-flow.js";
import {
  type AppendSessionEventInput,
  boundedReconnectDelayMs,
  buildWsPublishMessage,
  buildWsTaskClaimMessage,
  buildWsTaskCompleteMessage,
  buildWsTaskFailMessage,
  buildWsTaskRefreshMessage,
  buildWsTaskReleaseMessage,
  type CommandResultEnvelope,
  classifyWebSocketServerEnvelope,
  parseWebSocketRecoveryCondition,
  serialDeliveryFailureReason,
  type WebSocketCommandMessage,
  webSocketOperation,
} from "./protocol.js";
import { RestParticipantTaskError } from "./rest-participant-task-client.js";
import { SerialEventDelivery, type SerialEventDeliveryOutcome } from "./serial-event-delivery.js";
import type { ParticipantRuntimeKind, SessionEvent, TaskRecord } from "./types.js";

export { ParticipantRuntimeCursorPersistError } from "./participant-cursor-writer.js";

const defaultCommandTimeoutMs = 15_000;
const defaultCursorPersistIntervalMs = 1_000;
const defaultCursorPersistEventCount = 50;
const defaultCursorPersistRetryAttempts = 5;
const defaultCursorPersistRetryBaseDelayMs = 100;
const defaultCursorPersistRetryMaxDelayMs = 2_000;
const defaultCursorPersistWriteTimeoutMs = 5_000;
const defaultParticipantHandlerTimeoutMs = 30_000;
const defaultParticipantMaxQueueBytes = 16 * 1024 * 1024;
const defaultParticipantMaxQueueSize = 2_000;
const defaultParticipantMaxRecoveryAttempts = 5;
const defaultParticipantShutdownTimeoutMs = 30_000;
const participantMaxErrorBacklog = 32;

interface PendingCommand {
  readonly op: string;
  readonly reject: (error: Error) => void;
  readonly requestId: string;
  readonly resolve: (result: CommandResultEnvelope) => void;
  readonly taskId?: string;
  readonly timeout: ReturnType<typeof setTimeout>;
}

interface CommandContext {
  readonly op: string;
  readonly requestId: string;
  readonly taskId?: string;
}

interface PreparedParticipantTransport {
  readonly afterSeq: number;
  readonly generation: number;
  readonly resolveClose: () => void;
}

/**
 * Error raised when participant runtime client configuration is invalid.
 */
export class ParticipantRuntimeClientConfigurationError extends Error {
  /** Machine-readable configuration field that failed validation. */
  readonly field: string;

  constructor(field: string, message: string) {
    super(message);
    this.name = "ParticipantRuntimeClientConfigurationError";
    this.field = field;
  }
}

/** A worker could not send a command. A throwing adapter may already have written it. */
export class ParticipantRuntimeCommandSendError extends Error {
  /** Preserve the original cause without including it in default logs. */
  constructor(context: CommandContext, cause: unknown) {
    super(`Failed to send ${context.op} command`, { cause });
    this.name = "ParticipantRuntimeCommandSendError";
  }
}

/**
 * Error raised when the server returns a correlated command error envelope.
 */
export class ParticipantRuntimeCommandError extends Error {
  /** WebSocket command operation that rejected. */
  readonly op: string;
  /** Number of pending commands observed when the rejection was handled. */
  readonly pendingCommandCount: number;
  /** Correlation id attached to the command request. */
  readonly requestId: string;
  /** Task id carried by task-scoped commands when present. */
  readonly taskId?: string;

  constructor(input: {
    readonly message: string;
    readonly op: string;
    readonly pendingCommandCount: number;
    readonly requestId: string;
    readonly taskId?: string;
  }) {
    super(input.message);
    this.name = "ParticipantRuntimeCommandError";
    this.op = input.op;
    this.pendingCommandCount = input.pendingCommandCount;
    this.requestId = input.requestId;
    if (input.taskId !== undefined) {
      this.taskId = input.taskId;
    }
  }
}

/**
 * Error raised when a correlated WebSocket command does not receive a response
 * before the configured command timeout.
 */
export class ParticipantRuntimeCommandTimeoutError extends Error {
  /** WebSocket command operation that timed out. */
  readonly op: string;
  /** Number of pending commands observed when the timeout fired. */
  readonly pendingCommandCount: number;
  /** Correlation id attached to the command request. */
  readonly requestId: string;
  /** Task id carried by task-scoped commands when present. */
  readonly taskId?: string;
  /** Command response timeout in milliseconds. */
  readonly timeoutMs: number;

  constructor(input: {
    readonly op: string;
    readonly pendingCommandCount: number;
    readonly requestId: string;
    readonly taskId?: string;
    readonly timeoutMs: number;
  }) {
    super(`Timed out waiting for ${input.op} command response`);
    this.name = "ParticipantRuntimeCommandTimeoutError";
    this.op = input.op;
    this.pendingCommandCount = input.pendingCommandCount;
    this.requestId = input.requestId;
    if (input.taskId !== undefined) {
      this.taskId = input.taskId;
    }
    this.timeoutMs = input.timeoutMs;
  }
}

/** Recoverable participant event delivery failure with safe correlation fields. */
export class ParticipantRuntimeEventDeliveryError extends Error {
  readonly attempt: number;
  readonly eventId: string;
  readonly handlerIndex: number;
  readonly reason: "event_handler_failed" | "event_handler_timeout";
  readonly seq: number;
  readonly timeoutMs: number | null;

  constructor(input: {
    readonly attempt: number;
    readonly cause?: unknown;
    readonly eventId: string;
    readonly handlerIndex: number;
    readonly reason: "event_handler_failed" | "event_handler_timeout";
    readonly seq: number;
    readonly timeoutMs?: number;
  }) {
    super(
      input.reason === "event_handler_timeout"
        ? "Participant event handler timed out"
        : "Participant event handler failed",
      input.cause === undefined ? undefined : { cause: input.cause },
    );
    this.attempt = input.attempt;
    this.eventId = input.eventId;
    this.handlerIndex = input.handlerIndex;
    this.name = "ParticipantRuntimeEventDeliveryError";
    this.reason = input.reason;
    this.seq = input.seq;
    this.timeoutMs = input.timeoutMs ?? null;
  }
}

/** Terminal participant stream failure that requires explicit remediation. */
export class ParticipantRuntimeTerminalStreamError extends Error {
  readonly reason: ParticipantRuntimePausedReason;
  readonly safeDetails: Readonly<Record<string, number | string | null>>;

  constructor(input: {
    readonly cause?: unknown;
    readonly reason: ParticipantRuntimePausedReason;
    readonly safeDetails?: Readonly<Record<string, number | string | null>>;
  }) {
    super(
      "Participant event stream entered Paused State",
      input.cause === undefined ? undefined : { cause: input.cause },
    );
    this.name = "ParticipantRuntimeTerminalStreamError";
    this.reason = input.reason;
    this.safeDetails = input.safeDetails ?? {};
  }
}

/** Correlated command whose server-side outcome is unknown after recovery. */
export class ParticipantRuntimeCommandOutcomeUnknownError extends Error {
  readonly op: string;
  readonly requestId: string;
  readonly taskId?: string;

  constructor(input: {
    readonly cause?: unknown;
    readonly op: string;
    readonly requestId: string;
    readonly taskId?: string;
  }) {
    super(
      "Participant command outcome is unknown after transport recovery",
      input.cause === undefined ? undefined : { cause: input.cause },
    );
    this.name = "ParticipantRuntimeCommandOutcomeUnknownError";
    this.op = input.op;
    this.requestId = input.requestId;
    if (input.taskId !== undefined) {
      this.taskId = input.taskId;
    }
  }
}

/** Graceful shutdown that could not settle every required participant boundary. */
export class ParticipantRuntimeShutdownError extends Error {
  /** Boundaries still incomplete when shutdown rejected. */
  readonly pendingPhases: readonly ParticipantRuntimeShutdownPhase[];
  /** Whether shutdown exhausted its overall deadline or completed incompletely. */
  readonly reason: "incomplete" | "timeout";
  /** Overall graceful shutdown deadline. */
  readonly timeoutMs: number;

  constructor(input: {
    readonly pendingPhases: readonly ParticipantRuntimeShutdownPhase[];
    readonly reason: "incomplete" | "timeout";
    readonly timeoutMs: number;
  }) {
    super(
      input.reason === "timeout"
        ? "Participant graceful shutdown timed out"
        : "Participant graceful shutdown completed without durable settlement",
    );
    this.name = "ParticipantRuntimeShutdownError";
    this.pendingPhases = [...input.pendingPhases];
    this.reason = input.reason;
    this.timeoutMs = input.timeoutMs;
  }
}

/** Awaited participant boundaries that make up graceful shutdown. */
export type ParticipantRuntimeShutdownPhase =
  | "cleanup"
  | "cursor"
  | "delivery"
  | "executor"
  | "socket";

/** Machine-readable reasons that put participant delivery into Paused State. */
export type ParticipantRuntimePausedReason =
  | "delivery_byte_overflow"
  | "delivery_queue_overflow"
  | "delivery_retry_exhausted"
  | "invalid_server_envelope"
  | "non_contiguous_event"
  | "replay_gap_unrepaired"
  | "replay_window_exceeded"
  | "rest_replay_failed";

/**
 * Result returned by an adapter-specific task executor after task work finishes.
 */
export interface ParticipantTaskExecutorResult {
  /** Optional user-visible output event to publish before completion. */
  readonly output?: string | null;
  /** Structured completion payload stored on the durable task row. */
  readonly result: Record<string, unknown>;
}

/**
 * Runtime helpers and claimed task state passed to adapter-specific executors.
 */
export interface ParticipantTaskExecutorContext {
  /** Control epoch acquired for this participant WebSocket connection. */
  readonly controlEpoch?: number;
  /** Concrete runtime process id that owns the task claim. */
  readonly instanceId: string;
  /** Stable participant identity that owns the task claim. */
  readonly participantId: string;
  /** Bounded session events observed before this task executor started. */
  readonly recentEvents: readonly SessionEvent[];
  /** Publishes an additional user-visible output event for the active task. */
  readonly publishOutput: (output: string) => Promise<void>;
  /** Publishes an additional progress event for the active task. */
  readonly publishProgress: () => Promise<void>;
  /** Aborted on cancellation, loss of claim, or high-level worker shutdown. */
  readonly signal: AbortSignal;
  /** Durable session that owns the task. */
  readonly sessionId: string;
  /** Claimed task record returned by Tether after this participant won the claim. */
  readonly task: TaskRecord;
}

/**
 * Executes a claimed task and returns the durable completion payload.
 */
export type ParticipantTaskExecutor = (
  context: ParticipantTaskExecutorContext,
) => Promise<ParticipantTaskExecutorResult>;

/**
 * Decides whether a participant runtime should attempt a claim for a task.
 */
export type ParticipantTaskSelector = (task: TaskRecord) => boolean;

/** Handles one participant event before its durable cursor may advance. */
export type ParticipantRuntimeEventHandler = (event: SessionEvent) => void | Promise<void>;

/** Factory for participant WebSocket connections, injectable by tests and hosts. */
export type ParticipantRuntimeWebSocketFactory = (url: string) => WebSocket;

/**
 * Durable resume cursor for a participant runtime. When supplied, the runtime
 * resumes from the persisted sequence instead of replaying a fixed window from
 * `afterSeq` on every process start. `read` runs once at startup; `write` runs
 * throttled as events are handled and once more on graceful close.
 */
export interface ParticipantRuntimeCursorStore {
  /** Returns the last persisted event sequence, or null when none is stored. */
  read(): number | null | Promise<number | null>;
  /**
   * Atomically retains the maximum handled sequence. A timed-out earlier call
   * may finish late, so implementations must never replace a higher stored
   * cursor with a lower `seq`.
   */
  write(seq: number): void | Promise<void>;
}

/**
 * Throttle policy for durable cursor writes. Persists at most once per
 * `intervalMs`, or immediately once `eventCount` events have been observed
 * since the last write.
 */
export interface ParticipantRuntimeCursorPersistPolicy {
  /** Maximum observed events between writes before forcing a persist. */
  readonly eventCount?: number;
  /** Minimum delay between throttled cursor writes in milliseconds. */
  readonly intervalMs?: number;
  /** Maximum durable write attempts in one bounded retry cycle. */
  readonly retryAttempts?: number;
  /** Initial delay between durable write attempts. */
  readonly retryBaseDelayMs?: number;
  /** Maximum delay between durable write attempts. */
  readonly retryMaxDelayMs?: number;
  /** Maximum duration of one durable write attempt. */
  readonly writeTimeoutMs?: number;
}

/** Finite participant event delivery and recovery limits. */
export interface ParticipantRuntimeEventDeliveryPolicy {
  /** Maximum time one handler may run before recovery begins. */
  readonly handlerTimeoutMs?: number;
  /** Maximum retained raw-frame bytes across queued events and replay markers. */
  readonly maxQueueBytes?: number;
  /** Maximum queued events and replay markers retained per connection. */
  readonly maxQueueSize?: number;
  /** Failed deliveries of one sequence allowed before Paused State. */
  readonly maxRecoveryAttempts?: number;
}

/**
 * Connection settings for one external participant runtime process.
 */
export interface ParticipantRuntimeClientConfig {
  /** Last observed event sequence to resume after; acts as a resume floor. */
  readonly afterSeq: number;
  /** Bearer token sent to Tether; falls back to SERVICE_AUTH_TOKEN/TETHER_AUTH_TOKEN when omitted. */
  readonly authToken?: string | null;
  /** Public participant capabilities registered with the session. */
  readonly capabilities: Record<string, unknown>;
  /** Maximum time to wait for one correlated WebSocket command response. */
  readonly commandTimeoutMs?: number;
  /** Optional throttle policy for durable cursor writes. */
  readonly cursorPersist?: ParticipantRuntimeCursorPersistPolicy;
  /** Optional durable resume cursor. When omitted, resume behavior is unchanged. */
  readonly cursorStore?: ParticipantRuntimeCursorStore;
  /** Display name shown in participant presence. */
  readonly displayName: string;
  /** Optional finite event delivery and recovery limits. */
  readonly eventDelivery?: ParticipantRuntimeEventDeliveryPolicy;
  /** Concrete runtime process id that owns the WebSocket control lease. */
  readonly instanceId: string;
  /** Stable or generated participant identity controlled by this runtime. */
  readonly participantId: string;
  /** Optional reconnect backoff settings for long-running adapters. */
  readonly reconnect?: {
    /** Initial delay before reconnecting after an unexpected disconnect. */
    readonly baseDelayMs?: number;
    /** Maximum reconnect delay after repeated failures. */
    readonly maxDelayMs?: number;
  };
  /** Historical replay transport. Defaults to the existing bounded WebSocket replay. */
  readonly replayMode?: "websocket" | "rest";
  /** Runtime implementation kind, such as `generic_agent` or `codex`. */
  readonly runtimeKind: ParticipantRuntimeKind;
  /** Base URL of the Tether HTTP service. */
  readonly serviceUrl: string;
  /** Session the participant runtime connects to. */
  readonly sessionId: string;
  /** Shutdown deadline for delivery, socket and cursor, also used for high-level worker execution. */
  readonly shutdownTimeoutMs?: number;
  /** WebSocket implementation factory, injected by tests and non-Node hosts. */
  readonly webSocketFactory?: ParticipantRuntimeWebSocketFactory;
}

/**
 * Options for processing claimable tasks from the event stream.
 */
export interface ParticipantRuntimeTaskLoopOptions {
  /** Interval used to refresh active task claim leases. */
  readonly claimRefreshMs: number;
  /** Adapter-specific task executor. */
  readonly executor: ParticipantTaskExecutor;
  /** Whether to drain replayed and live tasks until idle, then exit. */
  readonly once: boolean;
  /** Optional post-replay barrier that must settle before buffered task dispatch. */
  readonly replayBarrier?: () => Promise<void>;
  /** Adapter-specific task selection rule. */
  readonly shouldClaimTask: ParticipantTaskSelector;
}

/** Cleanup callback returned by participant runtime lifecycle hooks. */
export type ParticipantRuntimeCleanup = () => void | Promise<void>;

/** Optional lifecycle hooks for the high-level participant runtime runner. */
export interface RunParticipantRuntimeHooks {
  /**
   * Handles stream and reconnect errors, plus terminal task command failures
   * in continuous mode. Omit to use structured stderr
   * logging; pass null only when the embedding host installs an equivalent
   * visible error path.
   */
  readonly onError?: ((error: Error) => void) | null;
  /**
   * Runs on the constructed client before its socket opens. Replay-consuming
   * observers must subscribe here. A returned cleanup runs during shutdown.
   */
  readonly onClientReady?: (
    client: ParticipantRuntimeClient,
  ) => undefined | ParticipantRuntimeCleanup | Promise<undefined | ParticipantRuntimeCleanup>;
  /**
   * Runs after historical replay completes and before the task claim loop
   * starts. Use this to publish startup status or register observers that must
   * receive replay backlog. A returned cleanup callback runs after the claim
   * loop exits.
   */
  readonly onReplayComplete?: (
    client: ParticipantRuntimeClient,
  ) => undefined | ParticipantRuntimeCleanup | Promise<undefined | ParticipantRuntimeCleanup>;
}

/**
 * High-level adapter entry point for running one participant runtime.
 */
export interface RunParticipantRuntimeInput extends ParticipantRuntimeClientConfig {
  /** Interval used to refresh active task claim leases. */
  readonly claimRefreshMs: number;
  /** Adapter-specific task executor. */
  readonly executor: ParticipantTaskExecutor;
  /** Optional lifecycle and error hooks for adapters with replay-ready setup. */
  readonly hooks?: RunParticipantRuntimeHooks;
  /** Whether to drain replayed and live tasks until idle, then exit. */
  readonly once?: boolean;
  /** Optional adapter-specific selector; defaults to work kind and participant ownership checks. */
  readonly shouldClaimTask?: ParticipantTaskSelector;
  /** Task kinds this runtime is willing to claim. */
  readonly workKinds: readonly string[];
}

/**
 * Runtime diagnostics for one participant WebSocket client.
 */
export interface ParticipantRuntimeClientDebugInfo extends BoundaryDebugInfo {
  /** Event sequence currently awaiting handler completion. */
  readonly activeDeliverySeq: number | null;
  /** Number of events received before a handler was attached. */
  readonly eventBacklogSize: number;
  /** Monotonic transport generation assigned at socket open. */
  readonly connectionGeneration: number;
  /** Number of registered event handlers. */
  readonly eventHandlerCount: number;
  /** Number of handler failures and timeouts observed. */
  readonly eventDeliveryFailureCount: number;
  /** Number of failed durable cursor write attempts since startup. */
  readonly cursorPersistFailureCount: number;
  /** Number of errors dropped from the bounded error backlog before any handler subscribed. */
  readonly droppedErrorCount: number;
  /** Highest event sequence whose non-empty handler snapshot completed. */
  readonly lastHandledSeq: number;
  /** Highest event sequence acknowledged by the durable cursor store. */
  readonly lastPersistedSeq: number;
  /** @deprecated Use `lastHandledSeq`; retained as a handled-cursor alias through 0.2.x. */
  readonly lastObservedSeq: number;
  /** Highest contiguous event sequence admitted from the current stream. */
  readonly lastReceivedSeq: number;
  /** Highest handled sequence waiting for durable acknowledgement. */
  readonly pendingCursorSeq: number | null;
  /** Terminal reason requiring explicit reconnect, or null while active. */
  readonly pausedReason: ParticipantRuntimePausedReason | null;
  /** Number of failed reconnect opens since startup, excluding post-open recovery reads. */
  readonly reconnectFailureCount: number;
  /** Number of successful reconnects since startup. */
  readonly reconnectSuccessCount: number;
  /** Number of delivery-triggered recovery attempts. */
  readonly recoveryCount: number;
  /** Whether the client has been intentionally closed. */
  readonly stopped: boolean;
  /** Number of in-flight command requests waiting for server responses. */
  readonly pendingCommandCount: number;
  /** Underlying WebSocket ready state. */
  readonly socketReadyState: number;
}

/** Applies one overall deadline to graceful participant shutdown settlement. */
async function withShutdownTimeout(
  settlement: Promise<void>,
  input: {
    readonly pendingPhases: () => readonly ParticipantRuntimeShutdownPhase[];
    readonly timeoutMs: number;
  },
): Promise<void> {
  let timeoutHandle: ReturnType<typeof setTimeout> | null = null;
  const timeout = new Promise<never>((_resolve, reject) => {
    timeoutHandle = setTimeout(() => {
      reject(
        new ParticipantRuntimeShutdownError({
          pendingPhases: input.pendingPhases(),
          reason: "timeout",
          timeoutMs: input.timeoutMs,
        }),
      );
    }, input.timeoutMs);
  });
  try {
    await Promise.race([settlement, timeout]);
  } finally {
    if (timeoutHandle !== null) {
      clearTimeout(timeoutHandle);
    }
  }
}

/** Owns high-level worker flow cancellation and settlement across connections. */
class WorkerLifetime {
  /** Active claim work indexed by its task-specific cancellation callback. */
  private readonly flows = new Map<() => void, Promise<void>>();
  /** Releases a pending loop when shutdown interrupts active work. */
  private resolveStop: (error?: Error) => void = () => {};
  /** Distinguishes a requested stop from a terminal stream failure. */
  readonly interrupted = new Promise<Error | undefined>((resolve) => {
    this.resolveStop = resolve;
  });
  /** No further claims may enter once shutdown begins. */
  private stopped = false;

  /** One-shot workers cannot assume an interrupted command was applied. */
  constructor(readonly once: boolean) {}

  /** Register before invoking adapter code, including synchronous stop from an executor. */
  async run(abort: () => void, start: () => Promise<void>): Promise<void> {
    if (this.stopped) return;
    const work = Promise.resolve().then(() => {
      if (!this.stopped) return start();
    });
    this.flows.set(abort, work);
    try {
      await work;
    } finally {
      this.flows.delete(abort);
    }
  }

  /** Interrupt even a one-shot WebSocket loop already waiting on its own pending work. */
  stop(error?: Error): void {
    if (this.stopped) return;
    this.stopped = true;
    if (!this.flows.size) return;
    this.resolveStop(error);
    for (const abort of this.flows.keys()) abort();
  }

  /** Start the transport deadline alongside executor settlement when work is interrupted. */
  get hasWork(): boolean {
    return this.flows.size > 0;
  }

  /** All active jobs share one deadline, regardless of how many ignore cancellation. */
  async settle(timeoutMs: number): Promise<void> {
    this.stop();
    if (!this.flows.size) return;
    await withShutdownTimeout(
      Promise.allSettled(this.flows.values()).then(() => undefined),
      {
        pendingPhases: () => ["executor"],
        timeoutMs,
      },
    );
  }
}

/** Private connection between the high-level runner and its own transport. */
const workerScope = Symbol("workerScope");
type RuntimeConfig = ParticipantRuntimeClientConfig & {
  /** Present only for a client constructed by runParticipantRuntime. */
  readonly [workerScope]?: WorkerLifetime;
};

/**
 * Checks whether a task is claimable by a participant with a work-kind allow
 * list.
 */
export function shouldClaimParticipantTask(
  task: TaskRecord,
  workKinds: readonly string[],
  participantId: string,
): boolean {
  if (!workKinds.includes(task.kind)) {
    return false;
  }
  if (task.completedAt || task.failedAt || task.cancelledAt) {
    return false;
  }
  return task.claimedBy === null || task.claimedBy === participantId;
}

/** Converts consecutive failures to the first zero-based retry index they carry. */
function recoveryDelayIndex(failures: number): number {
  return Math.max(0, failures - 1);
}

/**
 * Maps a non-negative loop delay index to the shared bounded reconnect policy.
 */
function reconnectDelayMs(attempt: number, config: ParticipantRuntimeClientConfig): number {
  return boundedReconnectDelayMs(Math.max(0, attempt), config.reconnect);
}

/**
 * Reusable WebSocket runtime client for external participants. It owns replay
 * buffering, command correlation, task claiming, claim refresh, cancellation,
 * and shutdown hooks so adapter workers only provide task-selection and
 * execution policy.
 */
export class ParticipantRuntimeClient {
  private static readonly maxRecentEvents = 80;
  private readonly closeHandlers = new Set<() => void>();
  private closePromise: Promise<void> = Promise.resolve();
  /** Completes closure when bootstrap ends before a socket exists. */
  private resolveTransportClose: (() => void) | null = null;
  /** Distinguishes unsocketed bootstrap from a transport whose close event is pending. */
  private transportHasSocket = false;
  private connectionGeneration = 0;
  private delivery: SerialEventDelivery<SessionEvent>;
  /** Serial delivery permits one live handler deadline across all socket generations. */
  private handlerTimer: ReturnType<typeof setTimeout> | undefined;
  /** Later handlers in an active snapshot must not keep a stopped host alive either. */
  private shutdownSettled = false;
  private deliveryFailureCount = 0;
  private deliveryRecoveryAttempts = 0;
  private deliveryRecoverySeq: number | null = null;
  private readonly deliveryUnsubscribers = new Map<ParticipantRuntimeEventHandler, () => void>();
  /** Count of errors evicted from the bounded backlog before any handler subscribed. */
  private droppedErrorCount = 0;
  private readonly errorBacklog: Error[] = [];
  private readonly eventHandlers = new Set<ParticipantRuntimeEventHandler>();
  private readonly errorHandlers = new Set<(error: Error) => void>();
  private lastHandledSeq: number;
  private cursorWriter: ParticipantCursorWriter;
  private eventsSinceCursorPersist = 0;
  private cursorPersistTimer: ReturnType<typeof setTimeout> | null = null;
  private readonly cursorPersistIntervalMs: number;
  private readonly cursorPersistEventCount: number;
  private readonly commandTimeoutMs: number;
  private readonly handlerTimeoutMs: number;
  private readonly maxDeliveryQueueBytes: number;
  private readonly maxDeliveryQueueSize: number;
  private readonly maxRecoveryAttempts: number;
  private readonly observability = new ModuleObservability(
    readModuleObservabilityOptions("ParticipantRuntimeClient"),
  );
  private readonly pendingCommands = new Map<string, PendingCommand>();
  private readonly recentEvents: SessionEvent[] = [];
  private reconnectPromise: Promise<void> | null = null;
  private reconnectFailureCount = 0;
  private reconnectSuccessCount = 0;
  private recoveryCount = 0;
  private currentControlEpoch: number | null = null;
  private replayComplete: Promise<void> = Promise.resolve();
  private rejectReplayComplete: ((error: Error) => void) | null = null;
  private resolveReplayComplete: (() => void) | null = null;
  private replayCompleteSettled = true;
  private pausedReason: ParticipantRuntimePausedReason | null = null;
  private preparedTransport: PreparedParticipantTransport | null = null;
  /** REST history owner for the current connection generation, or null in WebSocket mode. */
  private restReplay: ParticipantRestReplay | null = null;
  /** REST open and post-open failures carried into later loops, separate from public diagnostics. */
  private recoveryFailureCount = 0;
  /** Task-loop users complete recovery only after their canonical snapshot succeeds. */
  private restTaskRecoveryUsers = 0;
  private socket: WebSocket | null = null;
  private stopped = false;
  private shutdownPromise: Promise<void> | null = null;
  /** Active only for a high-level worker, independent of socket replacements. */
  private readonly worker: WorkerLifetime | undefined;
  private readonly shutdownTimeoutMs: number;
  private readonly webSocketFactory: ParticipantRuntimeWebSocketFactory;

  /**
   * Attaches protocol message handling to an already-created WebSocket.
   */
  private constructor(private readonly config: RuntimeConfig) {
    this.worker = config[workerScope];
    if (
      config.replayMode !== undefined &&
      config.replayMode !== "websocket" &&
      config.replayMode !== "rest"
    ) {
      throw new ParticipantRuntimeClientConfigurationError(
        "replayMode",
        "Participant runtime replayMode must be websocket or rest",
      );
    }
    this.lastHandledSeq = config.afterSeq;
    this.cursorWriter = this.createCursorWriter(config.afterSeq);
    this.commandTimeoutMs = resolveCommandTimeoutMs(config.commandTimeoutMs);
    this.handlerTimeoutMs = resolvePositiveIntegerConfig(
      "eventDelivery.handlerTimeoutMs",
      config.eventDelivery?.handlerTimeoutMs,
      defaultParticipantHandlerTimeoutMs,
    );
    this.maxDeliveryQueueBytes = resolvePositiveIntegerConfig(
      "eventDelivery.maxQueueBytes",
      config.eventDelivery?.maxQueueBytes,
      defaultParticipantMaxQueueBytes,
    );
    this.maxDeliveryQueueSize = resolvePositiveIntegerConfig(
      "eventDelivery.maxQueueSize",
      config.eventDelivery?.maxQueueSize,
      defaultParticipantMaxQueueSize,
    );
    this.delivery = this.createDelivery(config.afterSeq);
    this.maxRecoveryAttempts = resolvePositiveIntegerConfig(
      "eventDelivery.maxRecoveryAttempts",
      config.eventDelivery?.maxRecoveryAttempts,
      defaultParticipantMaxRecoveryAttempts,
    );
    this.shutdownTimeoutMs = resolvePositiveIntegerConfig(
      "shutdownTimeoutMs",
      config.shutdownTimeoutMs,
      defaultParticipantShutdownTimeoutMs,
    );
    this.cursorPersistIntervalMs =
      config.cursorPersist?.intervalMs ?? defaultCursorPersistIntervalMs;
    this.cursorPersistEventCount =
      config.cursorPersist?.eventCount ?? defaultCursorPersistEventCount;
    this.webSocketFactory = config.webSocketFactory ?? ((url) => new WebSocket(url));
  }

  /** Constructs a participant client and prepares replay state without opening a socket. */
  static async create(config: ParticipantRuntimeClientConfig): Promise<ParticipantRuntimeClient> {
    const client = new ParticipantRuntimeClient(config);
    const resumeSeq = await client.resolveInitialResumeSeq();
    client.lastHandledSeq = resumeSeq;
    client.cursorWriter = client.createCursorWriter(resumeSeq);
    client.prepareTransport(resumeSeq);
    return client;
  }

  /** Constructs and opens a command-capable participant client. */
  static async connect(config: ParticipantRuntimeClientConfig): Promise<ParticipantRuntimeClient> {
    const client = await ParticipantRuntimeClient.create(config);
    await client.open();
    return client;
  }

  /** Opens the transport prepared during construction or recovery. */
  async open(): Promise<ParticipantRuntimeClient> {
    if (this.stopped) {
      throw new Error("Cannot open a stopped participant runtime client");
    }
    const prepared = this.preparedTransport ?? this.prepareTransport(this.lastHandledSeq);
    this.preparedTransport = null;
    try {
      const restReplay = this.restReplay;
      const transportHead = restReplay ? await restReplay.discoverHead() : prepared.afterSeq;
      if (
        this.stopped ||
        prepared.generation !== this.connectionGeneration ||
        this.pausedReason !== null
      ) {
        throw new Error("Participant transport generation ended before socket open");
      }
      await this.attachPreparedTransport({ ...prepared, afterSeq: transportHead });
      if (restReplay) {
        void restReplay.replay(transportHead).catch((error: unknown) => {
          this.failRestReplay(error, prepared.generation, restReplay);
        });
      }
    } catch (error) {
      const openError =
        error instanceof Error ? error : new Error("Participant socket open failed");
      let reportedError: Error = openError;
      if (prepared.generation === this.connectionGeneration) {
        if (this.restReplay && !this.stopped) {
          if (isTransientRestReplayFailure(openError)) {
            if (!this.restReplay.aborted && this.pausedReason === null) {
              void this.endGeneration(openError);
              if (!this.reconnectPromise) this.emitError(openError);
            }
          } else {
            reportedError =
              this.failRestReplay(openError, prepared.generation, this.restReplay) ?? openError;
          }
        } else {
          this.settleReplayCompleteError(openError);
        }
      }
      if (!this.transportHasSocket || prepared.generation !== this.connectionGeneration)
        prepared.resolveClose();
      throw reportedError;
    }
    return this;
  }

  /**
   * Publishes one participant-originated event over the WebSocket command
   * channel.
   */
  async appendEvent(input: AppendSessionEventInput): Promise<void> {
    await this.observability.traceBoundary(
      "appendEvent",
      {
        eventId: input.eventId,
        producerId: input.producerId,
        sessionId: input.sessionId,
        type: input.type,
      },
      async () => {
        await this.sendCommand((requestId) =>
          buildWsPublishMessage({
            eventId: input.eventId,
            payload: input.payload,
            producerId: input.producerId,
            requestId,
            type: input.type,
          }),
        );
      },
    );
  }

  /**
   * Attempts to claim a task and returns null when another participant won.
   */
  async claimTask(taskId: string): Promise<TaskRecord | null> {
    return this.observability.traceBoundary(
      "claimTask",
      { taskId },
      async () => {
        const result = await this.sendCommand((requestId) =>
          buildWsTaskClaimMessage({ requestId, taskId }),
        );
        return result.task ?? null;
      },
      (task) => ({ claimed: task !== null }),
    );
  }

  /**
   * Requests a graceful WebSocket close.
   */
  close(): void {
    this.stopTransport();
    if (!this.shutdownPromise) this.persistCursor();
  }

  /** Stop admission and cancel scheduled persistence before the caller chooses a flush. */
  private stopTransport(): void {
    this.stopped = true;
    this.worker?.stop();
    this.restReplay?.abort();
    this.settleReplayCompleteError(
      new Error("Participant runtime stopped before replay completed"),
    );
    this.delivery.stop();
    this.clearCursorTimer();
    if (this.socket) {
      this.socket.close();
    } else if (!this.transportHasSocket) {
      this.resolveTransportClose?.();
    }
  }

  /**
   * Stops transport activity and waits for active delivery, socket closure,
   * and final durable cursor acknowledgement under one overall deadline.
   */
  closeAndWait(): Promise<void> {
    if (this.shutdownPromise) {
      return this.shutdownPromise;
    }
    const pendingPhases = new Set<ParticipantRuntimeShutdownPhase>(["delivery", "socket"]);
    const delivery = this.delivery;
    // Publish the shared result before a synchronous close listener can reenter.
    const settlement = this.settleGracefulShutdown(delivery, pendingPhases);
    const shutdown = withShutdownTimeout(settlement, {
      pendingPhases: () =>
        this.cursorWriter.debugInfo().pendingSeq === null
          ? [...pendingPhases]
          : ["cursor", ...pendingPhases],
      timeoutMs: this.shutdownTimeoutMs,
    }).finally(() => {
      this.cursorWriter.expire();
      this.shutdownSettled = true;
      this.handlerTimer?.unref?.();
    });
    this.shutdownPromise = shutdown;
    this.stopTransport();
    return shutdown;
  }

  /**
   * Drops the current transport without stopping the client. Long-running task
   * loops reconnect from the last observed event sequence.
   */
  disconnect(): void {
    this.socket?.terminate();
  }

  /**
   * Returns client-side queue, cursor, and pending-command counters.
   */
  debugInfo(): ParticipantRuntimeClientDebugInfo {
    const delivery = this.delivery.debugInfo();
    const cursor = this.cursorWriter.debugInfo();
    return {
      ...this.observability.debugInfo(),
      activeDeliverySeq: delivery.activeDeliverySeq,
      connectionGeneration: this.connectionGeneration,
      cursorPersistFailureCount: cursor.failureCount,
      droppedErrorCount: this.droppedErrorCount,
      eventBacklogSize: delivery.queueSize,
      eventHandlerCount: this.eventHandlers.size,
      eventDeliveryFailureCount: this.deliveryFailureCount,
      lastHandledSeq: this.lastHandledSeq,
      lastObservedSeq: this.lastHandledSeq,
      lastPersistedSeq: cursor.acknowledgedSeq,
      lastReceivedSeq: delivery.lastReceivedSeq,
      pausedReason: this.pausedReason,
      pendingCommandCount: this.pendingCommands.size,
      pendingCursorSeq: cursor.pendingSeq,
      reconnectFailureCount: this.reconnectFailureCount,
      reconnectSuccessCount: this.reconnectSuccessCount,
      recoveryCount: this.recoveryCount,
      socketReadyState: this.socket?.readyState ?? WebSocket.CLOSED,
      stopped: this.stopped,
    };
  }

  /**
   * Completes the active task claim with a structured result payload. The
   * server-issued Claim ID fences the completion against a superseded claim.
   */
  async completeTask(
    taskId: string,
    result: Record<string, unknown>,
    claimId: string,
  ): Promise<void> {
    await this.observability.traceBoundary("completeTask", { taskId }, () =>
      this.sendCommand((requestId) =>
        buildWsTaskCompleteMessage({ claimId, requestId, result, taskId }),
      ),
    );
  }

  /**
   * Fails the active task claim with a structured failure payload. The
   * server-issued Claim ID fences the failure against a superseded claim.
   */
  async failTask(taskId: string, failure: Record<string, unknown>, claimId: string): Promise<void> {
    await this.observability.traceBoundary("failTask", { taskId }, () =>
      this.sendCommand((requestId) =>
        buildWsTaskFailMessage({ claimId, failure, requestId, taskId }),
      ),
    );
  }

  /**
   * Registers a close callback and returns an unsubscribe function.
   */
  onClose(handler: () => void): () => void {
    this.closeHandlers.add(handler);
    return () => {
      this.closeHandlers.delete(handler);
    };
  }

  /**
   * Registers an error callback and returns an unsubscribe function.
   */
  onError(handler: (error: Error) => void): () => void {
    this.errorHandlers.add(handler);
    for (const error of this.errorBacklog.splice(0)) {
      handler(error);
    }
    return () => {
      this.errorHandlers.delete(handler);
    };
  }

  /**
   * Registers an event callback and drains any events received before the
   * handler was attached.
   */
  onEvent(handler: ParticipantRuntimeEventHandler): () => void {
    this.eventHandlers.add(handler);
    this.deliveryUnsubscribers.set(handler, this.delivery.onEvent(handler));
    return () => {
      this.eventHandlers.delete(handler);
      this.deliveryUnsubscribers.get(handler)?.();
      this.deliveryUnsubscribers.delete(handler);
    };
  }

  /**
   * Reopens the participant stream from the highest observed event sequence.
   */
  async reconnect(): Promise<ParticipantRuntimeClient> {
    this.pausedReason = null;
    this.deliveryRecoveryAttempts = 0;
    this.deliveryRecoverySeq = null;
    if (this.restReplay) {
      this.restReplay.abort();
      this.settleReplayCompleteError(new Error("Participant REST replay transport replaced"));
      if (!this.transportHasSocket) this.resolveTransportClose?.();
    }
    this.socket?.close();
    await this.waitForClose().catch(() => undefined);
    await this.requestReconnect(0);
    return this;
  }

  /**
   * Refreshes the active task claim lease and returns null if the claim is no
   * longer valid.
   */
  async refreshTaskClaim(taskId: string, claimId: string): Promise<TaskRecord | null> {
    return this.observability.traceBoundary(
      "refreshTaskClaim",
      { taskId },
      async () => {
        const result = await this.sendCommand((requestId) =>
          buildWsTaskRefreshMessage({ claimId, requestId, taskId }),
        );
        return result.task ?? null;
      },
      (task) => ({ refreshed: task !== null }),
    );
  }

  /**
   * Releases the active task claim so the task returns to the claimable pool
   * for another participant. The server-issued Claim ID fences the release
   * against a superseded claim.
   */
  async releaseTask(taskId: string, claimId: string): Promise<void> {
    await this.observability.traceBoundary("releaseTask", { taskId }, () =>
      this.sendCommand((requestId) => buildWsTaskReleaseMessage({ claimId, requestId, taskId })),
    );
  }

  /**
   * Processes claimable tasks from replay and live events until either the
   * one-shot worker reaches idle or the client stops.
   */
  async runClaimableTasks(options: ParticipantRuntimeTaskLoopOptions): Promise<void> {
    const worker = this.worker;
    const restRecovery = Boolean(this.restReplay);
    if (restRecovery) this.restTaskRecoveryUsers += 1;
    try {
      await Effect.runPromise(
        buildParticipantClaimableTaskLoop(
          {
            close: () => this.close(),
            connectionGeneration: () => this.connectionGeneration,
            isPaused: () => this.pausedReason !== null,
            isStopped: () => this.stopped,
            isTransportClosed: () =>
              this.transportHasSocket && this.socket?.readyState !== WebSocket.OPEN,
            ...(this.restReplay
              ? {
                  taskRecovery: {
                    load: () => this.loadReplayTasks(),
                    maxQueueBytes: this.maxDeliveryQueueBytes,
                    maxQueueSize: this.maxDeliveryQueueSize,
                    fail: (error: ParticipantRestReplayError) => {
                      const replay = this.restReplay;
                      if (replay) this.failRestReplay(error, this.connectionGeneration, replay);
                    },
                  },
                }
              : {}),
            onEvent: (handler) => this.onEvent(handler),
            reconnectAfterClose: () => this.requestReconnect(),
            runTaskClaimFlow: (input) =>
              worker
                ? worker.run(input.cancellation.abortActive, () => this.runTaskClaimFlow(input))
                : this.runTaskClaimFlow(input),
            waitForClose: () => this.waitForClose(),
            waitForReplayComplete: () => this.waitForReplayComplete(),
          },
          options,
        ),
      );
    } finally {
      if (restRecovery) this.restTaskRecoveryUsers -= 1;
    }
  }

  /**
   * Runs the claim, progress, execution, output, and completion sequence for
   * one task while respecting cancellation.
   */
  async runTaskClaimFlow(input: {
    readonly cancellation: TaskCancellationContext;
    readonly claimRefreshMs: number;
    readonly executor: ParticipantTaskExecutor;
    readonly task: TaskRecord;
  }): Promise<void> {
    const worker = this.worker;
    await this.observability.traceBoundary(
      "runTaskClaimFlow",
      {
        participantId: this.config.participantId,
        sessionId: this.config.sessionId,
        taskId: input.task.taskId,
      },
      () =>
        runParticipantTaskClaimFlow(
          this,
          {
            ...(this.currentControlEpoch === null
              ? {}
              : { controlEpoch: this.currentControlEpoch }),
            instanceId: this.config.instanceId,
            ...(worker && {
              onCommandFailure: (error: Error) => {
                if (worker.once) worker.stop(error);
                else this.emitError(error);
              },
            }),
            onLeaseExpired: () => {
              if (this.worker?.once)
                this.worker.stop(new Error("Task lease expired during one-shot processing"));
            },
            lastObservedSeq: this.lastHandledSeq,
            participantId: this.config.participantId,
            recentEvents: this.recentEvents,
            sessionId: this.config.sessionId,
          },
          this.observability,
          input,
        ),
    );
  }

  /**
   * Resolves when the current socket closes.
   */
  async waitForClose(): Promise<void> {
    await this.closePromise;
  }

  /**
   * Resolves once the server has finished replaying historical events.
   */
  async waitForReplayComplete(): Promise<void> {
    await this.replayComplete;
  }

  /** Prepares generation-fenced delivery and replay state before socket construction. */
  private prepareTransport(afterSeq: number): PreparedParticipantTransport {
    const generation = this.connectionGeneration + 1;
    this.connectionGeneration = generation;
    this.restReplay?.abort();
    this.replaceDelivery(afterSeq, generation);
    this.restReplay =
      this.config.replayMode === "rest"
        ? new ParticipantRestReplay({
            afterSeq,
            config: this.config,
            delivery: this.delivery,
            lastHandledSeq: () => this.lastHandledSeq,
            maxQueueBytes: this.maxDeliveryQueueBytes,
            maxQueueSize: this.maxDeliveryQueueSize,
            timeoutMs: this.commandTimeoutMs,
          })
        : null;
    this.currentControlEpoch = null;
    this.replayCompleteSettled = false;
    const replayComplete = new Promise<void>((resolve, reject) => {
      this.rejectReplayComplete = reject;
      this.resolveReplayComplete = resolve;
    });
    replayComplete.catch(() => undefined);
    this.replayComplete = replayComplete;
    let resolveClose = (): void => undefined;
    this.closePromise = new Promise((resolve) => {
      resolveClose = resolve;
    });
    this.resolveTransportClose = resolveClose;
    this.transportHasSocket = false;
    const prepared = { afterSeq, generation, resolveClose };
    this.preparedTransport = prepared;
    return prepared;
  }

  /** Retire a one-shot worker before an interrupted claim can settle or trigger recovery. */
  private interruptOneShot(cause: Error): void {
    if (!this.worker?.once || !this.worker.hasWork || this.stopped) return;
    this.stopped = true;
    this.delivery.stop();
    this.worker.stop(new Error("Connection lost during one-shot task processing", { cause }));
    this.rejectPendingCommandsAsUnknown(cause);
  }

  /** Attaches one prepared generation to a newly constructed WebSocket. */
  private async attachPreparedTransport(prepared: PreparedParticipantTransport): Promise<void> {
    const { afterSeq, generation } = prepared;
    const socket = this.webSocketFactory(
      buildParticipantRuntimeStreamUrl({
        ...this.config,
        afterSeq,
      }),
    );
    this.socket = socket;
    this.transportHasSocket = true;
    socket.once("close", () => {
      if (this.connectionGeneration === generation && this.socket === socket) {
        this.socket = null;
        const closed = new Error("WebSocket closed");
        this.interruptOneShot(closed);
        this.restReplay?.abort();
        if (this.restReplay) this.delivery.stop();
        this.settleReplayCompleteError(new Error("WebSocket closed before replay completed"));
        this.rejectPendingCommands(closed);
        for (const handler of this.closeHandlers) {
          handler();
        }
      }
      prepared.resolveClose();
    });
    socket.on("error", (error) => {
      if (this.connectionGeneration === generation && this.socket === socket) {
        this.interruptOneShot(error);
        this.restReplay?.abort();
        this.settleReplayCompleteError(error);
        this.rejectPendingCommands(error);
        this.emitError(error);
      }
    });
    socket.on("message", (data) => {
      if (this.socket === socket) this.handleMessage(data, generation);
    });
    await new Promise<void>((resolve, reject) => {
      /** A transport can close during the handshake without emitting an error. */
      const closed = () => reject(new Error("WebSocket closed before opening"));
      socket.once("close", closed);
      socket.once("open", () => {
        socket.off("close", closed);
        resolve();
      });
      socket.once("error", reject);
    });
  }

  /** Prepares and opens one recovery transport from the requested cursor. */
  private async openTransport(afterSeq: number): Promise<void> {
    this.prepareTransport(afterSeq);
    await this.open();
  }

  /**
   * Reopens the WebSocket stream with bounded retry backoff.
   */
  private async reconnectWithBackoff(initialDelayMs: number | null = null): Promise<void> {
    await Effect.runPromise(this.buildReconnectWithBackoff(initialDelayMs));
  }

  /** Records a failed REST open or post-open transient read for later recovery loops. */
  private recordRecoveryFailure(): void {
    this.recoveryFailureCount += 1;
  }

  /** Resets retry policy only after acknowledged progress or completed recovery. */
  private recordRecoveryProgress(): void {
    this.recoveryFailureCount = 0;
  }

  /** Coalesces every reconnect caller behind one transport-owner promise. */
  private requestReconnect(initialDelayMs: number | null = null): Promise<void> {
    if (this.reconnectPromise) {
      return this.reconnectPromise;
    }
    const reconnect = this.restReplay
      ? this.delivery.waitForSettlement().then(() => this.reconnectWithBackoff(initialDelayMs))
      : this.reconnectWithBackoff(initialDelayMs);
    this.reconnectPromise = reconnect;
    const clearOwner = (): void => {
      if (this.reconnectPromise === reconnect) {
        this.reconnectPromise = null;
      }
    };
    void reconnect.then(clearOwner, clearOwner);
    return reconnect;
  }

  /**
   * Builds the bounded reconnect loop as an Effect program.
   */
  private buildReconnectWithBackoff(
    initialDelayMs: number | null = null,
  ): Effect.Effect<void, never> {
    return Effect.gen({ self: this }, function* () {
      const carried = this.restReplay ? this.recoveryFailureCount : 0;
      const offset = recoveryDelayIndex(carried);
      let attempt = 0;
      let delayMs = initialDelayMs ?? reconnectDelayMs(attempt + offset, this.config);
      while (!this.stopped && this.pausedReason === null) {
        if (delayMs > 0) {
          yield* sleepUnrefEffect(delayMs);
        }
        if (this.stopped || this.pausedReason !== null) return;
        const opened = yield* Effect.result(
          Effect.tryPromise({
            catch: (error) => error,
            try: () => this.openTransport(this.lastHandledSeq),
          }),
        );
        if (Result.isSuccess(opened)) {
          this.reconnectSuccessCount += 1;
          return;
        }
        const error = opened.failure;
        this.reconnectFailureCount += 1;
        if (this.restReplay) this.recordRecoveryFailure();
        this.emitError(error instanceof Error ? error : new Error("Reconnect failed"));
        attempt += 1;
        delayMs = reconnectDelayMs(attempt + offset, this.config);
      }
    });
  }

  /**
   * Returns the currently open socket or throws a connection-level error.
   */
  private requireOpenSocket(): WebSocket {
    if (!this.socket || this.socket.readyState !== WebSocket.OPEN) {
      throw new Error("Participant runtime WebSocket is not open");
    }
    return this.socket;
  }

  /**
   * Parses one server envelope and routes it to event handlers, pending command
   * promises, or replay completion state.
   */
  private handleMessage(
    data: WebSocket.RawData,
    generation: number = this.connectionGeneration,
  ): void {
    if (
      generation !== this.connectionGeneration ||
      (this.restReplay && (this.stopped || this.pausedReason !== null))
    ) {
      return;
    }
    const frame = String(data);
    let parsed: unknown;
    try {
      parsed = JSON.parse(frame) as unknown;
    } catch (error) {
      if (this.restReplay) this.failRestReplay(error, generation, this.restReplay);
      else this.delivery.rejectInvalidEnvelope();
      return;
    }
    try {
      const frameByteLength = Buffer.byteLength(frame);
      const classified = classifyWebSocketServerEnvelope(parsed);
      if (classified.kind === "unknown-op") {
        // Forward compatibility: a newer server operation carries no event
        // delivery in the owned protocol, so skipping it preserves seq
        // contiguity; a future delivery-bearing op would surface as a
        // non-contiguous event and pause through the typed outcome.
        this.observability.debug(
          "handleMessage",
          "participant_transport.unknown_envelope_op_skipped",
          { generation, op: classified.op.slice(0, 64) },
        );
        return;
      }
      if (classified.kind === "malformed") {
        this.delivery.rejectInvalidEnvelope();
        return;
      }
      const envelope = classified.envelope;
      if (envelope.op === webSocketOperation.event) {
        if (!this.restReplay?.holdEvent(envelope.event, frameByteLength)) {
          this.delivery.enqueueEvent(envelope.event, frameByteLength);
        }
        return;
      }
      if (envelope.op === webSocketOperation.commandResult) {
        if (envelope.requestId) {
          const pending = this.settlePendingCommand(envelope.requestId);
          if (!pending) {
            return;
          }
          pending.resolve(envelope);
        }
        return;
      }
      if (envelope.op === webSocketOperation.error) {
        const error = new Error(envelope.error);
        if (envelope.requestId) {
          const pending = this.settlePendingCommand(envelope.requestId);
          if (!pending) {
            return;
          }
          // Older gateways reported lost ownership only through this exact refresh message.
          // A supplied reason takes precedence, even when the text matches.
          if (
            this.worker &&
            pending.op === webSocketOperation.taskRefresh &&
            (envelope.reason === "task_claim_lost" ||
              (envelope.reason === undefined &&
                envelope.error === "Task claim is missing, expired, or terminal"))
          ) {
            pending.resolve({
              command: pending.op,
              op: webSocketOperation.commandResult,
              requestId: envelope.requestId,
              task: null,
            });
            return;
          }
          const taskId = readStringField(envelope, "taskId") ?? pending.taskId;
          pending.reject(
            new ParticipantRuntimeCommandError({
              message: envelope.error,
              op: readStringField(envelope, "command") ?? pending.op,
              pendingCommandCount: this.pendingCommands.size,
              requestId: envelope.requestId,
              ...(taskId !== undefined ? { taskId } : {}),
            }),
          );
          return;
        }
        if (
          envelope.reason === "replay_window_exceeded" ||
          envelope.reason === "replay_gap_unrepaired"
        ) {
          const recovery = parseWebSocketRecoveryCondition(envelope);
          this.enterPausedState(
            envelope.reason,
            error,
            recovery?.limit === undefined ? {} : { limit: recovery.limit },
            generation,
          );
          return;
        }
        this.settleReplayCompleteError(error);
        this.emitError(error);
        return;
      }
      if (envelope.op === webSocketOperation.replayComplete) {
        if (
          envelope.controlEpoch !== undefined &&
          envelope.instanceId === this.config.instanceId &&
          envelope.participantId === this.config.participantId
        ) {
          this.currentControlEpoch = envelope.controlEpoch;
        }
        if (!this.restReplay?.holdMarker(this.currentControlEpoch !== null)) {
          this.delivery.enqueueReplayComplete();
        }
      }
    } catch (error) {
      if (this.restReplay) {
        this.failRestReplay(error, generation, this.restReplay);
      } else {
        this.emitError(
          error instanceof Error ? error : new Error("Failed to handle WebSocket message"),
        );
      }
    }
  }

  /** Reads active candidates only for the current REST replay generation. */
  private async loadReplayTasks(): Promise<readonly TaskRecord[]> {
    const replay = this.restReplay;
    const generation = this.connectionGeneration;
    if (!replay) return [];
    try {
      const tasks = await replay.loadActiveTasks();
      this.recordRecoveryProgress();
      return tasks;
    } catch (error) {
      throw this.failRestReplay(error, generation, replay) ?? error;
    }
  }

  /** Stops failed REST bootstrap without retaining or logging a response payload. */
  private failRestReplay(
    error: unknown,
    generation: number,
    replay: ParticipantRestReplay,
  ): ParticipantRuntimeTerminalStreamError | null {
    if (
      generation !== this.connectionGeneration ||
      replay !== this.restReplay ||
      replay.aborted ||
      this.stopped ||
      this.pausedReason !== null
    )
      return null;
    if (isTransientRestReplayFailure(error)) {
      this.recordRecoveryFailure();
      this.emitError(error);
      this.endGenerationAndReconnect(error, generation, null);
      return null;
    }
    let reason: ParticipantRuntimePausedReason = "rest_replay_failed";
    let details: Readonly<Record<string, number>> = {};
    if (error instanceof ParticipantRestReplayError) {
      reason = error.reason;
      details = error.safeDetails;
    }
    return this.enterPausedState(
      reason,
      error instanceof ParticipantRestReplayError || error instanceof RestParticipantTaskError
        ? error
        : undefined,
      details,
      generation,
    );
  }

  /** Creates the participant's shared serial delivery state machine. */
  private createDelivery(
    afterSeq: number,
    generation: number = this.connectionGeneration,
    previous?: SerialEventDelivery<SessionEvent>,
  ): SerialEventDelivery<SessionEvent> {
    return new SerialEventDelivery<SessionEvent>(
      {
        clock: {
          setTimeout: (callback, delayMs) => {
            const timer = setTimeout(callback, delayMs);
            if (this.shutdownSettled) timer.unref?.();
            this.handlerTimer = timer;
            return timer;
          },
          clearTimeout: (handle) => {
            if (this.handlerTimer === handle) this.handlerTimer = undefined;
            clearTimeout(handle as ReturnType<typeof setTimeout>);
          },
        },
        handlerTimeoutMs: this.handlerTimeoutMs,
        initialSeq: afterSeq,
        maxQueueBytes: this.maxDeliveryQueueBytes,
        maxQueueSize: this.maxDeliveryQueueSize,
        onOutcome: (outcome) => this.handleDeliveryOutcome(outcome, generation),
      },
      previous,
    );
  }

  /** Replaces connection-local delivery while preserving public subscriptions. */
  private replaceDelivery(afterSeq: number, generation: number = this.connectionGeneration): void {
    for (const unsubscribe of this.deliveryUnsubscribers.values()) {
      unsubscribe();
    }
    this.deliveryUnsubscribers.clear();
    this.delivery = this.createDelivery(afterSeq, generation, this.delivery);
    for (const handler of this.eventHandlers) {
      this.deliveryUnsubscribers.set(handler, this.delivery.onEvent(handler));
    }
  }

  /** Maps shared delivery outcomes to participant cursor and replay behavior. */
  private handleDeliveryOutcome(
    outcome: SerialEventDeliveryOutcome<SessionEvent>,
    generation: number,
  ): void {
    if (generation !== this.connectionGeneration) {
      return;
    }
    switch (outcome.kind) {
      case "delivery-byte-overflow":
        this.enterPausedState(
          serialDeliveryFailureReason(outcome.kind),
          undefined,
          {
            maxQueueBytes: outcome.maxQueueBytes,
            observedQueueBytes: outcome.observedQueueBytes,
          } satisfies ParticipantOverflowDetails["delivery_byte_overflow"],
          generation,
        );
        return;
      case "delivery-queue-overflow":
        this.enterPausedState(
          serialDeliveryFailureReason(outcome.kind),
          undefined,
          {
            maxQueueSize: outcome.maxQueueSize,
            observedQueueSize: outcome.observedQueueSize,
          } satisfies ParticipantOverflowDetails["delivery_queue_overflow"],
          generation,
        );
        return;
      case "duplicate-ignored":
        return;
      case "event-handled":
        if (outcome.event.seq > this.lastHandledSeq) this.recordRecoveryProgress();
        this.recordHandledEvent(outcome.event);
        this.restReplay?.notifyProgress();
        if (this.deliveryRecoverySeq === outcome.event.seq) {
          this.deliveryRecoveryAttempts = 0;
          this.deliveryRecoverySeq = null;
        }
        return;
      case "handler-failed":
        this.recoverFromDeliveryFailure(
          {
            cause: outcome.cause,
            event: outcome.event,
            handlerIndex: outcome.handlerIndex,
            reason: serialDeliveryFailureReason(outcome.kind),
            timeoutMs: null,
          },
          generation,
        );
        return;
      case "handler-timeout":
        this.recoverFromDeliveryFailure(
          {
            event: outcome.event,
            handlerIndex: outcome.handlerIndex,
            reason: serialDeliveryFailureReason(outcome.kind),
            timeoutMs: outcome.timeoutMs,
          },
          generation,
        );
        return;
      case "invalid-server-envelope":
        this.enterPausedState(serialDeliveryFailureReason(outcome.kind), undefined, {}, generation);
        return;
      case "non-contiguous-event":
        this.enterPausedState(
          serialDeliveryFailureReason(outcome.kind),
          undefined,
          { expectedSeq: outcome.expectedSeq, observedSeq: outcome.observedSeq },
          generation,
        );
        return;
      case "replay-complete":
        if (this.restTaskRecoveryUsers === 0) this.recordRecoveryProgress();
        this.settleReplayComplete();
        return;
    }
  }

  /** Applies bounded per-sequence recovery for one handler failure or timeout. */
  private recoverFromDeliveryFailure(
    input: {
      readonly cause?: unknown;
      readonly event: SessionEvent;
      readonly handlerIndex: number;
      readonly reason: "event_handler_failed" | "event_handler_timeout";
      readonly timeoutMs: number | null;
    },
    generation: number,
  ): void {
    if (this.stopped || this.pausedReason !== null || generation !== this.connectionGeneration) {
      return;
    }
    if (this.deliveryRecoverySeq !== input.event.seq) {
      this.deliveryRecoveryAttempts = 0;
      this.deliveryRecoverySeq = input.event.seq;
    }
    this.deliveryRecoveryAttempts += 1;
    this.deliveryFailureCount += 1;
    const error = new ParticipantRuntimeEventDeliveryError({
      attempt: this.deliveryRecoveryAttempts,
      ...(input.cause === undefined ? {} : { cause: input.cause }),
      eventId: input.event.eventId,
      handlerIndex: input.handlerIndex,
      reason: input.reason,
      seq: input.event.seq,
      ...(input.timeoutMs === null ? {} : { timeoutMs: input.timeoutMs }),
    });
    this.emitError(error);
    this.observability.debug("deliverEvent", "participant_event_delivery.failed", {
      attempt: error.attempt,
      eventId: error.eventId,
      generation,
      handlerIndex: error.handlerIndex,
      reason: error.reason,
      seq: error.seq,
    });
    if (this.deliveryRecoveryAttempts >= this.maxRecoveryAttempts) {
      this.enterPausedState(
        "delivery_retry_exhausted",
        error,
        { attempt: this.deliveryRecoveryAttempts, seq: input.event.seq },
        generation,
      );
      return;
    }
    this.recoveryCount += 1;
    const delayMs = reconnectDelayMs(
      recoveryDelayIndex(this.deliveryRecoveryAttempts),
      this.config,
    );
    this.observability.debug("recoverDelivery", "participant_event_delivery.recovering", {
      attempt: this.deliveryRecoveryAttempts,
      delayMs,
      generation,
      handledSeq: this.lastHandledSeq,
      seq: input.event.seq,
    });
    this.endGenerationAndReconnect(error, generation, delayMs);
  }

  /** Tears down one failed generation, including reads, queued delivery and command outcomes. */
  private endGeneration(error: Error): Promise<void> {
    this.interruptOneShot(error);
    const replay = this.restReplay;
    replay?.abort();
    this.delivery.stop();
    this.settleReplayCompleteError(error);
    this.rejectPendingCommandsAsUnknown(error);
    const delivery = this.delivery;
    const socket = this.socket;
    const close = this.closePromise;
    this.socket = null;
    socket?.close();
    /** REST requestReconnect owns settlement; WebSocket handler recovery retains its barrier. */
    return replay
      ? close
      : Promise.all([close, delivery.waitForSettlement()]).then(() => undefined);
  }

  /** Ends failed delivery and rejoins the existing reconnect owner after socket closure. */
  private endGenerationAndReconnect(
    error: Error,
    generation: number,
    delayMs: number | null,
  ): void {
    const ended = this.endGeneration(error);
    void ended.then(async () => {
      await this.reconnectPromise?.catch(() => undefined);
      if (!this.stopped && this.pausedReason === null && generation === this.connectionGeneration)
        await this.requestReconnect(delayMs);
    });
  }

  /** Enters terminal Paused State without opening another socket. */
  private enterPausedState(
    reason: ParticipantRuntimePausedReason,
    cause: unknown,
    safeDetails: Readonly<Record<string, number | string | null>>,
    generation: number,
  ): ParticipantRuntimeTerminalStreamError | null {
    if (generation !== this.connectionGeneration || this.pausedReason !== null) {
      return null;
    }
    this.pausedReason = reason;
    this.restReplay?.abort();
    // Local queue failures already halt delivery and retain the backlog for diagnostics.
    if (
      this.restReplay ||
      reason === "replay_window_exceeded" ||
      reason === "replay_gap_unrepaired"
    )
      this.delivery?.stop();
    const error = new ParticipantRuntimeTerminalStreamError({
      ...(cause === undefined ? {} : { cause }),
      reason,
      safeDetails,
    });
    this.worker?.stop(error);
    this.emitError(error);
    this.observability.debug("recoverDelivery", "participant_event_delivery.paused", {
      generation,
      reason,
      ...safeDetails,
    });
    this.settleReplayCompleteError(error);
    this.rejectPendingCommandsAsUnknown(error);
    const socket = this.socket;
    this.socket = null;
    socket?.close();
    return error;
  }

  /**
   * Routes a connection-level or message-handling error to registered error
   * handlers instead of throwing out of a ws event listener, which would
   * surface as an unhandled exception.
   */
  private emitError(error: Error): void {
    if (this.errorHandlers.size === 0) {
      if (this.errorBacklog.length >= participantMaxErrorBacklog) {
        this.errorBacklog.shift();
        this.droppedErrorCount += 1;
      }
      this.errorBacklog.push(error);
      return;
    }
    for (const handler of this.errorHandlers) {
      handler(error);
    }
  }

  /** Resolves the replay wait once, preserving later reconnect state. */
  private settleReplayComplete(): void {
    if (this.replayCompleteSettled) {
      return;
    }
    this.replayCompleteSettled = true;
    this.resolveReplayComplete?.();
    this.resolveReplayComplete = null;
    this.rejectReplayComplete = null;
  }

  /** Rejects the replay wait once when the socket fails before replay.complete. */
  private settleReplayCompleteError(error: Error): void {
    if (this.replayCompleteSettled) {
      return;
    }
    this.replayCompleteSettled = true;
    this.rejectReplayComplete?.(error);
    this.resolveReplayComplete = null;
    this.rejectReplayComplete = null;
  }

  /**
   * Keeps a bounded in-memory window of replay/live events for executors that
   * need conversation context without reimplementing stream replay.
   */
  private rememberEvent(event: SessionEvent): void {
    if (
      this.recentEvents.some(
        (recent) => recent.seq === event.seq && recent.eventId === event.eventId,
      )
    ) {
      return;
    }
    this.recentEvents.push(event);
    if (this.recentEvents.length > ParticipantRuntimeClient.maxRecentEvents) {
      this.recentEvents.splice(
        0,
        this.recentEvents.length - ParticipantRuntimeClient.maxRecentEvents,
      );
    }
  }

  /**
   * Resolves the startup resume sequence from the durable cursor, never below
   * the configured `afterSeq` floor. Returns `afterSeq` when no cursor store is
   * configured, preserving the fixed-window resume behavior.
   */
  private async resolveInitialResumeSeq(): Promise<number> {
    const cursorStore = this.config.cursorStore;
    if (!cursorStore) {
      return this.config.afterSeq;
    }
    const stored = await cursorStore.read();
    return resolveResumeSeq(this.config.afterSeq, stored);
  }

  /**
   * Advances the handled cursor once an event's handlers have been invoked and
   * schedules a durable persist. Only sequences that have actually been
   * delivered to a handler reach the durable store, so a restart never resumes
   * past an event that was merely received but never handled. No-op when the
   * sequence has not advanced past the last handled value.
   */
  private recordHandledEvent(event: SessionEvent): void {
    if (event.seq <= this.lastHandledSeq) {
      return;
    }
    this.lastHandledSeq = event.seq;
    this.rememberEvent(event);
    this.cursorWriter.update(event.seq);
    if (!this.shutdownPromise) this.scheduleCursorPersist();
  }

  /**
   * Records that the handled cursor advanced and persists it under the
   * configured throttle: immediately once enough events accumulate, otherwise
   * on a trailing timer. No-op when no cursor store is configured.
   */
  private scheduleCursorPersist(): void {
    if (!this.config.cursorStore) {
      return;
    }
    this.eventsSinceCursorPersist += 1;
    if (this.eventsSinceCursorPersist >= this.cursorPersistEventCount) {
      this.persistCursor();
      return;
    }
    if (this.cursorPersistTimer === null) {
      const timer = setTimeout(() => {
        this.cursorPersistTimer = null;
        this.persistCursor();
      }, this.cursorPersistIntervalMs);
      timer.unref?.();
      this.cursorPersistTimer = timer;
    }
  }

  /** A pending timer must not start a competing flush during shutdown. */
  private clearCursorTimer(): void {
    if (this.cursorPersistTimer !== null) {
      clearTimeout(this.cursorPersistTimer);
      this.cursorPersistTimer = null;
    }
  }

  /**
   * Writes the highest handled event sequence to the durable cursor store,
   * skipping when it has not advanced past the last persisted value. Only
   * sequences confirmed as handled are persisted, never a value ahead of the
   * events the runtime has actually processed.
   */
  private persistCursor(): void {
    this.clearCursorTimer();
    this.eventsSinceCursorPersist = 0;
    this.cursorWriter.update(this.lastHandledSeq);
    void this.cursorWriter.flush();
  }

  /** Builds the sole serialized durable cursor writer for this runtime. */
  private createCursorWriter(acknowledgedSeq: number): ParticipantCursorWriter {
    return new ParticipantCursorWriter({
      acknowledgedSeq,
      onError: (error) => this.emitError(error),
      retryAttempts: resolvePositiveIntegerConfig(
        "cursorPersist.retryAttempts",
        this.config.cursorPersist?.retryAttempts,
        defaultCursorPersistRetryAttempts,
      ),
      retryBaseDelayMs: resolvePositiveIntegerConfig(
        "cursorPersist.retryBaseDelayMs",
        this.config.cursorPersist?.retryBaseDelayMs,
        defaultCursorPersistRetryBaseDelayMs,
      ),
      retryMaxDelayMs: resolvePositiveIntegerConfig(
        "cursorPersist.retryMaxDelayMs",
        this.config.cursorPersist?.retryMaxDelayMs,
        defaultCursorPersistRetryMaxDelayMs,
      ),
      ...(this.config.cursorStore === undefined
        ? {}
        : { store: { write: (seq: number) => this.config.cursorStore?.write(seq) } }),
      writeTimeoutMs: resolvePositiveIntegerConfig(
        "cursorPersist.writeTimeoutMs",
        this.config.cursorPersist?.writeTimeoutMs,
        defaultCursorPersistWriteTimeoutMs,
      ),
    });
  }

  /** Settles graceful shutdown phases while retaining incomplete phase detail. */
  private async settleGracefulShutdown(
    delivery: SerialEventDelivery<SessionEvent>,
    pendingPhases: Set<ParticipantRuntimeShutdownPhase>,
  ): Promise<void> {
    // Reserve the final write cycle now, but observe delivery after stopTransport
    // has discarded queued frames and transferred any retired handler waiters.
    const delivered = Promise.resolve()
      .then(() => delivery.waitForSettlement())
      .then(() => {
        pendingPhases.delete("delivery");
      });
    const closed = this.closePromise.then(() => {
      pendingPhases.delete("socket");
    });
    const [cursorOutcome] = await Promise.all([this.cursorWriter.flushFinal(delivered), closed]);
    if (cursorOutcome.status === "pending") {
      throw new ParticipantRuntimeShutdownError({
        pendingPhases: ["cursor"],
        reason: "incomplete",
        timeoutMs: this.shutdownTimeoutMs,
      });
    }
  }

  /**
   * Rejects all pending command promises with a shared connection-level error.
   */
  private rejectPendingCommands(error: Error): void {
    const pendingCommands = [...this.pendingCommands.values()];
    this.pendingCommands.clear();
    for (const pending of pendingCommands) {
      clearTimeout(pending.timeout);
      pending.reject(error);
    }
  }

  /** Rejects commands interrupted by recovery without implying safe retry. */
  private rejectPendingCommandsAsUnknown(cause: Error): void {
    const pendingCommands = [...this.pendingCommands.values()];
    this.pendingCommands.clear();
    for (const pending of pendingCommands) {
      clearTimeout(pending.timeout);
      pending.reject(
        new ParticipantRuntimeCommandOutcomeUnknownError({
          cause,
          op: pending.op,
          requestId: pending.requestId,
          ...(pending.taskId === undefined ? {} : { taskId: pending.taskId }),
        }),
      );
    }
  }

  /**
   * Sends a command with a generated request id and waits for its matching
   * command result or error envelope.
   */
  private async sendCommand(
    buildCommand: (requestId: string) => WebSocketCommandMessage,
  ): Promise<CommandResultEnvelope> {
    const result = await Effect.runPromise(Effect.result(this.buildCommandRequest(buildCommand)));
    if (Result.isFailure(result)) {
      throw result.failure;
    }
    return result.success;
  }

  /**
   * Builds one correlated WebSocket command request and guarantees pending
   * command cleanup if the waiting Effect is interrupted.
   */
  private buildCommandRequest(
    buildCommand: (requestId: string) => WebSocketCommandMessage,
  ): Effect.Effect<CommandResultEnvelope, Error> {
    const requestId = `req_${randomUUID()}`;
    return Effect.callback<CommandResultEnvelope, Error>((resume) => {
      const command = buildCommand(requestId);
      const commandContext = readCommandContext(command, requestId);
      const resolve = (result: CommandResultEnvelope): void => {
        resume(Effect.succeed(result));
      };
      const reject = (error: Error): void => {
        resume(Effect.fail(error));
      };
      const timeout = setTimeout(() => {
        const pending = this.settlePendingCommand(requestId);
        if (!pending) {
          return;
        }
        pending.reject(
          new ParticipantRuntimeCommandTimeoutError({
            op: pending.op,
            pendingCommandCount: this.pendingCommands.size,
            requestId: pending.requestId,
            ...(pending.taskId !== undefined ? { taskId: pending.taskId } : {}),
            timeoutMs: this.commandTimeoutMs,
          }),
        );
      }, this.commandTimeoutMs);
      timeout.unref?.();
      this.pendingCommands.set(requestId, {
        ...commandContext,
        reject,
        resolve,
        timeout,
      });
      try {
        this.requireOpenSocket().send(JSON.stringify(command));
      } catch (error) {
        this.settlePendingCommand(requestId);
        const failure = this.worker
          ? new ParticipantRuntimeCommandSendError(commandContext, error)
          : error instanceof Error
            ? error
            : new Error("Command send failed");
        resume(Effect.fail(failure));
      }
      return Effect.sync(() => {
        this.settlePendingCommand(requestId);
      });
    });
  }

  /** Removes one pending command and clears its timer before settlement. */
  private settlePendingCommand(requestId: string): PendingCommand | null {
    const pending = this.pendingCommands.get(requestId);
    if (!pending) {
      return null;
    }
    this.pendingCommands.delete(requestId);
    clearTimeout(pending.timeout);
    return pending;
  }
}

/**
 * Builds the WebSocket stream URL with participant identity and capabilities in
 * query parameters.
 */
export function buildParticipantRuntimeStreamUrl(config: ParticipantRuntimeClientConfig): string {
  const url = new URL(`/sessions/${config.sessionId}/stream`, config.serviceUrl);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.searchParams.set("after", String(config.afterSeq));
  url.searchParams.set("capabilities", JSON.stringify(config.capabilities));
  url.searchParams.set("displayName", config.displayName);
  url.searchParams.set("instanceId", config.instanceId);
  url.searchParams.set("participantId", config.participantId);
  url.searchParams.set("runtimeKind", config.runtimeKind);
  const authToken = resolveServiceAuthToken(config.authToken);
  if (authToken) {
    url.searchParams.set("access_token", authToken);
  }
  return url.toString();
}

/**
 * Resolves the durable resume sequence from the store whenever it contains a
 * valid cursor. `afterSeq` is only the seed for an empty or absent store.
 */
export function resolveResumeSeq(afterSeq: number, storedSeq: number | null): number {
  return typeof storedSeq === "number" && Number.isFinite(storedSeq) && storedSeq >= 0
    ? storedSeq
    : afterSeq;
}

/** Resolves and validates the finite command response timeout. */
export function resolveCommandTimeoutMs(commandTimeoutMs: number | undefined): number {
  const resolved = commandTimeoutMs ?? defaultCommandTimeoutMs;
  if (!Number.isFinite(resolved) || resolved <= 0) {
    throw new ParticipantRuntimeClientConfigurationError(
      "commandTimeoutMs",
      "Participant runtime commandTimeoutMs must be a finite positive number",
    );
  }
  return resolved;
}

/** Resolves one optional finite positive integer participant policy value. */
function resolvePositiveIntegerConfig(
  field: string,
  value: number | undefined,
  defaultValue: number,
): number {
  const resolved = value ?? defaultValue;
  if (!Number.isInteger(resolved) || resolved <= 0) {
    throw new ParticipantRuntimeClientConfigurationError(
      field,
      `Participant runtime ${field} must be a finite positive integer`,
    );
  }
  return resolved;
}

/** Extracts bounded command metadata without retaining the full payload. */
function readCommandContext(command: WebSocketCommandMessage, requestId: string): CommandContext {
  const taskId = readStringField(command, "taskId");
  return {
    op: command.op,
    requestId,
    ...(taskId !== undefined ? { taskId } : {}),
  };
}

/** Reads one string field from a passthrough protocol record. */
function readStringField(record: Record<string, unknown>, field: string): string | undefined {
  const value = record[field];
  return typeof value === "string" ? value : undefined;
}

/** Writes one structured participant runtime error payload to stderr. */
function writeDefaultRuntimeError(
  error: Error,
  client: ParticipantRuntimeClient,
  input: RunParticipantRuntimeInput,
): void {
  const debug = client.debugInfo();
  process.stderr.write(
    `${JSON.stringify({
      errorMessage:
        error instanceof ParticipantRuntimeCommandError ? "Task command refused" : error.message,
      errorName: error.name,
      instanceId: input.instanceId,
      participantId: input.participantId,
      reconnectFailureCount: debug.reconnectFailureCount,
      runtimeKind: input.runtimeKind,
      sessionId: input.sessionId,
      type: "participant_runtime.error",
    })}\n`,
  );
}

/**
 * Runs a participant runtime using the reusable client boundary. Adapters call
 * this when they only need to provide identity, capabilities, task selection,
 * and execution policy.
 */
export async function runParticipantRuntime(input: RunParticipantRuntimeInput): Promise<void> {
  const worker = new WorkerLifetime(input.once ?? false);
  const config: RuntimeConfig = { ...input, [workerScope]: worker };
  const client = await ParticipantRuntimeClient.create(config);
  const reportError =
    input.hooks?.onError === null
      ? null
      : (input.hooks?.onError ??
        ((error: Error) => writeDefaultRuntimeError(error, client, input)));
  const unsubscribeError = reportError ? client.onError(reportError) : undefined;
  /** A late callback cannot reject the original run or interrupt remaining cleanups. */
  const reportLateCleanup = (error: unknown): void => {
    try {
      reportError?.(
        error instanceof Error ? error : new Error("Late cleanup failed", { cause: error }),
      );
    } catch {
      // A failing reporter must not strand the rest of the cleanup stack.
    }
  };
  let disposing = false;
  const cleanups: ParticipantRuntimeCleanup[] = [];
  let runError: unknown;
  try {
    const clientReadyResult = await input.hooks?.onClientReady?.(client);
    if (typeof clientReadyResult === "function") {
      cleanups.push(clientReadyResult);
    }
    const claimableTasks = client.runClaimableTasks({
      claimRefreshMs: input.claimRefreshMs,
      executor: input.executor,
      once: input.once ?? false,
      replayBarrier: async () => {
        const replayHookResult = await input.hooks?.onReplayComplete?.(client);
        if (typeof replayHookResult !== "function") return;
        if (!disposing) {
          cleanups.push(replayHookResult);
          return;
        }
        // A retired connection's hook can finish after the cleanup stack has drained.
        try {
          await replayHookResult();
        } catch (error) {
          reportLateCleanup(error);
        }
      },
      shouldClaimTask:
        input.shouldClaimTask ??
        ((task) => shouldClaimParticipantTask(task, input.workKinds, input.participantId)),
    });
    claimableTasks.catch(() => undefined);
    await client.open();
    const interruption = await Promise.race([claimableTasks, worker.interrupted]);
    if (interruption) throw interruption;
  } catch (error) {
    runError = error;
  }
  const shutdownErrors: unknown[] = [];
  const closing = worker.hasWork
    ? client.closeAndWait().catch((error: unknown) => {
        shutdownErrors.push(error);
      })
    : undefined;
  const timeoutMs = input.shutdownTimeoutMs ?? defaultParticipantShutdownTimeoutMs;
  let detached = false;
  /** Keep unwinding in order if the caller's deadline expires inside a cleanup. */
  const dispose = async (): Promise<void> => {
    try {
      await worker.settle(timeoutMs);
    } catch (error) {
      shutdownErrors.push(error);
    }
    disposing = true;
    for (const cleanup of cleanups.reverse()) {
      try {
        await cleanup();
      } catch (error) {
        if (detached) reportLateCleanup(error);
        else shutdownErrors.push(error);
      }
    }
  };
  try {
    // Start both deadlines together. The executor timeout fires first and releases cleanup.
    if (closing)
      await withShutdownTimeout(dispose(), { pendingPhases: () => ["cleanup"], timeoutMs });
    else await dispose();
  } catch (error) {
    detached = true;
    shutdownErrors.push(error);
  }
  try {
    await (closing ?? client.closeAndWait());
  } catch (error) {
    shutdownErrors.push(error);
  }
  unsubscribeError?.();
  if (runError !== undefined) {
    if (shutdownErrors.length > 0) {
      throw new AggregateError([runError, ...shutdownErrors], "Participant runtime failed");
    }
    throw runError;
  }
  if (shutdownErrors.length === 1) {
    throw shutdownErrors[0];
  }
  if (shutdownErrors.length > 1) {
    throw new AggregateError(shutdownErrors, "Participant runtime shutdown failed");
  }
}
