import { Effect } from "effect";

import {
  isTransientRestReplayFailure,
  ParticipantRestReplayError,
  taskFromReplayStateEvent,
} from "./participant-rest-replay.js";
import { RecoveryTaskState } from "./participant-recovery-task-state.js";
import { ParticipantTaskExecutionError } from "./participant-task-execution-error.js";
import { sessionEventType, taskFromClaimableEvent } from "./protocol.js";
import { TaskCancellationRegistry } from "./task-cancellation-registry.js";
import type {
  ParticipantRuntimeTaskLoopOptions,
  ParticipantTaskExecutor,
} from "./participant-runtime-client.js";
import type { SessionEvent, TaskRecord } from "./types.js";

/** Shared terminal task-loop message in both transport modes. */
const pausedTaskLoopMessage = "Participant task loop entered Paused State";

/** Cancellation state passed from the claimable-task runner into one task flow. */
export interface TaskCancellationContext {
  /** Aborts the active executor signal for this task. */
  readonly abortActive: () => void;
  /** Returns whether cancellation has been observed for this task. */
  readonly isCancelled: () => boolean;
  /** Executor cancellation signal. */
  readonly signal: AbortSignal;
}

/** Minimal participant client surface needed by the claimable-task runner. */
export interface ParticipantClaimableTaskRunnerClient {
  /** Intentionally closes the participant client. */
  readonly close: () => void;
  /** Returns the transport generation currently admitting event callbacks. */
  readonly connectionGeneration: () => number;
  /** Returns whether the participant client is intentionally stopped. */
  readonly isStopped: () => boolean;
  /** True after the current socket begins closing, before replacement. */
  readonly isTransportClosed: () => boolean;
  /** Returns whether terminal delivery policy requires explicit remediation. */
  readonly isPaused: () => boolean;
  /** REST recovery owns finite task state and loads candidates before dispatch. */
  readonly taskRecovery?: {
    /** Loads the canonical active-task snapshot under this generation's read policy. */
    readonly load: () => Promise<readonly TaskRecord[]>;
    /** Maximum retained task bytes, independently equal to the delivery byte budget. */
    readonly maxQueueBytes: number;
    /** Maximum retained task identities, independently equal to the delivery item budget. */
    readonly maxQueueSize: number;
    /** Reports admission failures through the runtime's terminal delivery policy. */
    readonly fail: (error: ParticipantRestReplayError) => void;
  };
  /** Registers a live/replayed event handler. */
  readonly onEvent: (handler: (event: SessionEvent) => void) => () => void;
  /** Reconnects the participant stream using the client's configured backoff. */
  readonly reconnectAfterClose: () => Promise<void>;
  /** Runs one claimed task flow. */
  readonly runTaskClaimFlow: (input: {
    readonly cancellation: TaskCancellationContext;
    readonly claimRefreshMs: number;
    readonly executor: ParticipantTaskExecutor;
    readonly task: TaskRecord;
  }) => Promise<void>;
  /** Resolves when the current socket closes. */
  readonly waitForClose: () => Promise<void>;
  /** Resolves after server replay is complete. */
  readonly waitForReplayComplete: () => Promise<void>;
}

/** Filters terminal rows before custom selection or task dispatch. */
function isDispatchableClaimableTask(task: TaskRecord): boolean {
  return !task.completedAt && !task.failedAt && !task.cancelledAt;
}

/** Uses the existing claim flow and cancellation registry for either transport mode. */
async function processTask(
  client: Pick<ParticipantClaimableTaskRunnerClient, "runTaskClaimFlow">,
  executor: ParticipantTaskExecutor,
  claimRefreshMs: number,
  cancellations: TaskCancellationRegistry,
  processing: Set<string>,
  task: TaskRecord,
): Promise<void> {
  if (processing.has(task.taskId) || cancellations.isCancelled(task.taskId)) return;
  const signal = cancellations.begin(task.taskId);
  processing.add(task.taskId);
  try {
    await client.runTaskClaimFlow({
      cancellation: {
        abortActive: () => cancellations.abortActive(task.taskId),
        isCancelled: () => cancellations.isCancelled(task.taskId),
        signal,
      },
      claimRefreshMs,
      executor,
      task,
    });
  } finally {
    cancellations.end(task.taskId);
    processing.delete(task.taskId);
  }
}

/** Retain only retry timing here. The admission queues own all task records. */
class TaskRetryDelays {
  /** One clock per failed task, including a short window for a late release event. */
  private readonly delays = new Map<
    string,
    { delay: number; blocked: boolean; timer: ReturnType<typeof setTimeout> }
  >();

  /** A blocked task keeps its place but never occupies an executor. */
  readonly blocked = (taskId: string) => this.delays.get(taskId)?.blocked === true;

  /** End the previous interval on admission or terminal lifecycle progress. */
  clear(taskId: string): number | undefined {
    const state = this.delays.get(taskId);
    if (!state) return;
    clearTimeout(state.timer);
    this.delays.delete(taskId);
    return state.delay;
  }

  /** Remember the delay across an asynchronous release, without issuing claims from a timer. */
  failed(taskId: string, previous: number | undefined, wake: () => void): void {
    const delay = previous === undefined ? 0 : Math.min(2000, Math.max(100, previous * 2));
    /** Drop timing history when a release never arrives. */
    const forget = () => {
      this.delays.delete(taskId);
    };
    /** Reconsider eligible work without bypassing selection or cancellation. */
    const resume = () => {
      const state = this.delays.get(taskId);
      if (!state) return;
      state.blocked = false;
      state.timer = setTimeout(forget, 2000);
      state.timer.unref?.();
      wake();
    };
    const timer = delay ? setTimeout(resume, delay) : setTimeout(forget, 2000);
    timer.unref?.();
    this.delays.set(taskId, { delay, blocked: delay > 0, timer });
  }

  /** Release all clocks when the loop no longer owns task admission. */
  close(): void {
    for (const id of this.delays.keys()) this.clear(id);
  }
}

/** Builds the replay/live claimable-task loop for one participant runtime. */
export function buildParticipantClaimableTaskLoop(
  client: ParticipantClaimableTaskRunnerClient,
  options: ParticipantRuntimeTaskLoopOptions,
): Effect.Effect<void, unknown> {
  const cancellations = new TaskCancellationRegistry();
  const processing = new Set<string>();
  const pendingWork = new Set<Promise<void>>();
  /** A confirmed retry has no generation owner. Replacement replay can still withdraw it. */
  const replayTasks = new Map<
    string,
    { readonly generation: number | null; readonly task: TaskRecord }
  >();
  const recovery = client.taskRecovery;
  const restTasks = recovery ? new RecoveryTaskState(recovery) : null;
  const retries = new TaskRetryDelays();
  let disposed = false;
  /** Deferred selection runs outside the event handler and must fail the active loop. */
  let rejectDispatch: ((error: unknown) => void) | undefined;
  let idleWake: (() => void) | null = null;
  let replayReadyGeneration: number | null = null;
  let replayEpoch = 0;

  /** Selection is user code and may retire the connection synchronously. */
  const canDispatch = () =>
    !client.isStopped() && !client.isPaused() && !client.isTransportClosed();

  /** Any pending candidate, even during backoff, keeps a one-shot worker alive. */
  const idleNow = () =>
    !pendingWork.size && !replayTasks.size && !restTasks?.hasPending(client.connectionGeneration());

  /** Wake the queue again on settlement, including when a release preceded its own reply. */
  const dispatch = (task: TaskRecord, wake: () => void): void => {
    const previous = retries.clear(task.taskId);
    /** Timers and settlement callbacks have no event handler to catch selector failures. */
    const resume = () => {
      try {
        wake();
      } catch (error) {
        rejectDispatch?.(error);
      }
    };
    /** Only transient executor failures count toward the next delay. */
    const executor: ParticipantTaskExecutor = async (context) => {
      try {
        return await options.executor(context);
      } catch (error) {
        if (
          !disposed &&
          !context.signal.aborted &&
          error instanceof ParticipantTaskExecutionError &&
          error.retryable
        )
          retries.failed(task.taskId, previous, resume);
        throw error;
      }
    };
    const work = processTask(
      client,
      executor,
      options.claimRefreshMs,
      cancellations,
      processing,
      task,
    );
    pendingWork.add(work);
    void work
      .catch((error: unknown) => console.error(error))
      .finally(() => {
        restTasks?.complete(task.taskId);
        pendingWork.delete(work);
        resume();
      });
  };

  /** Keep REST serial. WebSocket may start independent tasks in parallel. */
  const pump = (): void => {
    const generation = replayReadyGeneration;
    if (
      disposed ||
      generation === null ||
      generation !== client.connectionGeneration() ||
      !canDispatch()
    ) {
      idleWake?.();
      return;
    }
    if (restTasks) {
      if (pendingWork.size) return;
      const task = restTasks.take(generation, retries.blocked);
      if (task) dispatch(task, pump);
    } else {
      for (const [id, entry] of replayTasks) {
        if (
          (entry.generation !== null && entry.generation !== generation) ||
          processing.has(id) ||
          retries.blocked(id)
        )
          continue;
        replayTasks.delete(id);
        // A selector can reserve capacity, so consult it only at dispatch.
        if (cancellations.isCancelled(id)) continue;
        if (!canDispatch() || !options.shouldClaimTask(entry.task) || !canDispatch()) continue;
        dispatch(entry.task, pump);
      }
    }
    idleWake?.();
  };

  /** Owns one cancellable idle waiter for the current once-mode loop. */
  const waitForIdle = () => {
    /** Captures the idle promise's completion callback without retaining task-specific waiters. */
    let resolve = (): void => undefined;
    const promise = new Promise<void>((done) => {
      resolve = done;
    });
    /** Resolves only when neither an active claim nor queued work remains. */
    const wake = () => {
      if (idleNow() || client.isPaused() || client.isStopped()) {
        if (idleWake === wake) idleWake = null;
        resolve();
      }
    };
    idleWake = wake;
    wake();
    return {
      promise,
      cancel: () => {
        if (idleWake === wake) idleWake = null;
      },
    };
  };

  /** Merge lifecycle updates into the candidate owned by this task ID. */
  const subscribe = (): (() => void) =>
    client.onEvent((event) => {
      const cancelledTaskId = cancellations.observe(event);
      const generation = client.connectionGeneration();
      const claimable = taskFromClaimableEvent(event);
      const finished =
        event.type === sessionEventType.taskCompleted || event.type === sessionEventType.taskFailed;
      const state =
        restTasks || finished || event.type === sessionEventType.taskClaimed
          ? taskFromReplayStateEvent(event)
          : claimable;
      const terminal =
        cancelledTaskId ??
        (state && (finished || !isDispatchableClaimableTask(state)) ? state.taskId : null);
      if (terminal) {
        retries.clear(terminal);
        replayTasks.delete(terminal);
      }
      if (restTasks && recovery && state) {
        try {
          restTasks.observe(
            state,
            generation,
            claimable !== null,
            !terminal && options.shouldClaimTask(state),
          );
        } catch (error) {
          if (error instanceof ParticipantRestReplayError) recovery.fail(error);
          throw error;
        }
      } else if (!restTasks) {
        if (event.type === sessionEventType.taskClaimed && state) replayTasks.delete(state.taskId);
        if (claimable && !terminal) {
          const id = claimable.taskId;
          const retry = event.type !== sessionEventType.taskCreated;
          if (!retry && processing.has(id)) return;
          const carry =
            retry &&
            (replayTasks.get(id)?.generation === null ||
              (replayReadyGeneration === generation &&
                (processing.has(id) || retries.blocked(id))));
          replayTasks.set(id, { generation: carry ? null : generation, task: claimable });
        }
      }
      pump();
    });

  /** Discards only queued work owned by one superseded transport generation. */
  function discardReplayTasks(generation: number): void {
    restTasks?.discard(generation);
    for (const [taskId, task] of replayTasks)
      if (task.generation === generation) replayTasks.delete(taskId);
    idleWake?.();
  }

  /** Open each generation to dispatch only after its replay barrier. */
  const runLoop = async (): Promise<void> => {
    while (!client.isStopped()) {
      if (client.isPaused()) throw new Error(pausedTaskLoopMessage);
      const currentEpoch = ++replayEpoch;
      const generation = client.connectionGeneration();
      replayReadyGeneration = null;
      /** A marker can resolve just before a synchronous stop or replacement. */
      const stale = () =>
        currentEpoch !== replayEpoch ||
        generation !== client.connectionGeneration() ||
        client.isStopped() ||
        client.isPaused();
      /** A dropped connection takes the reconnect path, a superseded one does not. */
      const interruption = () => {
        if (stale()) return { kind: "replay-stale" } as const;
        if (client.isTransportClosed()) return { kind: "closed" } as const;
        return null;
      };
      const replayReady = client.waitForReplayComplete().then(
        async () => {
          try {
            const before = interruption();
            if (before) return before;
            if (recovery && restTasks) {
              restTasks.beginSnapshot(generation);
              try {
                const tasks = await recovery.load();
                const afterLoad = interruption();
                if (afterLoad) return afterLoad;
                for (const task of tasks) {
                  if (cancellations.isCancelled(task.taskId) || !isDispatchableClaimableTask(task))
                    continue;
                  const selected = options.shouldClaimTask(task);
                  const afterSelection = interruption();
                  if (afterSelection) return afterSelection;
                  if (selected) restTasks.seed(task, generation);
                }
              } catch (error) {
                if (error instanceof ParticipantRestReplayError) recovery.fail(error);
                if (isTransientRestReplayFailure(error))
                  return { kind: "replay-failed", error } as const;
                throw error;
              } finally {
                restTasks.endSnapshot(generation);
              }
            }
            await options.replayBarrier?.();
            return { kind: "replay-ready" } as const;
          } catch (error) {
            return { kind: "barrier-failed", error } as const;
          }
        },
        (error: unknown) => ({ kind: "replay-failed", error }) as const,
      );
      const closeReady = new Promise<{ readonly kind: "closed" }>((resolve, reject) => {
        rejectDispatch = reject;
        void client.waitForClose().then(() => resolve({ kind: "closed" }), reject);
      });
      const first = await Promise.race([replayReady, closeReady]);
      if (first.kind === "replay-stale") {
        discardReplayTasks(generation);
        continue;
      }
      if (first.kind === "barrier-failed") throw first.error;
      if (first.kind === "replay-failed") {
        replayEpoch += 1;
        discardReplayTasks(generation);
        if (client.isPaused()) throw first.error;
        await closeReady;
      } else if (first.kind === "replay-ready") {
        if (stale()) {
          discardReplayTasks(generation);
          continue;
        }
        replayReadyGeneration = generation;
        pump();
        if (options.once) {
          while (true) {
            const idle = waitForIdle();
            try {
              const settled = await Promise.race([
                idle.promise.then(() => ({ kind: "idle" }) as const),
                closeReady,
              ]);
              if (settled.kind !== "idle") break;
              if (client.isPaused()) throw new Error(pausedTaskLoopMessage);
              if (client.isStopped()) return;
              if (!idleNow()) continue;
              client.close();
              return;
            } finally {
              idle.cancel();
            }
          }
        }
        await closeReady;
        replayEpoch += 1;
        replayReadyGeneration = null;
        discardReplayTasks(generation);
      } else {
        replayEpoch += 1;
        replayReadyGeneration = null;
        discardReplayTasks(generation);
      }
      if (!client.isStopped()) {
        if (client.isPaused()) throw new Error(pausedTaskLoopMessage);
        await client.reconnectAfterClose();
      }
    }
  };

  return Effect.acquireUseRelease(
    Effect.sync(subscribe),
    () => Effect.tryPromise({ catch: (error) => error, try: runLoop }),
    (unsubscribe) =>
      Effect.sync(() => {
        disposed = true;
        retries.close();
        unsubscribe();
      }),
  );
}
