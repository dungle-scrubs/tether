/**
 * Owns serialized, monotonic participant cursor persistence.
 *
 * The Module coalesces handled progress behind one write loop and advances its
 * acknowledged state only after the durable store confirms a write. It does
 * not own event delivery, sockets, reconnects, or shutdown policy.
 */

/** Durable write surface required by the participant cursor writer. */
export interface ParticipantCursorWriterStore {
  /**
   * Atomically retains the maximum stored sequence. Implementations must not
   * let an earlier timed-out call overwrite a later acknowledged sequence.
   */
  readonly write: (seq: number) => void | Promise<void>;
}

/** Construction policy for one participant cursor writer. */
export interface ParticipantCursorWriterOptions {
  readonly acknowledgedSeq: number;
  readonly onError: (error: Error) => void;
  readonly retryAttempts: number;
  readonly retryBaseDelayMs: number;
  readonly retryMaxDelayMs: number;
  readonly store?: ParticipantCursorWriterStore;
  readonly writeTimeoutMs: number;
}

/** Typed terminal error emitted after one bounded cursor write cycle exhausts. */
export class ParticipantRuntimeCursorPersistError extends Error {
  /** Number of write attempts made in the exhausted cycle. */
  readonly attempts: number;
  /** Safe category for the final failed attempt. */
  readonly reason: "write_failed" | "write_timeout";
  /** Highest cursor sequence targeted by the final failed attempt. */
  readonly targetSeq: number;
  /** Per-attempt write deadline. */
  readonly writeTimeoutMs: number;

  constructor(input: {
    readonly attempts: number;
    readonly cause?: unknown;
    readonly reason: "write_failed" | "write_timeout";
    readonly targetSeq: number;
    readonly writeTimeoutMs: number;
  }) {
    super(
      "Participant cursor persistence retry cycle exhausted",
      input.cause === undefined ? undefined : { cause: input.cause },
    );
    this.attempts = input.attempts;
    this.name = "ParticipantRuntimeCursorPersistError";
    this.reason = input.reason;
    this.targetSeq = input.targetSeq;
    this.writeTimeoutMs = input.writeTimeoutMs;
  }
}

/** Readonly acknowledgement and retry state for participant diagnostics. */
export interface ParticipantCursorWriterDebugInfo {
  readonly acknowledgedSeq: number;
  readonly failureCount: number;
  readonly inFlightSeq: number | null;
  readonly pendingSeq: number | null;
}

/** Result of one coalesced cursor flush cycle. */
export type ParticipantCursorFlushOutcome =
  | { readonly seq: number; readonly status: "acknowledged" }
  | { readonly status: "no-store" | "expired" }
  | {
      readonly error: ParticipantRuntimeCursorPersistError;
      readonly pendingSeq: number;
      readonly status: "pending";
    };

type CursorWriteAttemptOutcome =
  | { readonly status: "acknowledged" }
  | {
      readonly cause?: unknown;
      readonly reason: "write_failed" | "write_timeout";
      readonly status: "failed";
    };

/** Only a newer request can restart an exhausted budget. */
function needsAnotherCycle(seq: number | null, outcome: ParticipantCursorFlushOutcome): boolean {
  if (seq === null) return false;
  if (outcome.status === "acknowledged") return seq > outcome.seq;
  return outcome.status === "pending" && seq > outcome.error.targetSeq;
}

/** Serializes and coalesces cursor writes for one participant runtime. */
export class ParticipantCursorWriter {
  private acknowledgedSeq: number;
  private cyclePromise: Promise<ParticipantCursorFlushOutcome> | null = null;
  private requestedSeq: number | null = null;
  private failureCount = 0;
  private expired = false;
  private interruptWait: (() => void) | null = null;
  private inFlightSeq: number | null = null;
  private pendingSeq: number | null = null;

  constructor(private readonly options: ParticipantCursorWriterOptions) {
    this.acknowledgedSeq = options.acknowledgedSeq;
  }

  /** Returns acknowledged, pending, in-flight, and failure state. */
  debugInfo(): ParticipantCursorWriterDebugInfo {
    return {
      acknowledgedSeq: this.acknowledgedSeq,
      failureCount: this.failureCount,
      inFlightSeq: this.inFlightSeq,
      pendingSeq: this.pendingSeq,
    };
  }

  /** Joins or starts one serialized write cycle for the pending high-water mark. */
  flush(): Promise<ParticipantCursorFlushOutcome> {
    if (!this.options.store) {
      return Promise.resolve({ status: "no-store" });
    }
    if (this.cyclePromise) {
      this.requestedSeq = this.pendingSeq;
      return this.cyclePromise;
    }
    // Register before calling user code. Even a synchronous stop inside write()
    // must see this cycle, and the first write still starts before flush returns.
    let start!: (result: Promise<ParticipantCursorFlushOutcome>) => void;
    const cycle = new Promise<ParticipantCursorFlushOutcome>((resolve) => {
      start = resolve;
    });
    this.cyclePromise = cycle;
    start(this.drainRequests(this.options.store));
    return cycle;
  }

  /** Save the safe prefix even if a later handler consumes the shutdown deadline. */
  async flushFinal(progressSettled: Promise<void>): Promise<ParticipantCursorFlushOutcome> {
    // Shutdown takes over any queued request under its own final budget.
    this.requestedSeq = null;
    await this.cyclePromise;
    const [outcome] = await Promise.all([this.flush(), progressSettled]);
    // A handler can finish after the last attempt. Only new progress gets another cycle.
    if (needsAnotherCycle(this.pendingSeq, outcome)) return this.flush();
    return outcome;
  }

  /** Release our timers when shutdown expires. The store may still finish a write. */
  expire(): void {
    this.expired = true;
    this.interruptWait?.();
  }

  /** Raises the pending cursor without ever regressing acknowledged state. */
  update(seq: number): void {
    if (!this.options.store || seq <= this.acknowledgedSeq) {
      return;
    }
    this.pendingSeq = Math.max(this.pendingSeq ?? seq, seq);
  }

  /** Consume coalesced progress and release ownership in the same turn as the last check. */
  private async drainRequests(
    store: ParticipantCursorWriterStore,
  ): Promise<ParticipantCursorFlushOutcome> {
    let attempt = 0;
    try {
      while (this.pendingSeq !== null) {
        if (this.expired) return { status: "expired" };
        const targetSeq = this.pendingSeq;
        this.requestedSeq = null;
        this.inFlightSeq = targetSeq;
        const outcome = await this.runWriteAttempt(store, targetSeq);
        this.inFlightSeq = null;
        if (this.expired) return { status: "expired" };
        if (outcome.status === "acknowledged") {
          this.acknowledgedSeq = targetSeq;
          if (this.pendingSeq === targetSeq) this.pendingSeq = null;
          attempt = 0;
          continue;
        }
        this.failureCount += 1;
        attempt += 1;
        if (attempt >= this.options.retryAttempts) {
          const error = new ParticipantRuntimeCursorPersistError({
            attempts: attempt,
            ...(outcome.cause === undefined ? {} : { cause: outcome.cause }),
            reason: outcome.reason,
            targetSeq,
            writeTimeoutMs: this.options.writeTimeoutMs,
          });
          this.options.onError(error);
          // A flush requested during the last attempt must not be lost.
          if (this.requestedSeq === null || this.requestedSeq <= targetSeq) {
            return { error, pendingSeq: this.pendingSeq, status: "pending" };
          }
          attempt = 0;
          continue;
        }
        await this.waitForDelay(
          Math.min(
            this.options.retryMaxDelayMs,
            this.options.retryBaseDelayMs * 2 ** (attempt - 1),
          ),
        );
      }
      return { seq: this.acknowledgedSeq, status: "acknowledged" };
    } finally {
      this.cyclePromise = null;
    }
  }

  /** Retry backoff shares the shutdown deadline with the write itself. */
  private async waitForDelay(delayMs: number): Promise<void> {
    await new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, delayMs);
      this.interruptWait = () => {
        clearTimeout(timer);
        resolve();
      };
    });
    this.interruptWait = null;
  }

  /** Applies one write deadline without letting a late result change writer acknowledgement. */
  private async runWriteAttempt(
    store: ParticipantCursorWriterStore,
    targetSeq: number,
  ): Promise<CursorWriteAttemptOutcome> {
    let write: void | Promise<void>;
    try {
      write = store.write(targetSeq);
    } catch (cause) {
      return { cause, reason: "write_failed", status: "failed" };
    }
    let timeoutHandle!: ReturnType<typeof setTimeout>;
    const timeout = new Promise<CursorWriteAttemptOutcome>((resolve) => {
      this.interruptWait = () => resolve({ reason: "write_timeout", status: "failed" });
      timeoutHandle = setTimeout(this.interruptWait, this.options.writeTimeoutMs);
    });
    const result = Promise.resolve(write).then<
      CursorWriteAttemptOutcome,
      CursorWriteAttemptOutcome
    >(
      () => ({ status: "acknowledged" }),
      (cause: unknown) => ({ cause, reason: "write_failed", status: "failed" }),
    );
    const outcome = await Promise.race([result, timeout]);
    this.interruptWait = null;
    clearTimeout(timeoutHandle);
    return outcome;
  }
}
