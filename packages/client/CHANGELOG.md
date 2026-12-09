# @dungle-scrubs/tether-client

## 1.3.0

### Minor Changes

- 482d69c: The client now runs on Effect 4 (`effect@^4.2.1`) instead of Effect 3. Its
  exported types are unchanged.

  Effect 4 has no `FiberFailure` wrapper, so a client promise that used to reject
  with one now rejects with the underlying error or defect. Before, the rejection's
  `name` read `(FiberFailure) <name>`, `instanceof` checks on the original class
  failed and its own fields were absent; now the original error arrives as is.
  This reaches callers of:

  - `runParticipantRuntime` and `ParticipantRuntimeClient.runClaimableTasks`,
    when the task loop fails.
  - `ParticipantRuntimeClient.runTaskClaimFlow`, when a claim is rejected (a
    `ParticipantTaskClaimRejectedError` with its `taskId`, `participantId`,
    `sessionId` and `cause`) or when releasing or failing the task does not reach
    the server. That transport failure is now Effect's `UnknownError` with the
    original error in `cause`, instead of `UnknownException`.
  - The WebSocket command methods, such as `appendEvent`, when building the
    command throws. Send failures and typed command errors already rejected
    unwrapped and are unchanged.
  - `ParticipantRuntimeClient.reconnect` and `SessionEventStreamClient.reconnect`,
    and the automatic reconnect after an unexpected close, when a callback such as
    `onError` throws during the reconnect loop.

  Transport failures the claim flow recovers from still resolve it and log the
  same debug events: `task.setup_failed_before_executor`,
  `task.claim_refresh_failed` and `task.completion_transport_failed`. The `error`
  field in those events now reads `An error occurred in Effect.tryPromise` instead
  of `An unknown error occurred in Effect.tryPromise`.

- 31e98bf: Close four gaps in the REST participant clients:

  - `RestParticipantControlClient.invalidate` now clears the current context when
    the snapshot names the same generation (acquisition id and control epoch),
    including a snapshot taken before a renewal. Previously it returned `true`
    and left the renewed context in place.
  - New `requestTimeoutMs` option (default 10,000 ms, clamped to 100..60,000 ms)
    bounds each acquire, renew and release request, including the response body.
    A timeout fails as `TRANSPORT`, so acquisitions retry, renewals recover and
    releases count as uncertain, as for any other transport failure.
  - New `onRenewalFailure` and `onControlLost` callbacks report each failed
    background renewal and each context the client clears other than by
    `release()` or `stop()`. A throwing callback is traced and ignored.
  - `RestParticipantTaskClient.createTask` sends an optional `schedule` identity.

- a651add: A task conflict carries its reason, and tasks can be cancelled:

  - A `CLAIM_CONFLICT` from `RestParticipantTaskClient` now carries
    `conflictReason`: `CONTROL_CONFLICT` or `CONTROL_EPOCH_STALE` when the server
    refused the caller's control lease, a task-identity reason when it refused a
    create, and `null` when the 409 body names no known code or cannot be read
    within 4096 bytes and two seconds. The `code` is unchanged, and a 409 still
    settles promptly.
  - New `isControlConflict(error)` is true exactly for the control-lease reasons,
    so a caller knows to take control again. A false result does not prove the
    task's state refused the call: treat a `null` reason as unknown.
  - New `RestParticipantTaskClient.cancelTask(sessionId, taskId, { controlEpoch,
reason })` cancels a task that is not yet terminal and resolves with the
    cancelled record.

## 1.2.1

### Patch Changes

- Updated dependencies [2c8576d]
  - @dungle-scrubs/tether-protocol@0.5.0

## 1.2.0

### Minor Changes

- 3e9c483: Add `since` and `exclude` to the session event-list query. `listEvents` accepts an
  optional `since` ISO 8601 instant with an explicit offset or `Z` and an optional
  `exclude` list of event types, and sends them as the `since` and `exclude` query
  parameters of `GET /sessions/{id}/events`. The service starts the page at the
  first event created at or after `since` and leaves the listed event types out of
  the page, so a read-only panel can load a recent window without paging through
  every heartbeat.
- 3e9c483: Add `listParticipants` to the REST client and `participantListResponseSchema` to
  the protocol. `listParticipants(sessionId)` reads `GET /sessions/{id}/participants`
  and validates each participant record, so a read-only panel can show presence
  without hand-writing the request.
- 06bf32e: Add optional REST history replay for participant runtimes that exceed the WebSocket replay window. Discover a finite witnessed head, adapt history pages to byte limits, and keep cursors behind successful handlers. Bound streamed reads and retained task state, execute recovered tasks serially through the existing claim flow, and retry transient failures through the existing reconnect backoff.

  `RestParticipantTaskError.code` includes `RESOURCE_LIMIT`; that failure variant requires `details.resourceLimit` containing `{ resource, limit, observed }`. Errors retain enumerable own `code` and `details` fields for JSON serialization and object spread. Recovery read policy remains internal rather than an exported client option.

  In default WebSocket mode, `runClaimableTasks({ once: true })` now rejects if terminal pause wins before task settlement completes. REST once mode rejects under the same condition.

- 1163dae: Expose bounded, payload-free rejected task contract diagnostics and truncation counts in participant read records and REST control responses, and retain them in the REST control client context. Preserve absent diagnostics from older servers and keep derived diagnostics out of durable participant events.
- ff9906f: Add fine-grained task authorization: separate task.create and task.claim actions with kind allowlists and optional explicit assignee, parent linkage as lineage only, typed claim denials distinct from race rejection. Default off with no policy rows; strict when rows exist.

### Patch Changes

- 8e090b8: Deduplicate the browser operator session wire shape and share transport helpers.

  - `browserOperatorSessionSchema` no longer carries a top-level `sessionIds`
    copy of `scope.sessionIds`; the `/operator/browser-session` response emits
    the list once, under `scope`.
  - `BrowserOperatorClient` throws the new `BrowserOperatorConfigurationError`
    for local precondition failures (missing CSRF token, invalid service URL)
    instead of a fake `BrowserOperatorHttpError` with status 0.
  - Browser session stream pause reasons stay in the protocol-owned recovery
    taxonomy, falling back to `server_stream_error` for unknown server reasons.
  - New shared protocol exports: `buildSessionStreamUrl`,
    `serialDeliveryFailureReason`, `utf8ByteLength`, `exactHttpOriginSchema`,
    `participantRecordSchema`, `defaultReconnectDelayPolicy`,
    `boundedReconnectDelayMs`; client and browser packages delegate to them.
  - `taskResultSchema` output is now a loose object with a typed optional
    `targetManifest` instead of `Record<string, unknown>`.

- Updated dependencies [8e090b8]
- Updated dependencies [3e9c483]
- Updated dependencies [1163dae]
- Updated dependencies [ff9906f]
  - @dungle-scrubs/tether-protocol@0.4.0

## 1.0.1

### Patch Changes

- Updated dependencies [0c6025d]
  - @dungle-scrubs/tether-protocol@0.3.0

## 1.0.0

### Major Changes

- 7764abb: Bound participant and observer event delivery by both a 2,000-item count and a
  16 MiB retained raw-frame byte high-water mark, pass an `AbortSignal` to event
  handlers, and hold replay until a timed-out handler settles. Give the observer
  finite delivery-recovery attempts with an inspectable paused state and bound
  both error backlogs to 32 entries with a dropped-error count.

  Claim-owned task mutations now require the current Claim ID: `completeTask`,
  `failTask`, and `refreshTaskClaim` take the server-issued `claimId` from the
  claimed record, and the claim flow declines a claim whose deadline is missing
  or is not an RFC 3339 timestamp with an offset.

### Minor Changes

- e15e555: Add protocol-owned scalability diagnostics, reserved recovery taxonomy, and
  safe replay-window metadata. Participant and observer clients now preserve
  typed recovery details, and client bridges re-export the passive stream
  transport for external event consumers.
- 1611a14: Add protocol-owned REST participant acquisition, renewal, and release
  contracts. Publish the reusable REST participant control lifecycle client and
  compose it into bridge cancellation and approval. Bridge participant identity
  moves from per-operation inputs into task-client control configuration.

  The migration release retains explicit compatibility for one full published
  interval. Compatibility is removed in the immediately following breaking
  release.

- 21d51cf: Deliver participant and observer events serially with handled-only cursor advancement, bounded participant recovery, serialized durable cursor retries, subscriber-first runtime hooks, and awaitable graceful shutdown.

  Protocol error envelopes now preserve safe machine-readable replay reasons. Participant diagnostics add received, handled, and persisted cursors while retaining `lastObservedSeq` through the 0.2.x line as a deprecated alias of the corrected handled cursor.

  Durable cursor stores must persist sequence values with atomic maximum semantics so a timed-out earlier write cannot regress a later acknowledged cursor.

### Patch Changes

- Updated dependencies [bab400b]
- Updated dependencies [e15e555]
- Updated dependencies [1611a14]
- Updated dependencies [5905f76]
- Updated dependencies [08d7f1c]
- Updated dependencies [21d51cf]
- Updated dependencies [c682b66]
  - @dungle-scrubs/tether-protocol@0.2.0
