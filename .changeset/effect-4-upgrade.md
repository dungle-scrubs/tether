---
"@dungle-scrubs/tether-client": minor
---

The client now runs on Effect 4 (`effect@^4.2.1`) instead of Effect 3. Its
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
