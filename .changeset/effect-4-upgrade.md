---
"@dungle-scrubs/tether-client": minor
---

The client now runs on Effect 4 (`effect@^4.2.1`) instead of Effect 3. Its
exported types are unchanged.

A call that rejects from inside the client's Effect runtime now rejects with the
underlying error instead of Effect 3's `FiberFailure` wrapper. This covers
`runParticipantRuntime`, `ParticipantRuntimeClient.runClaimableTasks` and
`ParticipantRuntimeClient.runTaskClaimFlow`. The error's class, `name`, `code`
and other fields are now the original error's, so `instanceof` and field checks
work on it directly. Before, `name` read `(FiberFailure) <name>` and the
original fields were not present. A claim-flow transport failure with no mapped
error is now Effect's `UnknownError`, with the original error in `cause`,
instead of `UnknownException`.
