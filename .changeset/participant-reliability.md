---
"@dungle-scrubs/tether-client": minor
"@dungle-scrubs/tether-protocol": minor
---

Participant workers now wait for accepted tasks before exiting in one-shot
mode. An interrupted task, a failed command or an expired local lease can
reject the run. Check the task state before retrying a command whose outcome
is unknown. A confirmed loss of ownership stops the task without an error.

Continuous workers report command failures through `onError`. Repeated
retryable failures back off while other tasks can run. Shutdown reports
`executor` and `cleanup` as additional pending phases. Update exhaustive
checks of `ParticipantRuntimeShutdownPhase` to handle both.

Serial event delivery can wait for a previous queue to settle before
invoking handlers on a replacement connection. Cursor persistence now
keeps newer progress across retries and graceful shutdown.
