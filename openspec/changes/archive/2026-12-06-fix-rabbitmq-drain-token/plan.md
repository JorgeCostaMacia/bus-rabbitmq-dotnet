---
name: "fix-rabbitmq-drain-token"
description: "Lets the deliveries in progress finish when the host stops: their token is cancelled only when the host's shutdown timeout runs out."
created_at: "2026-12-06T20:51:00Z"
story: "none"

created_by:
  tool: "Claude Code"
  model:
    name: "Claude Opus"
    version: "5.5"
    reasoning_effort: "low"

implemented_by:
  tool: "Claude Code"
  model:
    name: "Claude Opus"
    version: "5.5"
    reasoning_effort: "low"
last_implementation_at: "2026-12-06T21:30:00Z"
---

# Let the deliveries in progress finish on the stop

## Goal

Since 9.0.0 the stop drains the deliveries in progress: `StopAsync` waits for them before it closes the channel. But `StoppingAsync` cancelled the same token that the handlers, the error lane and the fault lane receive. So a handler that observes its token gave up at the start of the stop, and its delivery was redelivered, although the drain had time to let it finish. The owner decided that the deliveries in progress finish their work, and that the stop cancels them only when the host's shutdown timeout runs out, as ASP.NET Core does with the requests in progress.

## Decisions

- Two token sources: `_stopping`, cancelled by `StoppingAsync`, stops the handling of new deliveries, the resurrection and the channel open; `_abortHandling`, cancelled by `StopAsync` only when its token is cancelled, goes to the handler, the error lane and the fault lane.
- `StopAsync` cancels `_abortHandling` in the branch where its token is cancelled, not through a registration on that token: a registration is disposed when `StopAsync` returns, and the wait that sees the cancellation first can return before the registration runs.
- A `fix`, so a patch release, 9.0.1: no public type changes, and the drain of 9.0.0 already promised that the work in progress finishes.

## Phases

### Phase 1: The handlers keep their token until the shutdown timeout

**Contracts**

No public type changes. The token of the handlers changes:

```text
StoppingAsync: new deliveries are not handled; the token of the deliveries in progress is not cancelled
StopAsync: waits for the deliveries in progress; when its token is cancelled, cancels their token, logs StopCanceled and returns
```

**Tests**

- `CommandWorkerTests`: the token of a handler and of the error lane is not cancelled after `StoppingAsync`, and is cancelled when the token of `StopAsync` is cancelled; the error lane that finishes within the timeout settles the delivery; the error and fault lanes that see the timeout run out leave the delivery unsettled.

- [x] Give the handler, the error lane and the fault lane a token that only the end of the shutdown timeout cancels.
- [x] Update the worker docs and the README.
- [x] Update the tests and add the new ones.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

Nothing: the change is implemented and archived.
