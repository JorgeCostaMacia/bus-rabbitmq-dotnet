---
name: "rabbit-retry-logs-and-exchanges"
description: "Logs a subscriber's retry as SubscriberFailed, and rejects at startup two message types mapped to one exchange."
created_at: "2026-12-09T18:30:20Z"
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
last_implementation_at: "2026-12-09T20:38:15Z"
---

# Retry logs and one exchange per message, for 11.0.0

## Goal

The review of the personal repositories found two points that only a major release can fix. A subscriber's retry logs `HandlerFailed` and its park logs `SubscriberFailed`, so a query by `SubscriberFailed` misses its retries. And two commands, or two events, mapped to the same exchange are accepted: every message is published with an empty routing key and each queue is bound with one, so each handler receives the messages of the other type and deserializes them as its own. After this change the retry logs match the Kafka transport, and the topology that the README describes, one exchange per message type, is enforced at startup.

## Decisions

- A retry logs at Warning the name of its lane: `HandlerFailed` for a command, `SubscriberFailed` for an event. The park of the same lane keeps its name at Error, so only the level tells a retry from a park, as the logging-dotnet skill says.
- The rule is checked in the producer registration, the only place that maps an exchange. The consumer registration only reads that map.
- The new exception names the exchange and both message types. The existing clash of a command and an event on one exchange keeps its own message.
- Breaking: a log value changes and a registration that was accepted now throws, so the release is 11.0.0. Both phases merge before the release pull request, so the release is one major.
- Out of scope: the logs of a parked delivery and of a broken error lane (already `ErrorHandlerFailed`), routing keys, Kafka (its own change), and the logging-dotnet skill, which names only `HandlerFailed`.

## Phases

### Phase 1: A subscriber's retry logs SubscriberFailed

**Contracts**

No public type changes. The logs change:

```text
// logs
retry of a command (republish or schedule): HandlerFailed (Warning), as before
retry of an event (republish or schedule): SubscriberFailed (Warning), was HandlerFailed

// internals
BusLogger.LogRetry(ILogger logger, string message, Exception exception, int retry)
BusLogger.LogRetry(ILogger logger, string message, Exception exception, int retry, DateTime scheduledAt)
```

**Tests**

- `CommandErrorHandlerTests`: a republish and a schedule log `HandlerFailed` at Warning.
- `EventErrorHandlerTests`: a republish and a schedule log `SubscriberFailed` at Warning and no `HandlerFailed`.

- [x] Give both `BusLogger.LogRetry` overloads a `message` parameter and log it at Warning; `CommandErrorHandler` passes `HandlerFailed` and `EventErrorHandler` passes `SubscriberFailed`.
- [x] Add the retry tests with the `RecordingLogger` of `Handle_ShutdownWhileScheduling_LeavesUnhandledSilently`, copying `Handle_ZeroInterval_RepublishesMandatoryWithTheArrivedBytes` and `Handle_PositiveInterval_SchedulesTheRetry` in `CommandErrorHandlerTests`, and `Handle_ZeroInterval_RepublishesNotMandatoryWithTheArrivedBytes` and `Handle_PositiveInterval_SchedulesTheRetryRetargetedToItsQueue` in `EventErrorHandlerTests`.
- [x] Run the build, the format check and the tests, and fix what fails.

### Phase 2: One exchange per message type

**Contracts**

```text
// public API, new failure
ProducerConfigurator AddCommand<TCommand>(string exchange)  // throws InvalidOperationException when exchange already has a message type
ProducerConfigurator AddEvent<TEvent>(string exchange)      // throws InvalidOperationException when exchange already has a message type

// message
'{exchange}' is already mapped to '{registered type}'; '{new type}' needs an exchange of its own.
```

**Tests**

- `BusContextTests`: two commands on one exchange throw, two events on one exchange throw, and the message names the exchange and both types. A command and an event on one exchange still throw the direct/fanout message: tighten `AddBusContext_ACommandAndAnEventSharingAnExchange_Throws` to assert `cannot share one`. The existing tests already cover the same type mapped twice and each message on its own exchange.

- [x] In `ProducerConfigurator`, add an exchange → message type map. The checks run in this order, before any map changes: the same type mapped twice keeps its "already mapped to an exchange" message; a command and an event on one exchange keep the direct/fanout message; only then a different type of the same kind on a taken exchange throws the new message. Add `<exception>` tags to `AddCommand` and `AddEvent`.
- [x] Add `OtherEvent` to `Support\TestMessages.cs`, with the constructor of `UnmappedCommand`, and the two tests in `BusContextTests`, copying `AddBusContext_ACommandAndAnEventSharingAnExchange_Throws` with `TestCommand` and `UnmappedCommand`, and `TestEvent` and `OtherEvent`.
- [x] In the package README, say that two message types cannot share an exchange and that startup throws when they do.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

All phases are done and the change is archived. After this pull request is merged, merge the release pull request.
