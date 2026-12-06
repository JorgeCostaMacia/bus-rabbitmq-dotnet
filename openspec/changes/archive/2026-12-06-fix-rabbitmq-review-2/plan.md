---
name: "fix-rabbitmq-review-2"
description: "Fixes the defects of the second review: a stop that loses finished work, retries that run twice, a health check blind to a failed open and to a blocked broker, a producer that does not re-declare its exchange, and registrations that hide mistakes."
created_at: "2026-12-06T14:00:00Z"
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
last_implementation_at: "2026-12-06T20:00:00Z"
---

# Fix the defects of the second RabbitMQ review

## Goal

A second full review of the transport after 8.0.0 found defects in the stop, the Quartz retry, the connection and the registration. The stop closed the channel under a handler that was about to ack, so finished work was delivered again. A Quartz retry could run twice: a misfire or a failed delete fired it again. The health check reported Healthy after a failed first open and while the broker blocked the connection. A deleted exchange closed every new producer channel. A duplicate registration was silently accepted, and `IBus` was scoped. The owner decided each point and approved a major release, 9.0.0.

## Decisions

- The stop follows bus-kafka-dotnet: new deliveries after `StoppingAsync` are left unacked, the deliveries in progress are awaited within the host's shutdown timeout, and the ack is never cancelled.
- The Quartz trigger misfires with `NowWithExistingCount` and has no retry policy; the job also has `[RetryPolicy(0)]`, so a job parked by 8.x is not retried by Quartz either. The delete runs with no token. When it fails, the run unschedules all its triggers, so the retry is not produced again.
- The produce of a Quartz retry times out after 30 seconds. The health check is Degraded while the broker blocks the connection.
- A concurrency limiter on the producer was discarded: the client's throttling limiter caps the confirmations in flight per channel and rejects past the cap, it does not wait. The callers' own concurrency is the bound, and the docs now say so.
- `IBus` is a singleton. A duplicate handler, a queue with two handlers and a command with two handlers throw; an event keeps many subscribers, each on its own queue.
- The `.error` record parks the JSON that arrived, as the retries already re-produce it.
- A `TimeoutException` or an `ObjectDisposedException` on a park is transient: the delivery redelivers instead of going to the fault lane.
- Breaking, so a major release: duplicate registrations throw, `IBus` is a singleton, the `message` of the `.error` record changes, and the health check reports Degraded or the failure status where it reported Healthy.
- Also in the same pull request, with no change of behavior: the dead CA1724 suppression is removed, the Dependabot ignores are aligned, and the READMEs name the job name limits of the Quartz stores (SQL Server 150, MySQL 200).

## Phases

### Phase 1: The fixes of the second review, in one major release

**Contracts**

No public type changes. The changes are in the registration, the logs, the health check and the parked record:

```text
// registration
IBus: singleton
AddCommandHandler / AddEventSubscriber: InvalidOperationException on a duplicate handler, a reused queue or a second command handler
AddRetryContext: InvalidOperationException at host start without AddQuartz

// logs
ConnectionBlocked (Warning, Reason), ConnectionUnblocked (Information)

// health
Healthy | Degraded (blocked, data: reason) | failure status ("The RabbitMQ connection is down.")

// .error record
message: the JSON that arrived
```

**Tests**

- `StopDrainTests` (integration): a handler that finishes after the stop began is acked.
- `CommandWorkerTests`: the drain, the ack token, a delivery after the stop, the grace period that runs out, a foreign delivery relayed to `.fault`.
- `ConsumerChannelTests`: a broker cancel and a shutdown each signal once.
- `ConnectionTests`, `BusHealthCheckTests`, `RabbitLoggerTests`: the failed first open, the block and the unblock.
- `ProducerTests`: the declare on a mapped exchange, again after a dead channel, and none when unmapped.
- `BusContextTests`: the singleton and the duplicate registrations.
- `CommandErrorHandlerTests`, `EventErrorHandlerTests`: the arrived JSON and the transient failures.
- `RetryJobTests`, `RetrySchedulerTests`, `RetryContextTests`: the retry policy, the 30-second token, the delete, the misfire and the startup check.

- [x] Drain the deliveries in progress on the stop, with an ack that the stop does not cancel.
- [x] Make the Quartz retry run once: misfire, no retry policy, the delete with no token and the unschedule on failure.
- [x] Report a failed first open and a blocked connection in the health check, and log the block.
- [x] Re-declare a mapped exchange on a new producer channel.
- [x] Register `IBus` as a singleton and throw on duplicate registrations.
- [x] Park the arrived JSON and treat timeouts and disposed producers as transient.
- [x] Check for Quartz at host start, and bound the retry produce at 30 seconds.
- [x] Update the fakes, add the tests, and update the READMEs.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

Nothing: the change is implemented and archived.
