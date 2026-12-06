---
name: "fix-rabbitmq-review"
description: "Fixes the defects that a review proved against a real broker: lost commands, a failure that closes the connection, type headers with assembly details, retries that drop unknown fields and a stop that is not bounded."
created_at: "2026-12-06T11:33:00Z"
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
last_implementation_at: "2026-12-06T18:00:00Z"
---

# Fix the defects of the RabbitMQ review

## Goal

A review of the transport, with each finding proved on RabbitMQ 4.0 in a container, found five defects. A command that no queue receives is confirmed and lost. A failure message larger than the AMQP frame closes the whole connection and wedges the consumer. The type headers of a generic type carry the assembly versions. A retry serializes the message again and drops the fields that the consumer does not know. The workers stop one after the other, and a stop can wait past the host's shutdown timeout. The owner approved the seven points of the review for a major release, 8.0.0.

## Decisions

- Commands are sent `mandatory`, events are not: a command has exactly one consumer, and an event may have no subscriber yet. The alternative, `mandatory` for both, would make a publish fail on a new event.
- `jcm-error-message` is cut at 1024 characters, which is at most 4 KiB in UTF-8, far below the 128 KiB frame. The parked body keeps the whole message, so nothing is lost.
- The type headers use `Type.ToString()`. `Type.AssemblyQualifiedName` was discarded: it adds the assembly details to the type itself. For a non-generic type the text is the same as before.
- A retry re-produces `ReadOnlyMemory<byte>` copied from the delivery. The error context keeps the bytes internally, so the public API of the contexts does not change. A context built with no bytes, in a test, still serializes the message.
- The Quartz job stores the flag as the text `true` or `false`, because the job data is stored as strings. A job without the key, parked by 7.x, is produced without `mandatory`, as 7.x did.
- The worker stop follows bus-kafka-dotnet: `StoppingAsync` cancels, and `StopAsync` waits with its token and abandons the channel when the token is cancelled.
- Breaking, so a major release: `IRetryScheduler.Schedule` gains a parameter, a `Send` that no queue receives now throws, and the values of `jcm-error-message` and of the type headers of generic types change.
- Out of scope: the one-second delay before a nack, the body in the log context, classic durable queues and `DDD.DomainEvent` as a marker. The owner keeps them. Also in the same pull request, with no change of behavior: JorgeCostaMacia.Bus 5.1.0 and JorgeCostaMacia.DDD.DomainEvent 12.0.0, and the build files, `SECURITY.md` and README sentences aligned with the other libraries.

## Phases

### Phase 1: The five fixes, in one major release

The fixes share the producer and the error lane, and a release with only some of them would still lose commands or close connections.

**Contracts**

```csharp
// JorgeCostaMacia.Bus.RabbitMQ.Domain
public interface IRetryScheduler
{
    Task Schedule(
        string exchange,
        string queue,
        bool mandatory,
        ReadOnlyMemory<byte> body,
        IReadOnlyDictionary<string, string> headers,
        DateTime scheduledAt,
        CancellationToken cancellationToken);
}
```

```text
// hosted services: every consumer worker is an IHostedLifecycleService

// Quartz job data of a retry
mandatory: "true" | "false"

// headers
jcm-message-type, jcm-error-type: Type.ToString()
jcm-error-message: at most 1024 characters, then …[truncated, N chars]

// log description
WorkerAbandoned: The stop grace period expired; the channel is left to the process exit, and the broker redelivers its unacked deliveries.
```

**Tests**

- `UnroutableSendTests` (integration): a send that no queue receives throws.
- `ErrorParkingTests` (integration): a 200000-character failure parks with a cut header and the whole body.
- `TransportHeadersTests`: the cut at its boundaries, the surrogate pair and the generic type name.
- `BusTests`: commands mandatory, events not, alone and in a batch; the generic message type.
- `CommandErrorHandlerTests`, `EventErrorHandlerTests`: the arrived bytes and the flag, immediate and scheduled.
- `CommandWorkerTests`: the arrived bytes reach the error lane, `StoppingAsync` cancels, `StopAsync` abandons on timeout.
- `RetrySchedulerTests`, `RetryJobTests`: the flag stored, read, and absent in an old job.

- [x] Send commands `mandatory` and publish events without it, through `IProducer.Produce`.
- [x] Cut `jcm-error-message` and write the type headers with `Type.ToString()`.
- [x] Keep the arrived bytes in the error contexts and re-produce them in both retry lanes, with the flag, through `IRetryScheduler` and the Quartz job.
- [x] Make the consumer worker an `IHostedLifecycleService` and bound `StopAsync` by its token.
- [x] Update the fakes, add the tests, and update the package READMEs.
- [x] Run the build, the format check and the tests, and fix what fails.

## Next step

Nothing: the change is implemented and archived.
