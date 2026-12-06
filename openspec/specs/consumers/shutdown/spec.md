# consumers/shutdown Specification

## Purpose

Defines how the consumer workers stop with the host, so every worker sees the stop at the same time and the host's stop never waits past its shutdown timeout.

## Requirements

### Requirement: Every worker sees the stop at once

Each consumer worker SHALL be an `IHostedLifecycleService` whose `StoppingAsync` cancels the token of its deliveries in progress. A delivery whose handling is cancelled SHALL stay unacked, without a nack, for the broker to redeliver.

#### Scenario: A delivery in the error lane

- GIVEN a worker whose error lane waits on its token, WHEN the host calls `StoppingAsync`, THEN the delivery ends with no ack and no nack, and the channel stays open until `StopAsync`

### Requirement: The stop is bounded by the host's shutdown timeout

`StopAsync` SHALL wait for the channel to close only until its token is cancelled. Then it SHALL log the warning `StopCanceled` with the description of the abandoned worker and return, leaving the channel to the process exit.

#### Scenario: A channel that does not close in time

- GIVEN a channel whose close never completes, WHEN the host calls `StopAsync` with a token that is cancelled after 100 ms, THEN `StopAsync` returns, the warning `StopCanceled` is logged, and `WorkerStopped` is not logged
