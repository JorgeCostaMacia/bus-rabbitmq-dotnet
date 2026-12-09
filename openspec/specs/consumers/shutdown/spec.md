# consumers/shutdown Specification

## Purpose

Defines how the consumer workers stop with the host, so every worker sees the stop at the same time and the host's stop never waits past its shutdown timeout.

## Requirements

### Requirement: Every worker sees the stop at once

Each consumer worker SHALL be an `IHostedLifecycleService` whose `StoppingAsync` stops the handling of new deliveries. A delivery that arrives after `StoppingAsync` SHALL not reach its handler and SHALL stay unacked for the broker to redeliver. `StoppingAsync` SHALL not cancel the token of the deliveries in progress: their handler, error lane and fault lane keep running to their verdict.

#### Scenario: A delivery in the error lane

- GIVEN a worker whose error lane waits on its token, WHEN the host calls `StoppingAsync` and `StopAsync`, THEN the token of the error lane is not cancelled and the delivery is not settled while the host's shutdown timeout runs

#### Scenario: A handler in progress

- GIVEN a handler that runs when the host calls `StoppingAsync` and `StopAsync`, WHEN the host's shutdown timeout has not run out, THEN the token of the handler is not cancelled

#### Scenario: A delivery after the stop

- GIVEN a worker after `StoppingAsync`, WHEN a delivery arrives, THEN its handler does not run and the delivery has no ack and no nack

### Requirement: The stop is bounded by the host's shutdown timeout

`StopAsync` SHALL wait for the deliveries in progress and for the channel to close only until its token is cancelled. Then it SHALL cancel the token of the deliveries in progress, log the warning `StopCanceled` with the description of the abandoned worker, and return, leaving the channel to the process exit. A delivery whose handling is cancelled SHALL stay unacked, without a nack, for the broker to redeliver.

#### Scenario: A channel that does not close in time

- GIVEN a channel whose close never completes, WHEN the host calls `StopAsync` with a token that is cancelled after 100 ms, THEN `StopAsync` returns, the warning `StopCanceled` is logged, and `WorkerStopped` is not logged

#### Scenario: The timeout runs out with a handler in progress

- GIVEN a handler that runs when the host stops, WHEN the host's shutdown token is cancelled, THEN `StopAsync` returns and the token of the handler is cancelled

#### Scenario: The timeout runs out in the error lane

- GIVEN an error lane that observes its token, WHEN `StopAsync` runs with a cancelled token, THEN the delivery has no ack and no nack, and nothing is produced

#### Scenario: The timeout runs out while the default handlers park

- GIVEN the default error or fault handler, WHEN `StopAsync` runs with a cancelled token while it parks the delivery, THEN the handler lets the cancellation out, the delivery has no ack and no nack, and nothing is produced

#### Scenario: The error lane finishes within the timeout

- GIVEN an error lane that runs when the stop begins, WHEN it finishes before the host's shutdown timeout, THEN its verdict settles the delivery on the open channel and the channel closes after it

### Requirement: The stop drains the deliveries in progress

`StopAsync` SHALL close the channel only after the deliveries in progress settle, within the host's shutdown timeout. The stop SHALL not cancel the ack of a handled delivery, so work that finished is not delivered again.

#### Scenario: A handler that ignores its token

- GIVEN a handler that runs when the host stops, WHEN the handler finishes 500 ms after the stop began, THEN its delivery is acked, the queue is empty and the host's stop completes

#### Scenario: The timeout runs out with a delivery in progress

- GIVEN a handler that never finishes, WHEN the host's shutdown token is cancelled, THEN `StopAsync` returns and the warning `StopCanceled` is logged
