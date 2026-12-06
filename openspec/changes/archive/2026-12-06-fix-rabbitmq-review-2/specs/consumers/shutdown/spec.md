## MODIFIED Requirements

### Requirement: Every worker sees the stop at once

Each consumer worker SHALL be an `IHostedLifecycleService` whose `StoppingAsync` cancels the token of its deliveries in progress. A delivery whose handling is cancelled SHALL stay unacked, without a nack, for the broker to redeliver. A delivery that arrives after `StoppingAsync` SHALL not reach its handler and SHALL stay unacked for the broker to redeliver.

#### Scenario: A delivery in the error lane

- GIVEN a worker whose error lane waits on its token, WHEN the host calls `StoppingAsync`, THEN the delivery ends with no ack and no nack, and the channel stays open until `StopAsync`

#### Scenario: A delivery after the stop

- GIVEN a worker after `StoppingAsync`, WHEN a delivery arrives, THEN its handler does not run and the delivery has no ack and no nack

## ADDED Requirements

### Requirement: The stop drains the deliveries in progress

`StopAsync` SHALL close the channel only after the deliveries in progress settle, within the host's shutdown timeout. The stop SHALL not cancel the ack of a handled delivery, so work that finished is not delivered again.

#### Scenario: A handler that ignores its token

- GIVEN a handler that runs when the host stops, WHEN the handler finishes 500 ms after the stop began, THEN its delivery is acked, the queue is empty and the host's stop completes

#### Scenario: The timeout runs out with a delivery in progress

- GIVEN a handler that never finishes, WHEN the host's shutdown token is cancelled, THEN `StopAsync` returns and the warning `StopCanceled` is logged
