# consumers/error-parking Specification

## Purpose

Defines what the consumer parks on the `.error` exchange when a handler fails, and which failures of the park leave the delivery for the broker to redeliver.

## Requirements

### Requirement: The parked message is the JSON that arrived

The `message` of a parked `CommandError` or `EventError` record SHALL be the JSON of the delivery as it arrived, with the fields that the consumer does not know. A delivery with no bytes SHALL be parked with the message serialized again.

#### Scenario: A field that the consumer does not know

- GIVEN a delivery `{"id":"1","extra":42}` whose handler fails for the last time, WHEN it is parked, THEN the `message` of the `.error` record is `{"id":"1","extra":42}`

### Requirement: A transient park failure redelivers

When the publish of a park fails with a client, I/O, timeout or disposed-object error, the delivery SHALL stay for the broker to redeliver, and SHALL not go to the fault lane.

#### Scenario: The publish times out

- GIVEN a handler that fails for the last time, WHEN the publish to `.error` throws a `TimeoutException`, THEN the delivery is not acked and not faulted
