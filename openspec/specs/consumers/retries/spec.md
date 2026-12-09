# consumers/retries Specification

## Purpose

Defines what a retry of a failed delivery re-produces, immediately or through the Quartz retry scheduler, so a retry carries the same message that arrived and fails the same way that a send fails.

## Requirements

### Requirement: A retry re-produces the bytes that arrived

An immediate retry and a scheduled retry SHALL re-produce the body bytes of the delivery that failed, not the message serialized again.

#### Scenario: A field that the consumer does not know

- GIVEN a delivery with the body `{"name":"pepe","addedByANewerProducer":42}` and a handler that fails with the retry ladder `00:00`, WHEN the retry is re-published, THEN its body is `{"name":"pepe","addedByANewerProducer":42}`

### Requirement: A command retry is mandatory and an event retry is not

A retry of a command SHALL be produced with `mandatory`, and a retry of an event without it, immediately and through the retry scheduler. `IRetryScheduler.Schedule` SHALL take the flag as its `mandatory` parameter.

#### Scenario: An immediate command retry

- GIVEN a command handler that fails with the retry ladder `00:00`, WHEN the retry is re-published, THEN it is produced with `mandatory`

#### Scenario: A scheduled event retry

- GIVEN an event subscriber that fails with the retry ladder `00:05:00`, WHEN the retry is scheduled, THEN `IRetryScheduler.Schedule` receives `mandatory: false`

### Requirement: The Quartz retry job keeps the mandatory flag

The Quartz retry scheduler SHALL store the flag in the job data under the key `mandatory` as `true` or `false`, and the retry job SHALL produce with it. A job without the key SHALL be produced without `mandatory`.

#### Scenario: A stored command retry

- GIVEN `Schedule(..., mandatory: true, ...)`, WHEN the job is stored, THEN its job data holds `mandatory` = `true`

#### Scenario: A job parked by an older version

- GIVEN a retry job whose data has no `mandatory` key, WHEN it fires, THEN it produces without `mandatory`

### Requirement: A Quartz retry is produced once per schedule

Only its own trigger SHALL produce a scheduled retry again: a misfired trigger SHALL fire once at once with its existing count, and Quartz SHALL not retry a failed run. After the produce, the job SHALL be deleted even when the run is cancelled. When the delete fails, the run SHALL fail and unschedule all the triggers of the job.

#### Scenario: The delete fails after the produce

- GIVEN a retry job whose produce succeeds, WHEN the delete of the job fails, THEN the run fails with `UnscheduleAllTriggers` set

#### Scenario: The run is cancelled after the produce

- GIVEN a retry job whose produce succeeds, WHEN the run's token is cancelled, THEN the job is still deleted

### Requirement: A Quartz retry produce is bounded

The produce of a scheduled retry SHALL be cancelled after 30 seconds, so a broker that blocks publishes cannot hold a scheduler thread.

#### Scenario: A blocked broker

- GIVEN a retry job, WHEN its produce runs, THEN the token that the produce receives is cancelled after 30 seconds

### Requirement: The Quartz retry needs Quartz

The host SHALL fail to start when `AddRetryContext` is registered without a Quartz scheduler factory, with an `InvalidOperationException` whose message names `AddQuartz`.

#### Scenario: A service without Quartz

- GIVEN a service that calls `AddRetryContext` and not `AddQuartz`, WHEN the host starts, THEN it throws an `InvalidOperationException` whose message contains `AddQuartz`

### Requirement: A retry logs the failure under the name of its lane
When the error lane republishes or schedules a delivery for a retry, the bus SHALL log the failure at Warning as `HandlerFailed` for a command and as `SubscriberFailed` for an event: the same names that a parked delivery of that lane logs at Error.

#### Scenario: A command republished at once
- GIVEN a command whose handler throws and a retry ladder whose first rung is 0 seconds, WHEN the delivery fails, THEN the bus logs `HandlerFailed` at Warning and republishes the command

#### Scenario: An event republished at once
- GIVEN an event whose subscriber throws and a retry ladder whose first rung is 0 seconds, WHEN the delivery fails, THEN the bus logs `SubscriberFailed` at Warning, does not log `HandlerFailed`, and republishes the event

#### Scenario: An event scheduled for later
- GIVEN an event whose subscriber throws and a retry ladder whose first rung is 5 minutes, WHEN the delivery fails, THEN the bus logs `SubscriberFailed` at Warning, does not log `HandlerFailed`, and schedules the retry
