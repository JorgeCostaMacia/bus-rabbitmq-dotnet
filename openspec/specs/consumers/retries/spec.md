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
