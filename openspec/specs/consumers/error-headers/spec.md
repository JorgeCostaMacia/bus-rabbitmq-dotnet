# consumers/error-headers Specification

## Purpose

Defines the failure headers that a parked or retried delivery carries, so an operator can filter and reinject it, and so no failure can close the connection to the broker.

## Requirements

### Requirement: The error message header is cut

The `jcm-error-message` header SHALL carry the exception message whole when it has 1024 characters or fewer, and otherwise its first 1024 characters followed by `…[truncated, N chars]`, where N is the whole length. The cut SHALL never split a surrogate pair. The body of a parked error SHALL keep the whole message.

#### Scenario: A short message

- GIVEN a handler that throws `InvalidOperationException("boom")`, WHEN the failure is parked, THEN `jcm-error-message` is `boom`

#### Scenario: A message larger than the AMQP frame

- GIVEN a handler that throws a message of 200000 characters and an empty retry ladder, WHEN the failure is parked, THEN `{queue}.error` holds the delivery, its `jcm-error-message` ends with `…[truncated, 200000 chars]`, and the `error.message` of its body has 200000 characters

#### Scenario: A cut inside a surrogate pair

- GIVEN a message of 1023 `x` characters, then the emoji `😀`, then 10 `y` characters, WHEN the failure is stamped, THEN `jcm-error-message` is the 1023 `x` characters followed by `…[truncated, 1035 chars]`

### Requirement: The error type header has no assembly details

The `jcm-error-type` header SHALL carry the `Type.ToString()` text of the exception type.

#### Scenario: A generic exception

- GIVEN a handler that throws `GenericFailure<int>`, WHEN the failure is stamped, THEN `jcm-error-type` is `typeof(GenericFailure<int>).ToString()` and does not contain `Version=`
