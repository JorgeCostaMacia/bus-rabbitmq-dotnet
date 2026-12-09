## ADDED Requirements

### Requirement: A retry logs the failure under the name of its lane
When the error lane republishes or schedules a delivery for a retry, the bus SHALL log the failure at Warning as `HandlerFailed` for a command and as `SubscriberFailed` for an event: the same names that a parked delivery of that lane logs at Error.

#### Scenario: A command republished at once
- GIVEN a command whose handler throws and a retry ladder whose first rung is 0 seconds, WHEN the delivery fails, THEN the bus logs `HandlerFailed` at Warning and republishes the command

#### Scenario: An event republished at once
- GIVEN an event whose subscriber throws and a retry ladder whose first rung is 0 seconds, WHEN the delivery fails, THEN the bus logs `SubscriberFailed` at Warning, does not log `HandlerFailed`, and republishes the event

#### Scenario: An event scheduled for later
- GIVEN an event whose subscriber throws and a retry ladder whose first rung is 5 minutes, WHEN the delivery fails, THEN the bus logs `SubscriberFailed` at Warning, does not log `HandlerFailed`, and schedules the retry
