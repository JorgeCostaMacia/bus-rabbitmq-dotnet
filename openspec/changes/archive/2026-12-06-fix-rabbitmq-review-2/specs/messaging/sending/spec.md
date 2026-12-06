## ADDED Requirements

### Requirement: A new producer channel declares its exchange

When the producer opens a channel for an exchange that the producer configuration maps, it SHALL declare that exchange (durable, not auto-delete, of its configured kind) before the first publish, so a publish after the exchange was deleted does not close the channel.

#### Scenario: The exchange was deleted

- GIVEN a command mapped to the direct exchange `orders`, WHEN `orders` is deleted and the channel dies, THEN the next send declares `orders` again on the new channel and publishes

#### Scenario: An exchange that is not mapped

- GIVEN a publish to an exchange that the configuration does not map, WHEN the producer opens its channel, THEN it declares nothing
