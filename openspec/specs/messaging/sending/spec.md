# messaging/sending Specification

## Purpose

Defines what reaches the broker when a service sends a command or publishes an event: whether the broker must route it, and how the message type is named in its headers.

## Requirements

### Requirement: A command is sent mandatory

`IBus.Send` SHALL publish every command, alone or in a batch, with `mandatory`, so a command that no queue receives fails the send instead of being confirmed and dropped.

#### Scenario: A command that no queue receives

- GIVEN the command `PlaceOrder` mapped to the exchange `orders` and no queue bound to `orders`, WHEN a service calls `Send(new PlaceOrder(...))`, THEN the call throws a `PublishReturnException` and the broker holds no message

#### Scenario: A command that a queue receives

- GIVEN the queue `orders.handler` bound to the exchange `orders`, WHEN a service calls `Send(new PlaceOrder(...))`, THEN the call completes and `orders.handler` holds the command

### Requirement: An event is published not mandatory

`IBus.Publish` SHALL publish every event, alone or in a batch, without `mandatory`, so an event that no service subscribes to yet is not an error.

#### Scenario: An event that no queue receives

- GIVEN the event `OrderCreated` mapped to the exchange `orders.created` and no queue bound to it, WHEN a service calls `Publish(new OrderCreated(...))`, THEN the call completes

### Requirement: The message type header has no assembly details

The `jcm-message-type` header SHALL carry the `Type.ToString()` text of the message type: its full name, with no assembly name, version or public key token in its generic arguments.

#### Scenario: A generic command

- GIVEN the command type `GenericCommand<int>`, WHEN a service sends it, THEN `jcm-message-type` is `typeof(GenericCommand<int>).ToString()` and does not contain `Version=`

#### Scenario: A plain command

- GIVEN the command type `Shop.PlaceOrder`, WHEN a service sends it, THEN `jcm-message-type` is `Shop.PlaceOrder`

### Requirement: A new producer channel declares its exchange

When the producer opens a channel for an exchange that the producer configuration maps, it SHALL declare that exchange (durable, not auto-delete, of its configured kind) before the first publish, so a publish after the exchange was deleted does not close the channel.

#### Scenario: The exchange was deleted

- GIVEN a command mapped to the direct exchange `orders`, WHEN `orders` is deleted and the channel dies, THEN the next send declares `orders` again on the new channel and publishes

#### Scenario: An exchange that is not mapped

- GIVEN a publish to an exchange that the configuration does not map, WHEN the producer opens its channel, THEN it declares nothing

### Requirement: A continuation drops the failure of the delivery

A message sent or published with the transport of a delivery SHALL not carry the `jcm-error-*` headers of that delivery.

#### Scenario: A delivery replayed from a park

- GIVEN a delivery with `jcm-error-type` and `jcm-error-message`, WHEN its handler publishes an event, THEN the event has no `jcm-error-*` header
