# messaging/registration Specification

## Purpose

Defines how the bus is registered in the service collection: one bus for the whole service, and one handler for each message and queue.

## Requirements

### Requirement: The bus is one instance

`AddBusContext` SHALL register `IBus` as a singleton, so every scope gets the same bus.

#### Scenario: Two scopes

- GIVEN a service provider built after `AddBusContext`, WHEN `IBus` is resolved in two scopes, THEN both get the same instance

### Requirement: A duplicate registration throws

`AddBusContext` SHALL throw an `InvalidOperationException` when the same handler is registered twice for the same message, when two handlers consume the same queue, or when a command gets a second handler. An event SHALL accept many subscribers, each on its own queue.

#### Scenario: The same handler twice

- GIVEN `AddCommandHandler<PlaceOrder, PlaceOrderHandler>("orders.place")`, WHEN it is registered again, THEN `AddBusContext` throws an `InvalidOperationException`

#### Scenario: Two handlers on one queue

- GIVEN a subscriber on the queue `orders.audit`, WHEN another subscriber is registered on `orders.audit`, THEN `AddBusContext` throws an `InvalidOperationException` that names `orders.audit`

#### Scenario: A second handler for a command

- GIVEN a handler for `PlaceOrder`, WHEN another handler for `PlaceOrder` is registered on another queue, THEN `AddBusContext` throws an `InvalidOperationException`

#### Scenario: Two subscribers of one event

- GIVEN a subscriber of `OrderPlaced` on `orders.audit`, WHEN another subscriber of `OrderPlaced` is registered on `orders.mail`, THEN the registration succeeds

### Requirement: A second AddBusContext throws

`AddBusContext` SHALL throw an `InvalidOperationException` when it is called a second time on the same service collection.

#### Scenario: Two calls

- GIVEN a service collection with `AddBusContext`, WHEN `AddBusContext` is called again, THEN it throws an `InvalidOperationException`

### Requirement: One exchange per message type
The producer registration SHALL map each exchange to one message type only. A second command or event mapped to an exchange that already has a message type SHALL throw an `InvalidOperationException` that names the exchange and both types, when `AddBusContext` runs.

#### Scenario: Two commands on one exchange
- GIVEN `AddCommand<PlaceOrder>("orders")`, WHEN the registration also calls `AddCommand<CancelOrder>("orders")`, THEN `AddBusContext` throws an `InvalidOperationException` whose message contains `orders`, `PlaceOrder` and `CancelOrder`

#### Scenario: Two events on one exchange
- GIVEN `AddEvent<OrderPlaced>("orders.events")`, WHEN the registration also calls `AddEvent<OrderCancelled>("orders.events")`, THEN `AddBusContext` throws an `InvalidOperationException` whose message contains `orders.events`, `OrderPlaced` and `OrderCancelled`

#### Scenario: Each message on its own exchange
- GIVEN `AddCommand<PlaceOrder>("orders")` and `AddEvent<OrderPlaced>("orders.events")`, WHEN `AddBusContext` runs, THEN it does not throw
