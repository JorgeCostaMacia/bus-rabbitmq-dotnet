## ADDED Requirements

### Requirement: One exchange per message type
The producer registration SHALL map each exchange to one message type only. A second command or event mapped to an exchange that already has a message type SHALL throw an `InvalidOperationException` that names the exchange and both types, when `AddBusContext` runs.

#### Scenario: Two commands on one exchange
- GIVEN `AddCommand<PlaceOrder>("orders")`, WHEN the registration also calls `AddCommand<CancelOrder>("orders")`, THEN `AddBusContext` throws an `InvalidOperationException` whose message contains `orders`, `PlaceOrder` and `CancelOrder`

#### Scenario: Two events on one exchange
- GIVEN `AddEvent<OrderPlaced>("orders.events")`, WHEN the registration also calls `AddEvent<OrderCancelled>("orders.events")`, THEN `AddBusContext` throws an `InvalidOperationException` whose message contains `orders.events`, `OrderPlaced` and `OrderCancelled`

#### Scenario: Each message on its own exchange
- GIVEN `AddCommand<PlaceOrder>("orders")` and `AddEvent<OrderPlaced>("orders.events")`, WHEN `AddBusContext` runs, THEN it does not throw
