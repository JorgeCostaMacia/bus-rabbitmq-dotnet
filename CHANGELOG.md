# Changelog

Every released version, newest first. Each entry starts with what a consumer of these packages has to do, when there is something, then lists every change that reaches them. Changes to the docs, CI, tests or build alone are not listed. Up to 5.1.1, an entry listed only what to act on, and versions with nothing to act on were not listed.

## 5.1.0

The log messages are PascalCase event names, each the old text without its spaces and its final dot (`Subscriber failed.` is `SubscriberFailed`, `Connection recovered.` is `ConnectionRecovered`): a query, a dashboard or an alert on the old text needs the new one. `.Retry.Quartz` is built on Quartz 4.7, which validates `triggers.fixed_delay` on start: run Quartz's `database/migrations/4.7/add_trigger_fixed_delay` on every store before the first 4.7 node starts its scheduler.

## 5.0.0

The three packages continue here from bus-net with the same ids, in a major because `Event` now implements the `IDomainEvent` of `JorgeCostaMacia.DDD.DomainEvent` 11.0.0 (ddd-dotnet). Bump them together with that package and `JorgeCostaMacia.Bus` 4.5.0 (bus-dotnet), and rename `JorgeCostaMacia.DomainEvent` to `JorgeCostaMacia.DDD.DomainEvent` in your `using`s. The Kafka transport left for bus-kafka-dotnet, which releases on its own.
