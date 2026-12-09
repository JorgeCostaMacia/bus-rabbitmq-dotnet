# Changelog

Every released version, newest first. Each entry starts with what a consumer of these packages has to do, when there is something, then lists every change that reaches them. Changes to the docs, CI, tests or build alone are not listed. Up to 5.1.1, an entry listed only what to act on, and versions with nothing to act on were not listed.

## [12.0.0](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/compare/v11.0.0...v12.0.0) (2026-12-09)


### ⚠ BREAKING CHANGES

* **deps:** JorgeCostaMacia.Bus.RabbitMQ now needs JorgeCostaMacia.DDD.DomainEvent 13.0.2 or later. Its API is the same as in 12.x. If your project references JorgeCostaMacia.DDD.DomainEvent 12.x directly, raise it to 13.0.2, or the restore fails with NU1605 (package downgrade). The other JorgeCostaMacia.DDD.* packages can stay on 12.x, but 13.x changes the range of the date and UUID value objects: read the ddd-dotnet 13.0.0 notes before you raise them.

### Fixed

* **deps:** require JorgeCostaMacia.DDD.DomainEvent 13.0.2, and bump JorgeCostaMacia.Bus, Serilog and Microsoft.Extensions.* ([#25](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/issues/25)) ([56dab77](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/56dab77bf9b96adaa16aca4ab69c94882eedf5b3))

## [11.0.0](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/compare/v10.0.1...v11.0.0) (2026-12-09)


### ⚠ BREAKING CHANGES

* reject two message types mapped to one exchange
* log a subscriber's retry as SubscriberFailed

### Added

* log a subscriber's retry as SubscriberFailed ([73d895d](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/73d895dacaba138f45c3ffca632b55d3c75e90ca))
* reject two message types mapped to one exchange ([66aab7b](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/66aab7b071312fb4d3850ecfc276ac2754b5a2ef))

## [10.0.1](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/compare/v10.0.0...v10.0.1) (2026-12-09)


### Fixed

* correct the package docs on prefetch, the producer map and deduplication ([e18136d](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/e18136dbb6adddae5fa6b94ea7e13c1f4e82b543))
* drop the failure headers of a delivery from the messages that its handler sends ([e18136d](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/e18136dbb6adddae5fa6b94ea7e13c1f4e82b543))
* leave a delivery unacked when the grace period runs out in the error or fault lane ([e18136d](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/e18136dbb6adddae5fa6b94ea7e13c1f4e82b543))

## [10.0.0](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/compare/v9.0.1...v10.0.0) (2026-12-08)


### ⚠ BREAKING CHANGES

* a second AddBusContext call now throws InvalidOperationException at startup. Register the whole bus in one call: every message in the producer lambda and every handler in the consumer lambda.

### Fixed

* refuse a second AddBusContext ([#14](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/issues/14)) ([e82f70e](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/e82f70e090f9e04fc3e2d89ac81c989edffa5be5))

## [9.0.1](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/compare/v9.0.0...v9.0.1) (2026-12-06)


### Fixed

* **consumers:** let in-flight handlers finish until the shutdown timeout ([#10](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/issues/10)) ([647cc41](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/647cc41f6a9f240506085560666fd4caaa08429c))

## [9.0.0](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/compare/v8.0.0...v9.0.0) (2026-12-06)


### ⚠ BREAKING CHANGES

* `AddBusContext` throws `InvalidOperationException` on a duplicate handler, a queue with two handlers or a second command handler. `IBus` is a singleton. The `message` of the `.error` record is the JSON that arrived. The health check reports the failure status after a failed first open and Degraded while the broker blocks the connection. `AddRetryContext` without `AddQuartz` fails at host start.

### Fixed

* stop drain, one-run Quartz retries and a truthful health check ([#8](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/issues/8)) ([90092fb](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/90092fbaf60806b3a117143d6038b03b91d4ac15))

## [8.0.0](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/compare/v7.0.0...v8.0.0) (2026-12-06)


### ⚠ BREAKING CHANGES

* a `Send` of a command that no queue receives throws `PublishReturnException`. `IRetryScheduler.Schedule` takes a new `bool mandatory` parameter after the queue. `jcm-error-message` is cut at 1024 characters, and the type headers of generic types no longer carry assembly details.

### Fixed

* lost commands, oversized error headers and unbounded stops ([#6](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/issues/6)) ([f91854f](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/f91854f9c318e3b0be3516af1c20657bec925441))

## [7.0.0](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/compare/v6.0.0...v7.0.0) (2026-12-04)


### ⚠ BREAKING CHANGES

* log the connection shutdown as ConnectionShutDown, like the other messages

### Fixed

* dispose a failed resurrection's channel, and lose no death or cancel during a resurrection ([f837f5b](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/f837f5b1f61d519d41ebd2ba14d9b2a54c2c5a02))
* keep a connection that automatic recovery is bringing back, instead of dialling a new one ([f837f5b](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/f837f5b1f61d519d41ebd2ba14d9b2a54c2c5a02))
* key each scheduled retry by its queue, so the subscribers of one event do not overwrite each other ([f837f5b](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/f837f5b1f61d519d41ebd2ba14d9b2a54c2c5a02))
* log the connection shutdown as ConnectionShutDown, like the other messages ([f837f5b](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/f837f5b1f61d519d41ebd2ba14d9b2a54c2c5a02))
* publish the rest of a batch when one message fails before its publish starts ([f837f5b](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/f837f5b1f61d519d41ebd2ba14d9b2a54c2c5a02))
* redeliver, not fault, when the producer cannot reach the broker ([f837f5b](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/f837f5b1f61d519d41ebd2ba14d9b2a54c2c5a02))
* report a consumer cancel only when the broker cancelled the consumer, not on every channel shutdown ([f837f5b](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/f837f5b1f61d519d41ebd2ba14d9b2a54c2c5a02))
* run one execution of a retry job at a time ([f837f5b](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/f837f5b1f61d519d41ebd2ba14d9b2a54c2c5a02))

## [6.0.0](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/compare/v5.1.1...v6.0.0) (2026-12-04)


### ⚠ BREAKING CHANGES

* `JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz` is built on Quartz 4.9, which adds two required columns to `fired_triggers`: a 4.9 node refuses to start without them. Run Quartz's `database/migrations/4.9/add_fired_trigger_occurrence_postgres.sql` on every store before the first node on this version starts, while the old nodes are still up, and then roll the nodes; a store with the execution history on (quartz-dotnet's `WithPostgresDefaults`) also needs `add_trigger_status_postgres.sql` and `add_execution_due_delay_origin_postgres.sql`. A store already migrated for quartz-dotnet 10.5 needs nothing more. Check the behaviour changes of Quartz 4.8 and 4.9 in its migration guide. RabbitMQ.Client 7.3 also changes its own OpenTelemetry spans: `messaging.rabbitmq.delivery_tag` is now `messaging.rabbitmq.message.delivery_tag`, span names include the exchange, failed operations produce `Error` spans and the message sizes are no longer emitted by default, so update any dashboard or alert on them.

### Added

* target .NET 11 as well as .NET 10, on Quartz 4.9 and RabbitMQ.Client 7.3 ([#2](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/issues/2)) ([a544173](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/commit/a54417333352df26892b75413dc7d268a91c92e0))

## 5.1.0

The log messages are PascalCase event names, each the old text without its spaces and its final dot (`Subscriber failed.` is `SubscriberFailed`, `Connection recovered.` is `ConnectionRecovered`): a query, a dashboard or an alert on the old text needs the new one. `.Retry.Quartz` is built on Quartz 4.7, which validates `triggers.fixed_delay` on start: run Quartz's `database/migrations/4.7/add_trigger_fixed_delay` on every store before the first 4.7 node starts its scheduler.

## 5.0.0

The three packages continue here from bus-net with the same ids, in a major because `Event` now implements the `IDomainEvent` of `JorgeCostaMacia.DDD.DomainEvent` 11.0.0 (ddd-dotnet). Bump them together with that package and `JorgeCostaMacia.Bus` 4.5.0 (bus-dotnet), and rename `JorgeCostaMacia.DomainEvent` to `JorgeCostaMacia.DDD.DomainEvent` in your `using`s. The Kafka transport left for bus-kafka-dotnet, which releases on its own.
