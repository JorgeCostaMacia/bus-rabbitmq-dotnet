# JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz

**Quartz-backed delayed retry for `JorgeCostaMacia.Bus.RabbitMQ`** — a persistent, clustered `IRetryScheduler` that parks a failed delivery as a durable [Quartz](https://www.nuget.org/packages/Quartz/) job and re-produces it to its exchange when the delay elapses — retrying every five minutes while the produce keeps failing, then staying parked as a dead-letter. The bus's immediate retries (a `00:00` interval) re-publish through RabbitMQ; the **positive** intervals of the retry ladder go through this scheduler. Register the scheduler on the service whose **handlers retry**; the **worker fleet** runs Quartz against the shared store.

[![NuGet](https://img.shields.io/nuget/v/JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.svg)](https://www.nuget.org/packages/JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz/)
[![Downloads](https://img.shields.io/nuget/dt/JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.svg)](https://www.nuget.org/packages/JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz/)
[![Build](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/actions/workflows/release.yml/badge.svg?branch=main)](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/actions/workflows/release.yml)
[![License](https://img.shields.io/github/license/JorgeCostaMacia/bus-rabbitmq-dotnet.svg)](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/blob/main/LICENSE.txt)

---

## Install

```bash
dotnet add package JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz
```

## Usage

This package is **agnostic to the Quartz store** — you configure Quartz (its store, clustering and serialization) as usual; it only plugs the retry `IRetryScheduler` and its job onto that scheduler. The store must be **persistent and shared** between the handling service and the worker fleet: scheduling commits to the store *before* the delivery is acked, so an in-memory store would drop the retry on a restart.

**Handling service** — its handlers' positive retry intervals park as Quartz jobs:

```csharp
services
    .AddBusContext(configuration,
        producer => producer.AddCommand<PlaceOrder>("orders"),
        consumer => consumer.AddCommandHandler<PlaceOrder, PlaceOrderHandler>("orders.handler",
            retryIntervals: ImmutableList.Create(TimeSpan.Zero, TimeSpan.FromMinutes(5))))
    .AddQuartz(q => q.UsePersistentStore(store =>
    {
        store.UsePostgres(/* connection string */);   // any provider
        store.ConfigureStore(o => o.StoreJobDataAsStrings = true);  // string-only job data
        store.UseClustering();
        store.UseSystemTextJsonSerializer();
    }))
    .AddRetryContext();                                // registers the Quartz-backed IRetryScheduler
```

**Worker fleet** — runs Quartz against the *same* store; fires the jobs and re-produces the message. It needs the bus registered (`AddBusContext` with its `Bus:Connection` section) so the job can produce: without it every fire fails and the job ends parked as a dead-letter. No extra retry registration — Quartz's DI job factory resolves the job on its own:

```csharp
services
    .AddBusContext(configuration, producer => producer.AddCommand<PlaceOrder>("orders"))
    .AddQuartz(q => q.UsePersistentStore(/* the same store */))
    .AddQuartzHostedService(options => options.WaitForJobsToComplete = true);
```

Each parked retry is a **durable** job grouped under its exchange, named `queue:messageId:retryCount` (traceable; the same delivery parked twice just overwrites itself, and the subscribers of one event never overwrite each other) and described with the failing consumer queue. Its single trigger fires the produce **exactly at the scheduled time**, then repeats it **every five minutes** while it keeps failing — four re-executions after the first fire, the same semantics as the bus's retries. The produce publishes back to the exchange with an **empty routing key**, exactly like the bus's own retries, with the parked envelope intact — retry count incremented and, for an event, the retry targeted to the failing queue only. A successful produce deletes the job; with the attempts exhausted Quartz completes the trigger and the durable job stays **parked as the dead-letter**: trigger-less, visible in the store, re-firable with `IScheduler.TriggerJob` (it deletes itself when a re-fire finally succeeds). The produce exception bubbles out of the job, so any Quartz job listeners (e.g. `JorgeCostaMacia.Quartz.Serilog`) observe every failed attempt.

The worker fleet waits for the running jobs at shutdown (`WaitForJobsToComplete`, as in the sample): otherwise the store can close under a running fire, its delete fails, and the next fire produces the retry again.

A fire that the scheduler missed while it was down runs at once, with the repetitions it still had: the trigger states its misfire instruction, so the scheduler's default does not decide it. A Quartz retry policy (`UseDefaultRetryPolicy`) does not apply to these jobs, since the trigger's repetitions are the retries. A produce that takes more than 30 seconds (a connection the broker blocks, for example) fails the fire, and the next repetition tries again. `AddRetryContext` fails the host start when the application did not register Quartz.

The job name holds the queue, the message id and the retry count, and the job group holds the exchange. The Quartz tables for SQL Server limit both to 150 characters, and the tables for MySQL to 200: on SQL Server, a queue name up to 110 characters fits.

The job keeps the bytes that arrived, not the message serialized again, and the `mandatory` flag of the produce: a command retry is produced `mandatory`, so a retry that no queue receives fails and stays parked; an event retry is not. A job parked by a version before 8.0, without the flag, is produced without `mandatory`, as it was then.

### Finding and replaying dead-letters

A dead-letter is a **durable retry job with no trigger** left in the store. List them straight from the Quartz tables (Postgres, default prefix `qrtz_`; with `WithPostgresDefaults` of [JorgeCostaMacia.Quartz](https://www.nuget.org/packages/JorgeCostaMacia.Quartz/), the tables are `<schema>.job_details` and `<schema>.triggers`); the filter on the job class leaves out the application's own durable jobs:

```sql
SELECT jd.job_name, jd.job_group, jd.description   -- queue:messageId:retryCount, exchange, failing queue
FROM qrtz_job_details jd
LEFT JOIN qrtz_triggers t
  ON  t.sched_name = jd.sched_name
  AND t.job_name  = jd.job_name
  AND t.job_group = jd.job_group
WHERE jd.is_durable = true
  AND jd.job_class_name LIKE 'JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.Infrastructure.RetryJob%'
  AND t.trigger_name IS NULL;                       -- no trigger => the retry ladder is exhausted
```

A delete that fails after a successful produce unschedules the job's triggers, so the retry is not produced again; the job stays in the store without a trigger. So a trigger-less job is a dead-letter, or a retry that was produced but whose delete failed. Before you re-fire one, check that its message did not reach its queue already (its `jcm-message-id` and `jcm-retry-count`). Re-fire one to retry the produce (it deletes itself once the produce finally succeeds):

```csharp
await scheduler.TriggerJob(new JobKey(jobName, jobGroup), cancellationToken);
```
## Requirements

A project on **.NET 10** or **.NET 11**.

Brings [JorgeCostaMacia.Bus.RabbitMQ](https://www.nuget.org/packages/JorgeCostaMacia.Bus.RabbitMQ/) (the bus over RabbitMQ) and [Quartz](https://www.nuget.org/packages/Quartz/) transitively. Since Quartz 4, `Quartz` holds the dependency injection, the hosting and the System.Text.Json serializer that the samples use: the packages `Quartz.Extensions.DependencyInjection`, `Quartz.Extensions.Hosting` and `Quartz.Serialization.SystemTextJson` are empty. The samples also need the store's database provider (for example [Npgsql](https://www.nuget.org/packages/Npgsql/)).

## About

`JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz` is part of **[bus-rabbitmq-dotnet](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet)** — the RabbitMQ transport of [JorgeCostaMacia.Bus](https://github.com/JorgeCostaMacia/bus-dotnet) over the official RabbitMQ.Client, with its Quartz-backed delayed retry and health checks; it releases on its own, so a patch here republishes neither the contracts nor the other transport.

- **Repository:** [github.com/JorgeCostaMacia/bus-rabbitmq-dotnet](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet)
- **Issues & requests:** [open an issue](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/issues)
- **Contributing:** [CONTRIBUTING.md](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/blob/main/CONTRIBUTING.md)
- **Security:** [report a vulnerability](https://github.com/JorgeCostaMacia/bus-rabbitmq-dotnet/security/advisories/new)

**Author:** Jorge Costa Maciá

- [LinkedIn](https://www.linkedin.com/in/jorge-costa-macia-842817164/)
- [GitHub](https://github.com/JorgeCostaMacia/)
- [Bitbucket](https://bitbucket.org/jorgecostamacia/)
