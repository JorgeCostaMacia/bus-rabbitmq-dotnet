using System.Collections.Specialized;
using System.Text;
using System.Text.Json;
using JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.Infrastructure;
using JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.Tests.Support;
using Quartz;

namespace JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.Tests;

public sealed class RetryJobTests
{
    private readonly ProducerFake _producer = new ProducerFake();

    private static string EncodeHeaders(params (string Key, string Value)[] headers)
        => JsonSerializer.Serialize(
            headers.Select(header => new KeyValuePair<string, string>(header.Key, header.Value)));

    private static JobDataMap Data(
        string exchange = "orders",
        byte[]? body = null,
        string? headers = null
    )
        => new JobDataMap()
        {
            [RetryJob.ExchangeKey] = exchange,
            [RetryJob.BodyKey] = Convert.ToBase64String(body ?? "body"u8.ToArray()),
            [RetryJob.HeadersKey] = headers ?? "[]"
        };

    [Fact]
    public void RetryJob_OneExecutionAtATime()
        // a produce that hangs past the five-minute repetition must not let the next fire produce again.
        => Assert.True(JobBuilder.Create<RetryJob>().Build().ConcurrentExecutionDisallowed);

    [Fact]
    public void RetryJob_DeclaresNoQuartzRetry()
    {
        // the trigger's repetitions are the retries: a scheduler-wide default policy must not add produces. The
        // attribute, unlike the trigger's own policy, also covers the jobs parked by an earlier version.
        RetryPolicyAttribute attribute = Assert.Single(
            typeof(RetryJob).GetCustomAttributes(typeof(RetryPolicyAttribute), inherit: false)
                .Cast<RetryPolicyAttribute>());
        Assert.Equal(0, attribute.Policy.MaxAttempts);
    }

    [Fact]
    public async Task Execute_TheProduce_GivesUpAfterThirtySeconds()
    {
        // a blocked connection holds a publish until the broker unblocks: the fire fails instead, and the trigger
        // repeats it, so a scheduler thread is never held for good.
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();

        await new RetryJob(_producer).Execute(
            new JobExecutionContextFake(Data(), job, trigger, scheduler),
            CancellationToken.None);

        Assert.Equal(TimeSpan.FromSeconds(30), RetryJob.ProduceTimeout);
        Assert.True(Assert.Single(_producer.Tokens).CanBeCanceled);
    }

    [Fact]
    public async Task Execute_CanceledAfterTheProduce_StillDeletesTheJob()
    {
        // the message is out: a shutdown between the produce and the delete must not leave the trigger to
        // produce it again.
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();
        using CancellationTokenSource stopping = new CancellationTokenSource();
        _producer.OnProduce = stopping.Cancel;

        await new RetryJob(_producer).Execute(
            new JobExecutionContextFake(Data(), job, trigger, scheduler),
            stopping.Token);

        Assert.Single(_producer.Produced);
        Assert.Null(await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Execute_TheDeleteFails_UnschedulesTheTriggers()
    {
        // the store refused the delete: the job says so to Quartz, which stops the repetitions of a message
        // already produced.
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();
        await scheduler.Shutdown(false, TestContext.Current.CancellationToken);

        JobExecutionException exception = await Assert.ThrowsAsync<JobExecutionException>(
            () => Execute(Data(), job, trigger, scheduler));

        Assert.True(exception.UnscheduleAllTriggers);
        Assert.NotNull(exception.InnerException);
        Assert.Single(_producer.Produced);
    }

    [Fact]
    public async Task Execute_WithAnExchangeAndABody_ProducesTheBodyWithAnEmptyRoutingKey()
    {
        await Execute(Data(exchange: "orders", body: "hello"u8.ToArray()));

        (string exchange, string routingKey, byte[] body, _) = Assert.Single(_producer.Produced);
        Assert.Equal("orders", exchange);
        Assert.Equal(string.Empty, routingKey);
        Assert.Equal("hello", Encoding.UTF8.GetString(body));
    }

    [Fact]
    public async Task Execute_AMandatoryRetry_ProducesItMandatory()
    {
        JobDataMap data = Data();
        data[RetryJob.MandatoryKey] = "true";

        await Execute(data);

        Assert.True(Assert.Single(_producer.Mandatory));
    }

    [Fact]
    public async Task Execute_ANotMandatoryRetry_ProducesItNotMandatory()
    {
        JobDataMap data = Data();
        data[RetryJob.MandatoryKey] = "false";

        await Execute(data);

        Assert.False(Assert.Single(_producer.Mandatory));
    }

    [Fact]
    public async Task Execute_AJobFromAnOlderVersionWithoutTheMandatoryKey_ProducesItNotMandatory()
    {
        // a job parked before the key existed: it is produced as it was then.
        await Execute(Data());

        Assert.False(Assert.Single(_producer.Mandatory));
    }

    [Fact]
    public async Task Execute_WithParkedTextHeaders_ProducesThemAsText()
    {
        await Execute(Data(headers: EncodeHeaders(("k", "v"), ("s", "text"))));

        IReadOnlyDictionary<string, string> headers = Assert.Single(_producer.Produced).Headers;
        Assert.Equal("v", headers["k"]);
        Assert.Equal("text", headers["s"]);
    }

    [Fact]
    public async Task Execute_DuplicatedHeaderKey_KeepsTheLastValue()
    {
        // the header table is a dictionary — a duplicated key in the parked list (never written
        // by the scheduler, which serializes a dictionary) collapses to its last value.
        await Execute(Data(headers: EncodeHeaders(("dup", "1"), ("dup", "2"))));

        IReadOnlyDictionary<string, string> headers = Assert.Single(_producer.Produced).Headers;
        Assert.Equal("2", headers["dup"]);
    }

    [Fact]
    public async Task Execute_NoHeaders_ProducesEmptyHeaders()
    {
        await Execute(Data(headers: "[]"));

        Assert.Empty(Assert.Single(_producer.Produced).Headers);
    }

    [Fact]
    public async Task Execute_MissingExchange_ThrowsAndProducesNothing()
    {
        JobDataMap data = Data();
        data.Remove(RetryJob.ExchangeKey);

        await Assert.ThrowsAnyAsync<Exception>(() => Execute(data));
        Assert.Empty(_producer.Produced);
    }

    [Fact]
    public async Task Execute_MissingBody_ThrowsAndProducesNothing()
    {
        JobDataMap data = Data();
        data.Remove(RetryJob.BodyKey);

        await Assert.ThrowsAnyAsync<Exception>(() => Execute(data));
        Assert.Empty(_producer.Produced);
    }

    [Fact]
    public async Task Execute_EmptyHeaders_ThrowsAndProducesNothing()
    {
        // the scheduler always writes the header list, "[]" when there is none: an empty value is a corrupt job.
        await Assert.ThrowsAsync<InvalidOperationException>(() => Execute(Data(headers: string.Empty)));
        Assert.Empty(_producer.Produced);
    }

    [Fact]
    public async Task Execute_ProduceSucceedsWithRepetitionsPending_DeletesTheJobAndItsTrigger()
    {
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();

        await Execute(Data(), job, trigger, scheduler);

        Assert.Single(_producer.Produced);
        Assert.Null(await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken));
        Assert.Empty(await scheduler.GetTriggersOfJob(job.Key, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Execute_ProduceFails_RethrowsAndLeavesTheJobUntouched()
    {
        // the failure path is pure Quartz lifecycle: the exception bubbles (Quartz wraps it for the
        // job listeners) and the trigger repeats the produce on its own, so the job must leave the
        // store exactly as it found it — job, trigger and description intact.
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();
        _producer.Failure = new InvalidOperationException("boom");

        await Assert.ThrowsAsync<InvalidOperationException>(() => Execute(Data(), job, trigger, scheduler));

        IJobDetail? parked = await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken);
        Assert.NotNull(parked);
        Assert.True(parked.Durable);
        Assert.Equal("orders.handler", parked.Description);
        Assert.Single(await scheduler.GetTriggersOfJob(job.Key, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Execute_RefiredDeadLetterFails_StaysParked()
    {
        // a parked dead-letter (durable, trigger-less) re-fired with IScheduler.TriggerJob that
        // fails again must let the failure bubble and stay parked, untouched.
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed(parked: true);
        _producer.Failure = new InvalidOperationException("boom");

        await Assert.ThrowsAsync<InvalidOperationException>(() => Execute(Data(), job, trigger, scheduler));

        IJobDetail? parked = await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken);
        Assert.NotNull(parked);
        Assert.True(parked.Durable);
    }

    [Fact]
    public async Task Execute_RefiredDeadLetterSucceeds_DeletesTheJob()
    {
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed(parked: true);

        await Execute(Data(), job, trigger, scheduler);

        Assert.Single(_producer.Produced);
        Assert.Null(await scheduler.GetJobDetail(job.Key, TestContext.Current.CancellationToken));
    }

    /// <summary>Fires the job over a freshly seeded scheduler — for tests that only exercise the produce.</summary>
    private async Task Execute(JobDataMap data)
    {
        (IScheduler scheduler, IJobDetail job, ITrigger trigger) = await Seed();

        await Execute(data, job, trigger, scheduler);
    }

    private Task Execute(
        JobDataMap data,
        IJobDetail job,
        ITrigger trigger,
        IScheduler scheduler
    )
        => new RetryJob(_producer).Execute(
            new JobExecutionContextFake(data, job, trigger, scheduler),
            TestContext.Current.CancellationToken).AsTask();

    /// <summary>
    /// A real in-memory scheduler (never started) seeded with the durable job — with its repeating
    /// trigger, or trigger-less like a parked dead-letter.
    /// </summary>
    private static async Task<(IScheduler Scheduler, IJobDetail Job, ITrigger Trigger)> Seed(bool parked = false)
    {
        IScheduler scheduler = await QuartzSchedulerBuilder.Create().UseProperties(new NameValueCollection
        {
            ["quartz.scheduler.instanceName"] = $"test-{Guid.NewGuid():N}",
            ["quartz.jobStore.type"] = "Quartz.Simpl.RAMJobStore, Quartz",
            ["quartz.threadPool.threadCount"] = "1"
        }).Build().GetScheduler(TestContext.Current.CancellationToken);

        IJobDetail job = JobBuilder.Create<RetryJob>()
            .WithIdentity("orders.handler:message-1:0", "orders")
            .WithDescription("orders.handler")
            .StoreDurably()
            .Build();

        ITrigger trigger = TriggerBuilder.Create()
            .ForJob(job)
            .WithIdentity("orders.handler:message-1:0", "orders")
            .StartAt(DateTimeOffset.UtcNow.AddMinutes(30))
            .WithSimpleSchedule(schedule => schedule.WithInterval(TimeSpan.FromMinutes(5)).WithRepeatCount(4))
            .Build();

        if (parked)
        {
            await scheduler.AddJob(job, new AddJobOptions(), TestContext.Current.CancellationToken);
        }
        else
        {
            await scheduler.ScheduleJob(job, trigger, new ScheduleJobOptions(), TestContext.Current.CancellationToken);
        }

        return (scheduler, job, trigger);
    }
}
