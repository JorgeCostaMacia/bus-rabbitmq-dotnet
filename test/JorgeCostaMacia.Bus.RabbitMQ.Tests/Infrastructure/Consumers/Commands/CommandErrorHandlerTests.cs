using System.Collections.Immutable;
using System.Text.Json;
using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands.Errors;
using JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using RabbitMQ.Client.Exceptions;
using ErrorHandler = JorgeCostaMacia.Bus.RabbitMQ.Infrastructure.Consumers.Commands.CommandErrorHandler<
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.TestCommand,
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.RecordingCommandHandler>;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Infrastructure.Consumers.Commands;

public sealed class CommandErrorHandlerTests
{
    private class BaseFailure : Exception;

    private sealed class DerivedFailure : BaseFailure;

    private sealed class BrokerFailure : RabbitMQClientException
    {
        public BrokerFailure() : base("broker down") { }
    }

    private readonly ProducerFake _producer = new ProducerFake();
    private readonly RetrySchedulerFake _scheduler = new RetrySchedulerFake();

    private ErrorHandler CommandError(
        ImmutableList<TimeSpan>? intervals = null,
        ImmutableList<Type>? excludes = null,
        bool scheduler = true,
        ILogger? logger = null
    )
        => new ErrorHandler(
            _producer,
            scheduler ? _scheduler : null,
            logger ?? NullLogger.Instance,
            Deliveries.Exchange,
            Deliveries.Queue,
            intervals ?? ImmutableList<TimeSpan>.Empty,
            excludes ?? ImmutableList<Type>.Empty);

    [Fact]
    public async Task Handle_NoLadder_ParksToTheErrorQueue()
    {
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.Transport(),
            new InvalidOperationException("boom"));

        ErrorHandler sut = CommandError();
        await sut.Handle(context, TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        (string exchange, string routingKey, byte[] body, IReadOnlyDictionary<string, string> headers) = Assert.Single(
            _producer.Produced);
        Assert.Equal(string.Empty, exchange);
        Assert.Equal($"{Deliveries.Queue}.error", routingKey);

        JsonElement parked = JsonSerializer.Deserialize<JsonElement>(body);
        Assert.Equal(
            typeof(InvalidOperationException).FullName,
            parked.GetProperty("error").GetProperty("type").GetString());
        Assert.Equal("boom", parked.GetProperty("error").GetProperty("message").GetString());
        Assert.Equal(Deliveries.Queue, parked.GetProperty("queue").GetString());
        Assert.Equal(Deliveries.Exchange, parked.GetProperty("exchange").GetString());
        Assert.Equal(10ul, parked.GetProperty("deliveryTag").GetUInt64());
        Assert.Equal("pepe", parked.GetProperty("message").GetProperty("name").GetString());

        Assert.Equal(
            typeof(InvalidOperationException).FullName,
            Deliveries.Header(headers, TransportHeaders.ErrorType));
        Assert.Equal(Deliveries.Queue, Deliveries.Header(headers, TransportHeaders.ErrorGroupId));
    }

    [Fact]
    public async Task Handle_ATracedDeliveryWithNoLadder_ParksItWithTheTraceHeaders()
    {
        Guid aggregateId = Guid.NewGuid();
        Guid aggregateCorrelationId = Guid.NewGuid();
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.Transport(aggregateId: aggregateId, aggregateCorrelationId: aggregateCorrelationId),
            new InvalidOperationException());

        await CommandError().Handle(context, TestContext.Current.CancellationToken);

        IReadOnlyDictionary<string, string> headers = Assert.Single(_producer.Produced).Headers;
        Assert.Equal(aggregateId.ToString(), headers[TransportHeaders.AggregateId]);
        Assert.Equal(aggregateCorrelationId.ToString(), headers[TransportHeaders.AggregateCorrelationId]);
    }

    [Fact]
    public async Task Handle_ANestedExceptionWithData_ParksTheFullChainAndTheHost()
    {
        Exception failure = new InvalidOperationException(
            "outer",
            new FormatException("the real cause"));
        failure.Data["field"] = "required";
        CommandErrorContext<TestCommand> context = new CommandErrorContext<TestCommand>(
            new TestCommand("pepe"),
            Deliveries.Transport(),
            failure);

        await CommandError().Handle(context, TestContext.Current.CancellationToken);

        JsonElement body = JsonSerializer.Deserialize<JsonElement>(Assert.Single(_producer.Produced).Body);
        JsonElement error = body.GetProperty("error");
        Assert.Equal("the real cause", error.GetProperty("innerError").GetProperty("message").GetString());
        Assert.Contains(nameof(FormatException), error.GetProperty("innerError").GetProperty("type").GetString());
        Assert.Equal("required", error.GetProperty("data").GetProperty("field").GetString());
        Assert.Equal(Environment.MachineName, body.GetProperty("machineName").GetString());
    }

    [Fact]
    public async Task Handle_ZeroInterval_RepublishesToTheExchange()
    {
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Retried, sut.Result);
        (string exchange, string routingKey, _, IReadOnlyDictionary<string, string> headers) = Assert.Single(
            _producer.Produced);
        Assert.Equal(Deliveries.Exchange, exchange);
        Assert.Equal(string.Empty, routingKey);
        Assert.Equal("1", Deliveries.Header(headers, TransportHeaders.RetryCount));
        Assert.Empty(_scheduler.Scheduled);
    }

    [Fact]
    public async Task Handle_PositiveInterval_SchedulesTheRetry()
    {
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.FromMinutes(5)));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Scheduled, sut.Result);
        Assert.Empty(_producer.Produced);
        (string exchange, string queue, _, IReadOnlyDictionary<string, string> headers, _) = Assert.Single(
            _scheduler.Scheduled);
        Assert.Equal(Deliveries.Exchange, exchange);
        Assert.Equal(Deliveries.Queue, queue);
        Assert.Equal("1", Deliveries.Header(headers, TransportHeaders.RetryCount));
    }

    [Fact]
    public async Task Handle_ZeroInterval_LogsHandlerFailedAsWarning()
    {
        RecordingLogger<TestCommand> logger = new RecordingLogger<TestCommand>();
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero), logger: logger);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Single(_producer.Produced);
        Assert.Equal((LogLevel.Warning, "HandlerFailed"), Assert.Single(logger.Logged));
    }

    [Fact]
    public async Task Handle_PositiveInterval_LogsHandlerFailedAsWarning()
    {
        RecordingLogger<TestCommand> logger = new RecordingLogger<TestCommand>();
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.FromMinutes(5)), logger: logger);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Scheduled, sut.Result);
        Assert.Equal((LogLevel.Warning, "HandlerFailed"), Assert.Single(logger.Logged));
    }

    [Fact]
    public async Task Handle_ZeroInterval_RepublishesMandatoryWithTheArrivedBytes()
    {
        // the arrived bytes carry a field this consumer does not know: a re-serialized retry would drop it.
        byte[] arrived = """{"name":"pepe","addedByANewerProducer":42}"""u8.ToArray();
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException())
            { Body = arrived },
            TestContext.Current.CancellationToken);

        Assert.Equal(arrived, Assert.Single(_producer.Produced).Body);
        Assert.True(Assert.Single(_producer.Mandatory));
    }

    [Fact]
    public async Task Handle_PositiveInterval_SchedulesMandatoryWithTheArrivedBytes()
    {
        byte[] arrived = """{"name":"pepe","addedByANewerProducer":42}"""u8.ToArray();
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.FromMinutes(5)));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException())
            { Body = arrived },
            TestContext.Current.CancellationToken);

        Assert.Equal(arrived, Assert.Single(_scheduler.Scheduled).Body);
        Assert.True(Assert.Single(_scheduler.Mandatory));
    }

    [Fact]
    public async Task Handle_NoArrivedBytes_RepublishesTheSerializedMessage()
    {
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        JsonElement body = JsonSerializer.Deserialize<JsonElement>(Assert.Single(_producer.Produced).Body);
        Assert.Equal("pepe", body.GetProperty("name").GetString());
    }

    [Fact]
    public async Task Handle_ALongMessageWithNoLadder_CutsTheHeaderAndParksTheWholeMessage()
    {
        string message = new string('x', 200_000);

        await CommandError().Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException(message)),
            TestContext.Current.CancellationToken);

        (_, _, byte[] body, IReadOnlyDictionary<string, string> headers) = Assert.Single(_producer.Produced);
        Assert.EndsWith(
            "…[truncated, 200000 chars]",
            Deliveries.Header(headers, TransportHeaders.ErrorMessage));
        JsonElement parked = JsonSerializer.Deserialize<JsonElement>(body);
        Assert.Equal(message, parked.GetProperty("error").GetProperty("message").GetString());
    }

    [Fact]
    public async Task Handle_APositiveSecondStep_SchedulesTheRetryAtItsDelay()
    {
        // a mixed ladder: the step is picked by the retry count, and its own delay sets the time.
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero, TimeSpan.FromMinutes(5)));
        DateTime before = DateTime.UtcNow;

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(retryCount: 1),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Scheduled, sut.Result);
        (_, _, _, IReadOnlyDictionary<string, string> headers, DateTime scheduledAt) = Assert.Single(
            _scheduler.Scheduled);
        Assert.InRange(scheduledAt, before.AddMinutes(5), DateTime.UtcNow.AddMinutes(5));
        Assert.Equal("2", Deliveries.Header(headers, TransportHeaders.RetryCount));
    }

    [Fact]
    public async Task Handle_AZeroSecondStep_RepublishesAtOnce()
    {
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.FromMinutes(5), TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(retryCount: 1),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Retried, sut.Result);
        Assert.Empty(_scheduler.Scheduled);
        Assert.Equal("2", Deliveries.Header(Assert.Single(_producer.Produced).Headers, TransportHeaders.RetryCount));
    }

    [Fact]
    public async Task Handle_ANegativeRetryCount_ParksToTheErrorQueue()
    {
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(retryCount: -1),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        Assert.Equal($"{Deliveries.Queue}.error", Assert.Single(_producer.Produced).RoutingKey);
    }

    [Fact]
    public async Task Handle_ADeliveryWithoutTheBusHeaders_LeavesFaulted()
    {
        // a foreign publisher's delivery has no retry count to read: the error lane breaks and relays it to the
        // fault lane.
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Transport.Create(Deliveries.Args("{}"u8.ToArray(), new Dictionary<string, object?>())),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Faulted, sut.Result);
        Assert.Empty(_producer.Produced);
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("disposed")]
    public async Task Handle_TheProducerTimesOutOrIsDisposed_LeavesUnhandled(string failure)
    {
        // a confirmation that timed out, or a producer the stopping host disposed: transient, so the delivery
        // redelivers instead of going to the fault lane.
        _producer.Failure = failure == "timeout" ? new TimeoutException() : new ObjectDisposedException("producer");
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
    }

    [Fact]
    public async Task Handle_NoLadderWithTheArrivedBytes_ParksTheArrivedJsonAsTheMessage()
    {
        // the arrived bytes carry a field this consumer does not know: the parked record keeps it, so a replay
        // from the error queue loses nothing.
        byte[] arrived = """{"name":"pepe","addedByANewerProducer":42}"""u8.ToArray();
        ErrorHandler sut = CommandError();

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException("boom"))
            { Body = arrived },
            TestContext.Current.CancellationToken);

        JsonElement parked = JsonSerializer.Deserialize<JsonElement>(Assert.Single(_producer.Produced).Body);
        Assert.Equal(42, parked.GetProperty("message").GetProperty("addedByANewerProducer").GetInt32());
        Assert.Equal("pepe", parked.GetProperty("message").GetProperty("name").GetString());
        Assert.Equal("boom", parked.GetProperty("error").GetProperty("message").GetString());
        Assert.Equal(Deliveries.Queue, parked.GetProperty("queue").GetString());
    }

    [Fact]
    public async Task Handle_TheBrokerIsUnreachable_LeavesUnhandled()
    {
        // the client reports an unreachable broker as an IOException (BrokerUnreachableException): a transient
        // failure, so the delivery redelivers instead of going to the fault lane.
        _producer.Failure = new IOException("unreachable");
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
    }

    [Fact]
    public async Task Handle_PositiveIntervalWithoutAScheduler_ParksAsTerminal()
    {
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.FromMinutes(5)), scheduler: false);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        (string exchange, string routingKey, _, _) = Assert.Single(_producer.Produced);
        Assert.Equal(string.Empty, exchange);
        Assert.Equal($"{Deliveries.Queue}.error", routingKey);
        Assert.Empty(_scheduler.Scheduled);
    }

    [Fact]
    public async Task Handle_SchedulerFails_LeavesUnhandled()
    {
        _scheduler.Failure = new InvalidOperationException("scheduler down");
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.FromMinutes(5)));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
        Assert.Empty(_producer.Produced);
    }

    [Fact]
    public async Task Handle_LadderExhausted_ParksToTheErrorQueue()
    {
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero, TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(retryCount: 2),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        Assert.Equal($"{Deliveries.Queue}.error", Assert.Single(_producer.Produced).RoutingKey);
    }

    [Fact]
    public async Task Handle_ASubclassOfAnExcludedException_ParksWithoutRetrying()
    {
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero), ImmutableList.Create(typeof(BaseFailure)));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new DerivedFailure()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Parked, sut.Result);
        Assert.Equal($"{Deliveries.Queue}.error", Assert.Single(_producer.Produced).RoutingKey);
    }

    [Fact]
    public async Task Handle_RequeueHitsABrokerFailure_LeavesUnhandled()
    {
        _producer.Failure = new BrokerFailure();
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
    }

    [Fact]
    public async Task Handle_RequeueHitsAnUnexpectedError_LeavesFaulted()
    {
        _producer.Failure = new InvalidOperationException("unexpected");
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Faulted, sut.Result);
    }

    [Fact]
    public async Task Handle_ASecondRetry_ContinuesTheCumulativeCount()
    {
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero));

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(retryCount: 1),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Retried, sut.Result);
        Assert.Equal("2", Deliveries.Header(Assert.Single(_producer.Produced).Headers, TransportHeaders.RetryCount));
    }

    [Fact]
    public async Task Handle_ShutdownWhileParking_LeavesUnhandledSilently()
    {
        // a deploy cancels the token mid-park. Unhandled is the only safe answer — the delivery stays
        // unacked, so whoever is still running gets it — and it must be SILENT: the generic catch logs
        // "ProducerFailed" at Error, and a routine shutdown must not put an error in the log.
        RecordingLogger<TestCommand> logger = new RecordingLogger<TestCommand>();
        _producer.Failure = new OperationCanceledException();
        ErrorHandler sut = CommandError(logger: logger);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
        Assert.DoesNotContain(logger.Logged, entry => entry.Level >= LogLevel.Error);
    }

    [Fact]
    public async Task Handle_ShutdownWhileScheduling_LeavesUnhandledSilently()
    {
        // same during a delayed retry: cancelling the schedule must not read as a scheduler outage.
        RecordingLogger<TestCommand> logger = new RecordingLogger<TestCommand>();
        _scheduler.Failure = new OperationCanceledException();
        ErrorHandler sut = CommandError(ImmutableList.Create(TimeSpan.FromMinutes(5)), logger: logger);

        await sut.Handle(
            new CommandErrorContext<TestCommand>(
                new TestCommand("pepe"),
                Deliveries.Transport(),
                new InvalidOperationException()),
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorResult.Unhandled, sut.Result);
        Assert.Empty(_producer.Produced);
        Assert.DoesNotContain(logger.Logged, entry => entry.Level >= LogLevel.Error);
    }
}
