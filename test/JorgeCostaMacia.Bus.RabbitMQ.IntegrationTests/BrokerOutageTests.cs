using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests;

/// <summary>
/// Chaos test for a broker outage mid-load: a sequence of commands is sent, and while the consumer handles them
/// the broker closes every client connection (<c>rabbitmqctl close_all_connections</c>). The client's automatic
/// recovery must bring the connection back on its own (the bus logs <c>ConnectionRecovered</c>), a second
/// sequence of commands sent after the recovery must go through, and every distinct message of both sequences
/// must still be handled: at-least-once with <b>no loss</b> across the outage. The redeliveries the outage
/// causes show as the difference between total and distinct deliveries (written to the output, not asserted:
/// at-least-once allows them). After the outage the queue must have exactly one consumer: the recovery and the
/// worker's resurrection must not both subscribe.
/// </summary>
[Trait("Category", "Integration")]
public sealed class BrokerOutageTests : IClassFixture<RabbitMqFixture>
{
    private const string Exchange = "broker-outage-integration-tests";
    private const string Queue = "broker-outage-integration-tests.handler";
    private const int MessagesBefore = 100;
    private const int MessagesAfter = 50;
    private const int CloseAfterHandled = 10;

    // The bus's client logger category and its recovery message (internal to the bus, read here as literals).
    private const string ClientCategory = "JorgeCostaMacia.Bus.RabbitMQ.Client";
    private const string RecoveredMessage = "ConnectionRecovered";

    // The worker's resurrection checks the channel 5 s after its death and again 10 s later: the consumer count
    // is checked until both steps are over.
    private static readonly TimeSpan _settle = TimeSpan.FromSeconds(16);

    private readonly RabbitMqFixture _fixture;
    private readonly ITestOutputHelper _output;

    /// <summary>Takes the shared broker fixture and the test output sink.</summary>
    /// <param name="fixture">The running RabbitMQ container.</param>
    /// <param name="output">The sink the recovery evidence is written to.</param>
    public BrokerOutageTests(
        RabbitMqFixture fixture,
        ITestOutputHelper output
    )
    {
        _fixture = fixture;
        _output = output;
    }

    /// <summary>Every distinct message is handled, sent before or after the broker closed the connection, and the
    /// connection recovers with one consumer on the queue.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_WithTheBrokerClosingTheConnectionMidLoad_RecoversAndHandlesEveryDistinctMessage()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();
        RecoveryProbe probe = new RecoveryProbe();
        LogCapture logs = new LogCapture();

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.AddProvider(logs);
        builder.Services.AddSingleton(probe);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<ChaosCommand>(Exchange),
            consumer => consumer.AddCommandHandler<ChaosCommand, RecoveryCommandHandler>(Queue));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            probe.Expect(MessagesBefore + MessagesAfter);

            await SendAsync(host, "before", MessagesBefore, cancellationToken);

            Assert.True(
                await WaitUntilAsync(
                    () => probe.UniqueHandled >= CloseAfterHandled,
                    TimeSpan.FromSeconds(90),
                    cancellationToken),
                "The consumer did not start to handle the messages before the outage.");

            // The outage: the broker closes the bus's connection while the consumer handles the first sequence.
            int handledAtClose = probe.UniqueHandled;
            DateTime closedAt = DateTime.UtcNow;
            await _fixture.CloseClientConnectionsAsync(cancellationToken);

            Assert.True(
                await WaitUntilAsync(
                    () => logs.Contains(ClientCategory, RecoveredMessage),
                    TimeSpan.FromSeconds(60),
                    cancellationToken),
                "The connection was not recovered within 60 seconds of the broker closing it.");

            // After the recovery: a second sequence of sends goes through the recovered connection.
            await SendAsync(host, "after", MessagesAfter, cancellationToken);

            Task completed = await Task.WhenAny(
                probe.AllUniqueHandled,
                Task.Delay(TimeSpan.FromSeconds(180), cancellationToken));

            Assert.True(
                completed == probe.AllUniqueHandled,
                $"Only {probe.UniqueHandled} of {MessagesBefore + MessagesAfter} distinct messages were handled: "
                + "a message was lost across the outage.");

            await AssertOneConsumerAsync(configuration, closedAt.Add(_settle), cancellationToken);

            _output.WriteLine(
                $"RabbitMQ broker outage: connection closed after {handledAtClose} handled; "
                + $"{probe.UniqueHandled} distinct handled, {probe.TotalHandled} total deliveries "
                + $"({probe.TotalHandled - probe.UniqueHandled} at-least-once redeliveries across the outage).");
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }

    /// <summary>Sends a sequence of commands through a fresh scope's <see cref="IBus"/>.</summary>
    /// <param name="host">The running host.</param>
    /// <param name="prefix">The prefix of each payload, so the two sequences carry distinct payloads.</param>
    /// <param name="count">The number of commands to send.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    private static async Task SendAsync(
        IHost host,
        string prefix,
        int count,
        CancellationToken cancellationToken
    )
    {
        await using AsyncServiceScope scope = host.Services.CreateAsyncScope();
        IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();

        for (int index = 0; index < count; index++)
        {
            await bus.Send(new ChaosCommand($"{prefix}-{index}"), cancellationToken);
        }
    }

    /// <summary>
    /// Waits until the queue has its consumer back, then checks until <paramref name="settledAt"/> that it has
    /// exactly one: a recovered consumer and a resurrected one on the same queue would show as two.
    /// </summary>
    /// <param name="configuration">The bus's <c>Bus:Connection</c> configuration.</param>
    /// <param name="settledAt">The time after which no resurrection step of the outage is left.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    private static async Task AssertOneConsumerAsync(
        IConfiguration configuration,
        DateTime settledAt,
        CancellationToken cancellationToken
    )
    {
        await using IConnection admin = await Broker.ConnectAsync(configuration, cancellationToken);
        uint consumers = 0;

        bool back = await WaitUntilAsync(
            async () =>
            {
                consumers = (await Broker.InspectAsync(admin, Queue, cancellationToken))?.ConsumerCount ?? 0;

                return consumers >= 1;
            },
            TimeSpan.FromSeconds(60),
            cancellationToken);

        Assert.True(back, "The queue had no consumer within 60 seconds of the outage.");

        do
        {
            consumers = (await Broker.InspectAsync(admin, Queue, cancellationToken))?.ConsumerCount ?? 0;
            Assert.Equal(1u, consumers);

            await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
        }
        while (DateTime.UtcNow < settledAt);
    }

    /// <summary>Polls <paramref name="condition"/> until it holds or the timeout elapses.</summary>
    /// <param name="condition">The condition awaited.</param>
    /// <param name="timeout">The longest time to wait.</param>
    /// <param name="cancellationToken">A token to cancel the wait.</param>
    /// <returns>Whether the condition held before the timeout.</returns>
    private static Task<bool> WaitUntilAsync(
        Func<bool> condition,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) => WaitUntilAsync(() => Task.FromResult(condition()), timeout, cancellationToken);

    /// <summary>Polls <paramref name="condition"/> until it holds or the timeout elapses.</summary>
    /// <param name="condition">The condition awaited.</param>
    /// <param name="timeout">The longest time to wait.</param>
    /// <param name="cancellationToken">A token to cancel the wait.</param>
    /// <returns>Whether the condition held before the timeout.</returns>
    private static async Task<bool> WaitUntilAsync(
        Func<Task<bool>> condition,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        DateTime deadline = DateTime.UtcNow.Add(timeout);

        while (!await condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                return false;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), cancellationToken);
        }

        return true;
    }
}
