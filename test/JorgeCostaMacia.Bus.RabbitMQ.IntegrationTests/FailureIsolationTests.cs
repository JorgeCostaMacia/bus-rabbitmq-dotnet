using System.Collections.Immutable;
using System.Text;
using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests;

/// <summary>
/// Chaos test for the failure isolation of each message: one sequence of sends mixes good commands with
/// poison ones (a handler that throws), and the bus must handle <b>every</b> good command while isolating
/// each poison one to <c>{queue}.error</c> — a failing message never stalls nor drops the good messages
/// around it ("if one fails, the other 999 still go through"). The good count is awaited through a shared
/// probe; the poison isolation is read back straight from the broker: every poison command is parked.
/// </summary>
[Trait("Category", "Integration")]
public sealed class FailureIsolationTests : IClassFixture<RabbitMqFixture>
{
    private const string Exchange = "failure-isolation-integration-tests";
    private const string Queue = "failure-isolation-integration-tests.handler";
    private const string ErrorQueue = Queue + ".error";
    private const int Good = 100;
    private const int PoisonEvery = 30;

    private readonly RabbitMqFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running RabbitMQ container.</param>
    public FailureIsolationTests(RabbitMqFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>Every good command of a sequence is handled and every poison command is parked, without a failure
    /// stalling the others.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_GoodAndPoisonCommandsMixed_HandlesEveryGoodOneAndParksEveryPoisonOneWithoutStalling()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();
        IsolationProbe probe = new IsolationProbe();
        List<string> poison = new List<string>();

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<IsolationCommand>(Exchange),
            // A single 00:00 rung: a poison command fails, is re-published immediately, fails again, and
            // parks to .error — without blocking the good commands.
            consumer => consumer.AddCommandHandler<IsolationCommand, IsolationCommandHandler>(
                Queue,
                retryIntervals: ImmutableList.Create(TimeSpan.Zero)));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        await using IConnection connection = await Broker.ConnectAsync(configuration, cancellationToken);

        try
        {
            probe.Expect(Good);

            using (IServiceScope scope = host.Services.CreateScope())
            {
                IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();

                // Interleave poison commands among the good ones, so a poison command sits in the middle of the
                // sequence and we prove it neither stalls nor drops the good commands that follow it.
                for (int index = 0; index < Good; index++)
                {
                    if (index % PoisonEvery == 0)
                    {
                        string payload = $"poison-{index}";
                        poison.Add(payload);

                        await bus.Send(new IsolationCommand(payload), cancellationToken);
                    }

                    await bus.Send(new IsolationCommand($"good-{index}"), cancellationToken);
                }
            }

            // The invariant: every good command is handled even though poison commands fail between them.
            Task completed = await Task.WhenAny(
                probe.AllGoodHandled,
                Task.Delay(TimeSpan.FromSeconds(180), cancellationToken));
            Assert.True(
                completed == probe.AllGoodHandled,
                $"Only {probe.GoodHandled} of {Good} good commands were handled within 180 seconds: "
                + "a poison command stalled or dropped the others.");

            // And the poison is isolated, not silently lost: every poison command landed on the error lane.
            IReadOnlyList<BasicGetResult> parked = await Broker.WaitForMessagesAsync(
                connection,
                ErrorQueue,
                poison.Count,
                TimeSpan.FromSeconds(90),
                cancellationToken);

            foreach (string payload in poison)
            {
                // The parked error's body carries the failed command, so its payload names the poison command.
                bool found = parked.Any(
                    message => Encoding.UTF8.GetString(message.Body.Span)
                        .Contains($"\"{payload}\"", StringComparison.Ordinal));

                Assert.True(
                    found,
                    $"The poison command '{payload}' was not parked to '{ErrorQueue}' ({parked.Count} parked).");
            }
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }
}
