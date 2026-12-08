using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests;

/// <summary>
/// The stop drains the deliveries in flight: a handler that ignores its token and finishes after the stop began is
/// acked before the channel closes, so the broker does not deliver the message again.
/// </summary>
[Trait("Category", "Integration")]
public sealed class StopDrainTests : IClassFixture<RabbitMqFixture>
{
    private const string Exchange = "stop-drain-integration-tests";
    private const string Queue = "stop-drain-integration-tests.handler";

    private readonly RabbitMqFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running RabbitMQ container.</param>
    public StopDrainTests(RabbitMqFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>A handler that finishes after the stop began is acked: the queue is empty afterwards.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task StopAsync_AHandlerThatFinishesAfterTheStopBegan_IsAcked()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        IConfiguration configuration = _fixture.BuildConfiguration();
        DrainProbe probe = new DrainProbe();

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddBusContext(
            configuration,
            producer => producer.AddCommand<ChaosCommand>(Exchange),
            consumer => consumer.AddCommandHandler<ChaosCommand, DrainCommandHandler>(Queue));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        await host.Services.GetRequiredService<IBus>().Send(new ChaosCommand("drain"), cancellationToken);
        await probe.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);

        Task stopping = host.StopAsync(cancellationToken);

        // the stop has begun and waits for the delivery: give it time to reach the wait, then release the handler.
        await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
        Assert.False(stopping.IsCompleted);

        probe.Release.SetResult();
        await stopping.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);

        Assert.Equal(1, probe.Finished);

        await using IConnection connection = await Broker.ConnectAsync(configuration, cancellationToken);
        await using IChannel channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);
        QueueDeclareOk queue = await channel.QueueDeclarePassiveAsync(Queue, cancellationToken);

        Assert.Equal(0u, queue.MessageCount);
    }
}
