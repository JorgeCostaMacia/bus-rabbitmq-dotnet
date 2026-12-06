using JorgeCostaMacia.Bus.RabbitMQ.Infrastructure.Consumers;
using JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Infrastructure.Consumers;

/// <summary>
/// The inbound gate's death signal: the client raises the consumer's unregistration on every channel shutdown too,
/// so the worker must hear a shutdown once, with its reason, and a broker cancel once, without one.
/// </summary>
public sealed class ConsumerChannelTests
{
    private readonly ChannelFake _channel = new ChannelFake();
    private readonly List<ShutdownEventArgs?> _closed = new List<ShutdownEventArgs?>();

    private async Task<ConsumerChannel> Consuming()
    {
        ConsumerChannel sut = new ConsumerChannel(_channel);

        await sut.ConsumeAsync(
            "orders.handler",
            _ => Task.CompletedTask,
            reason =>
            {
                _closed.Add(reason);

                return Task.CompletedTask;
            },
            TestContext.Current.CancellationToken);

        return sut;
    }

    [Fact]
    public async Task ConsumeAsync_TheBrokerCancelsTheConsumer_SignalsOnceWithoutAReason()
    {
        // the queue was deleted: the channel stays open, and only the unregistration says the consumer is gone.
        await Consuming();

        await _channel.Consumer!.HandleBasicConsumeOkAsync("consumer-tag", TestContext.Current.CancellationToken);
        await _channel.Consumer.HandleBasicCancelAsync("consumer-tag", TestContext.Current.CancellationToken);

        Assert.Null(Assert.Single(_closed));
    }

    [Fact]
    public async Task ConsumeAsync_TheChannelShutsDown_SignalsOnceWithTheReason()
    {
        // the unregistration that the shutdown also raises is not a second death.
        ShutdownEventArgs reason = new ShutdownEventArgs(ShutdownInitiator.Peer, 404, "NOT_FOUND");
        await Consuming();
        await _channel.Consumer!.HandleBasicConsumeOkAsync("consumer-tag", TestContext.Current.CancellationToken);

        await _channel.ShutdownAsync(reason);

        Assert.Same(reason, Assert.Single(_closed));
    }
}
