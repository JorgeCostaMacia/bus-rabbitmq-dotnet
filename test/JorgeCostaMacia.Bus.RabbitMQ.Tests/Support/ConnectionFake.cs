using RabbitMQ.Client;
using IConnection = JorgeCostaMacia.Bus.RabbitMQ.Domain.IConnection;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;

/// <summary>In-memory double of the shared connection — hands out a new <see cref="ChannelFake"/> per request, as the
/// real connection does: the first one is the channel the test gives, the next ones are fresh fakes.</summary>
internal sealed class ConnectionFake : IConnection
{
    private readonly ChannelFake _first;

    /// <summary>Creates the fake over the first channel it hands out.</summary>
    /// <param name="channel">The channel the first <see cref="CreateChannelAsync"/> returns.</param>
    public ConnectionFake(ChannelFake channel)
    {
        _first = channel;
    }

    /// <summary>Every channel handed out, in order.</summary>
    public List<ChannelFake> Channels { get; } = new List<ChannelFake>();

    /// <summary>How many channels were requested from the connection.</summary>
    public int Created => Channels.Count;

    /// <summary>Whether the connection reports open — settable, the health check's seam; defaults to open.</summary>
    public bool IsOpen { get; set; } = true;

    /// <summary>The broker's block reason — settable; defaults to not blocked.</summary>
    public string? BlockedReason { get; set; }

    /// <inheritdoc />
    public Task<IChannel> CreateChannelAsync(CancellationToken cancellationToken = default)
    {
        ChannelFake channel = Channels.Count == 0 ? _first : new ChannelFake();

        Channels.Add(channel);

        return Task.FromResult<IChannel>(channel);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
