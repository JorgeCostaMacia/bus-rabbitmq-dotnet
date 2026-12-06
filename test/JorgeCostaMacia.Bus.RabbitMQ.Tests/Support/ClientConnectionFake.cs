using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;

/// <summary>
/// In-memory double of the client's connection, for the bus's connection wrapper: its state is settable, it records
/// its channels and its disposal, and it raises the shutdown and block events the wrapper listens to. Everything
/// else is out of reach.
/// </summary>
internal sealed class ClientConnectionFake : IConnection
{
    /// <summary>Whether the connection is open — settable; defaults to open.</summary>
    public bool IsOpen { get; set; } = true;

    /// <summary>Why the connection closed — settable; <see langword="null"/> while open.</summary>
    public ShutdownEventArgs? CloseReason { get; set; }

    /// <summary>The channels opened on the connection.</summary>
    public List<ChannelFake> Channels { get; } = new List<ChannelFake>();

    /// <summary>Whether the connection was disposed.</summary>
    public bool Disposed { get; private set; }

    /// <summary>
    /// Drops the connection as <paramref name="initiator"/> would, with <paramref name="replyCode"/>.
    /// </summary>
    /// <param name="initiator">Who closed the connection.</param>
    /// <param name="replyCode">The AMQP reply code of the close.</param>
    public async Task Drop(
        ShutdownInitiator initiator,
        ushort replyCode = Constants.ConnectionForced
    )
    {
        IsOpen = false;
        CloseReason = new ShutdownEventArgs(initiator, replyCode, "dropped");

        if (ConnectionShutdownAsync is not null)
        {
            await ConnectionShutdownAsync(this, CloseReason);
        }
    }

    /// <summary>Raises the broker's block.</summary>
    /// <param name="reason">The broker's reason.</param>
    public async Task Block(string reason)
    {
        if (ConnectionBlockedAsync is not null)
        {
            await ConnectionBlockedAsync(this, new ConnectionBlockedEventArgs(reason));
        }
    }

    /// <summary>Raises the broker's unblock.</summary>
    public async Task Unblock()
    {
        if (ConnectionUnblockedAsync is not null)
        {
            await ConnectionUnblockedAsync(this, AsyncEventArgs.Empty);
        }
    }

    public event AsyncEventHandler<ShutdownEventArgs>? ConnectionShutdownAsync;

    public event AsyncEventHandler<ConnectionBlockedEventArgs>? ConnectionBlockedAsync;

    public event AsyncEventHandler<AsyncEventArgs>? ConnectionUnblockedAsync;

    public event AsyncEventHandler<CallbackExceptionEventArgs> CallbackExceptionAsync
    {
        add { }
        remove { }
    }

    public event AsyncEventHandler<ConnectionRecoveryErrorEventArgs> ConnectionRecoveryErrorAsync
    {
        add { }
        remove { }
    }

    public event AsyncEventHandler<AsyncEventArgs> RecoverySucceededAsync
    {
        add { }
        remove { }
    }

    public event AsyncEventHandler<ConsumerTagChangedAfterRecoveryEventArgs> ConsumerTagChangeAfterRecoveryAsync
    {
        add { }
        remove { }
    }

    public event AsyncEventHandler<QueueNameChangedAfterRecoveryEventArgs> QueueNameChangedAfterRecoveryAsync
    {
        add { }
        remove { }
    }

    public event AsyncEventHandler<RecoveringConsumerEventArgs> RecoveringConsumerAsync
    {
        add { }
        remove { }
    }

    public Task<IChannel> CreateChannelAsync(
        CreateChannelOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        ChannelFake channel = new ChannelFake();

        Channels.Add(channel);

        return Task.FromResult<IChannel>(channel);
    }

    public ValueTask DisposeAsync()
    {
        Disposed = true;

        return ValueTask.CompletedTask;
    }

    public void Dispose() => Disposed = true;

    public ushort ChannelMax => throw new NotSupportedException();

    public IDictionary<string, object?> ClientProperties => throw new NotSupportedException();

    public string? ClientProvidedName => throw new NotSupportedException();

    public AmqpTcpEndpoint Endpoint => throw new NotSupportedException();

    public uint FrameMax => throw new NotSupportedException();

    public TimeSpan Heartbeat => throw new NotSupportedException();

    public IProtocol Protocol => throw new NotSupportedException();

    public IDictionary<string, object?>? ServerProperties => throw new NotSupportedException();

    public IEnumerable<ShutdownReportEntry> ShutdownReport => throw new NotSupportedException();

    public int LocalPort => throw new NotSupportedException();

    public int RemotePort => throw new NotSupportedException();

    public Task CloseAsync(
        ushort reasonCode,
        string reasonText,
        TimeSpan timeout,
        bool abort,
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException();

    public Task UpdateSecretAsync(
        string newSecret,
        string reason,
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException();
}
