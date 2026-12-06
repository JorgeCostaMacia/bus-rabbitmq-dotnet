using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using RabbitMQ.Client.Events;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;

/// <summary>
/// In-memory inbound gate driving the push consumer deterministically: it captures the callback the
/// worker registers on <see cref="ConsumeAsync"/> and, on <see cref="DeliverAsync"/>, invokes it as the
/// broker would — so a test can push a delivery, await its full processing, and assert. Records the
/// acks and nacks (the ack decision), the consumed queue and the dispose. Serves as its own
/// <see cref="IConsumerChannelFactory"/>, handing itself to the worker first and then the channels of the
/// <see cref="Next"/> chain — the resurrection's replacements.
/// </summary>
internal sealed class ConsumerChannelFake : IConsumerChannel, IConsumerChannelFactory
{
    private Func<BasicDeliverEventArgs, Task>? _onReceived;
    private Func<ShutdownEventArgs?, Task>? _onClosed;

    /// <summary>Whether the channel reports open — flips to false when <see cref="CloseAsync"/> kills it; a test flips
    /// it back to fake the client's automatic recovery reviving it.</summary>
    public bool IsOpen { get; set; } = true;

    /// <summary>The channel the factory hands out on the calls after the first — the resurrection's replacement. Unset,
    /// the factory keeps handing out this fake.</summary>
    public ConsumerChannelFake? Next { get; set; }

    /// <summary>How many channels the factory handed out.</summary>
    public int Created { get; private set; }

    /// <summary>Whether the worker declared its topology on start.</summary>
    public bool Declared { get; private set; }

    /// <summary>The queue the worker subscribed to.</summary>
    public string? ConsumedQueue { get; private set; }

    /// <summary>Whether the worker disposed the channel on stop.</summary>
    public bool Disposed { get; private set; }

    /// <summary>The delivery tags acked by the worker, in order.</summary>
    public List<ulong> Acked { get; } = new List<ulong>();

    /// <summary>The token of each ack and nack, in order.</summary>
    public List<CancellationToken> SettleTokens { get; } = new List<CancellationToken>();

    /// <summary>The (delivery tag, requeue) nacks by the worker, in order.</summary>
    public List<(ulong DeliveryTag, bool Requeue)> Nacked { get; } = new List<(ulong DeliveryTag, bool Requeue)>();

    /// <summary>When set, every declare on this channel throws it — the failed resurrection attempt's seam.</summary>
    public Exception? DeclareFailure { get; set; }

    /// <inheritdoc />
    public Task<IConsumerChannel> CreateAsync(CancellationToken cancellationToken = default)
    {
        Created++;

        // the n-th call hands out the n-th channel of the Next chain, the last one repeating.
        ConsumerChannelFake channel = this;

        for (int index = 1; index < Created && channel.Next is not null; index++)
        {
            channel = channel.Next;
        }

        return Task.FromResult<IConsumerChannel>(channel);
    }

    /// <inheritdoc />
    public Task DeclareAsync(
        string exchange,
        string exchangeType,
        string queue,
        ushort prefetchCount,
        CancellationToken cancellationToken = default
    )
    {
        if (DeclareFailure is not null)
        {
            return Task.FromException(DeclareFailure);
        }

        Declared = true;

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task ConsumeAsync(
        string queue,
        Func<BasicDeliverEventArgs, Task> onReceived,
        Func<ShutdownEventArgs?, Task> onClosed,
        CancellationToken cancellationToken = default
    )
    {
        ConsumedQueue = queue;
        _onReceived = onReceived;
        _onClosed = onClosed;

        return Task.CompletedTask;
    }

    /// <summary>When set, every ack throws it — the broker-drop-at-ack seam.</summary>
    public Exception? AckFailure { get; set; }

    /// <inheritdoc />
    public Task AckAsync(
        ulong deliveryTag,
        CancellationToken cancellationToken = default
    )
    {
        SettleTokens.Add(cancellationToken);

        if (AckFailure is not null)
        {
            throw AckFailure;
        }

        Acked.Add(deliveryTag);

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task NackAsync(
        ulong deliveryTag,
        bool requeue,
        CancellationToken cancellationToken = default
    )
    {
        SettleTokens.Add(cancellationToken);
        Nacked.Add((deliveryTag, requeue));

        return Task.CompletedTask;
    }

    /// <summary>When set, the dispose waits for this task — a channel that does not close in time.</summary>
    public Task? DisposeDelay { get; set; }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        Disposed = true;

        return DisposeDelay is null ? ValueTask.CompletedTask : new ValueTask(DisposeDelay);
    }

    /// <summary>Drives a delivery into the worker's registered push callback, as the broker would, and awaits its full
    /// processing.</summary>
    /// <param name="args">The delivery to push.</param>
    public Task DeliverAsync(BasicDeliverEventArgs args) => _onReceived?.Invoke(args) ?? Task.CompletedTask;

    /// <summary>
    /// Kills the consumer under the worker, as the broker would, driving the registered death
    /// observer. A shutdown reason closes the channel too; a consumer cancellation (<see langword="null"/>,
    /// e.g. its queue deleted) leaves the channel open but deaf — the real broker semantics.
    /// </summary>
    /// <param name="reason">The shutdown reason, or <see langword="null"/> for a consumer cancellation without
    /// one.</param>
    /// <param name="recovered">Whether the client's automatic recovery has already reopened the channel when the
    /// worker looks at it: the channel stays open.</param>
    public Task CloseAsync(
        ShutdownEventArgs? reason = null,
        bool recovered = false
    )
    {
        if (reason is not null && !recovered)
        {
            IsOpen = false;
        }

        return _onClosed?.Invoke(reason) ?? Task.CompletedTask;
    }
}
