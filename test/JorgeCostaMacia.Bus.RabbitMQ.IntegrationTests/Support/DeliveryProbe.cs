using System.Collections.Concurrent;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests.Support;

/// <summary>
/// Shared counter for the at-least-once delivery test: the handler calls <see cref="Record"/> on every
/// delivery with the message's payload and its message id. <see cref="Received"/> counts every delivery,
/// <see cref="Deliveries"/> counts the deliveries of one payload, and <see cref="MessageIds"/> counts the
/// distinct message ids seen — one per send, because the bus stamps a new message id on each send. It does
/// no deduplication: the test observes what the bus delivers. Registered as a singleton so the consumer
/// and the test share it.
/// </summary>
public sealed class DeliveryProbe
{
    private readonly ConcurrentDictionary<string, int> _deliveries = new ConcurrentDictionary<string, int>();
    private readonly ConcurrentDictionary<Guid, byte> _messageIds = new ConcurrentDictionary<Guid, byte>();
    private long _received;

    /// <summary>Every delivery counted, redeliveries included.</summary>
    public long Received => Interlocked.Read(ref _received);

    /// <summary>The number of distinct message ids delivered.</summary>
    public int MessageIds => _messageIds.Count;

    /// <summary>The number of deliveries of <paramref name="payload"/>.</summary>
    /// <param name="payload">The payload of the sent command.</param>
    /// <returns>The deliveries of that payload, <c>0</c> when none arrived.</returns>
    public int Deliveries(string payload) => _deliveries.TryGetValue(payload, out int count) ? count : 0;

    /// <summary>Counts one delivery.</summary>
    /// <param name="payload">The delivered command's payload.</param>
    /// <param name="messageId">The delivered message's id.</param>
    public void Record(
        string payload,
        Guid messageId
    )
    {
        _deliveries.AddOrUpdate(payload, 1, (_, count) => count + 1);
        _messageIds.TryAdd(messageId, 0);
        Interlocked.Increment(ref _received);
    }
}
