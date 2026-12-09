using JorgeCostaMacia.Bus.RabbitMQ.Domain;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;

/// <summary>
/// In-memory outbound gate capturing every published message (exchange, routing key, body and headers),
/// with an optional failure to throw — enough surface for the bus and the consumer failure policy.
/// </summary>
internal sealed class ProducerFake : IProducer
{
    /// <summary>The publishes handed to <see cref="Produce"/>, in order.</summary>
    public List<(
        string Exchange,
        string RoutingKey,
        byte[] Body,
        IReadOnlyDictionary<string, string> Headers)> Produced
    { get; }
        = new List<(string Exchange, string RoutingKey, byte[] Body, IReadOnlyDictionary<string, string> Headers)>();

    /// <summary>An exception to fail every publish with, or <see langword="null"/> to succeed.</summary>
    public Exception? Failure { get; set; }

    /// <summary>The <c>mandatory</c> flag of each publish in <see cref="Produced"/>, in the same order.</summary>
    public List<bool> Mandatory { get; } = new List<bool>();

    /// <summary>Runs before the first publish — a test starts the worker's stop here, mid-delivery.</summary>
    public Func<Task>? Stop { get; set; }

    /// <summary>The stop that <see cref="Stop"/> started, for the test to await.</summary>
    public Task? Stopping { get; private set; }

    public Task Produce(
        string exchange,
        string routingKey,
        bool mandatory,
        ReadOnlyMemory<byte> body,
        IReadOnlyDictionary<string, string> headers,
        CancellationToken cancellationToken = default
    )
    {
        if (Stop is not null && Stopping is null)
        {
            Stopping = Stop();
        }

        // a canceled or faulted task, never a synchronous throw — the real producer is asynchronous.
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled(cancellationToken);
        }

        if (Failure is not null)
        {
            return Task.FromException(Failure);
        }

        Produced.Add((exchange, routingKey, body.ToArray(), headers));
        Mandatory.Add(mandatory);

        return Task.CompletedTask;
    }

    public Task Park(
        string queue,
        ReadOnlyMemory<byte> body,
        IReadOnlyDictionary<string, string> headers,
        CancellationToken cancellationToken = default
    ) => Produce(string.Empty, queue, false, body, headers, cancellationToken);
}
