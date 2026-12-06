using JorgeCostaMacia.Bus.RabbitMQ.Domain;

namespace JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.Tests.Support;

/// <summary>In-memory outbound gate capturing every produced message — the seam the retry job re-produces
/// through.</summary>
internal sealed class ProducerFake : IProducer
{
    public List<(
        string Exchange,
        string RoutingKey,
        byte[] Body,
        IReadOnlyDictionary<string, string> Headers)> Produced
    { get; }
        = new List<(string Exchange, string RoutingKey, byte[] Body, IReadOnlyDictionary<string, string> Headers)>();

    /// <summary>When set, every produce throws it — the broker-down seam.</summary>
    public Exception? Failure { get; set; }

    /// <summary>The <c>mandatory</c> flag of each produce in <see cref="Produced"/>, in the same order.</summary>
    public List<bool> Mandatory { get; } = new List<bool>();

    /// <summary>Runs inside each produce, after it is recorded — the seam to act while the job runs.</summary>
    public Action? OnProduce { get; set; }

    /// <summary>The token of each produce call, failed ones included.</summary>
    public List<CancellationToken> Tokens { get; } = new List<CancellationToken>();

    public Task Park(
        string queue,
        ReadOnlyMemory<byte> body,
        IReadOnlyDictionary<string, string> headers,
        CancellationToken cancellationToken = default
    ) => throw new NotImplementedException();

    public Task Produce(
        string exchange,
        string routingKey,
        bool mandatory,
        ReadOnlyMemory<byte> body,
        IReadOnlyDictionary<string, string> headers,
        CancellationToken cancellationToken = default
    )
    {
        Tokens.Add(cancellationToken);

        if (Failure is not null)
        {
            throw Failure;
        }

        Produced.Add((exchange, routingKey, body.ToArray(), headers));
        Mandatory.Add(mandatory);
        OnProduce?.Invoke();

        return Task.CompletedTask;
    }
}
