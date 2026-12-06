using JorgeCostaMacia.Bus.RabbitMQ.Domain;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;

/// <summary>In-memory retry scheduler capturing every parked retry, with an optional failure to throw.</summary>
internal sealed class RetrySchedulerFake : IRetryScheduler
{
    public List<(
        string Exchange,
        string Queue,
        byte[] Body,
        IReadOnlyDictionary<string, string> Headers,
        DateTime ScheduledAt)> Scheduled
    { get; }
        = new List<(
            string Exchange,
            string Queue,
            byte[] Body,
            IReadOnlyDictionary<string, string> Headers,
            DateTime ScheduledAt)>();

    public Exception? Failure { get; set; }

    /// <summary>The <c>mandatory</c> flag of each retry in <see cref="Scheduled"/>, in the same order.</summary>
    public List<bool> Mandatory { get; } = new List<bool>();

    public Task Schedule(
        string exchange,
        string queue,
        bool mandatory,
        ReadOnlyMemory<byte> body,
        IReadOnlyDictionary<string, string> headers,
        DateTime scheduledAt,
        CancellationToken cancellationToken
    )
    {
        // a faulted task, never a synchronous throw — the real scheduler is asynchronous.
        if (Failure is not null)
        {
            return Task.FromException(Failure);
        }

        Scheduled.Add((exchange, queue, body.ToArray(), headers, scheduledAt));
        Mandatory.Add(mandatory);

        return Task.CompletedTask;
    }
}
