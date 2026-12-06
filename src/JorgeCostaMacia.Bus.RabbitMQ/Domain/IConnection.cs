using RabbitMQ.Client;

namespace JorgeCostaMacia.Bus.RabbitMQ.Domain;

/// <summary>
/// The bus's single, long-lived RabbitMQ connection, shared across the application — a connection is
/// thread-safe and meant to be reused, so it is a container-owned singleton opened lazily on first
/// use. It hands out <see cref="IChannel"/> channels on demand, each one owned by its caller: the
/// singleton producer keeps one per destination, and each consumer worker one of its own.
/// </summary>
internal interface IConnection : IAsyncDisposable
{
    /// <summary>Opens a new channel on the shared connection.</summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    Task<IChannel> CreateChannelAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Whether the wrapped connection is open — a connection never opened yet counts as open (it is
    /// opened lazily on first use), while a dropped one reports <see langword="false"/> until
    /// automatic recovery re-establishes it, and so does a failed open until an open succeeds.
    /// </summary>
    bool IsOpen { get; }

    /// <summary>The broker's reason while it blocks the connection (a resource alarm), otherwise
    /// <see langword="null"/>.</summary>
    string? BlockedReason { get; }
}
