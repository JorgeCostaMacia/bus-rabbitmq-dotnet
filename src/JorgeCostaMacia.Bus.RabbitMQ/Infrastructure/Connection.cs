using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace JorgeCostaMacia.Bus.RabbitMQ.Infrastructure;

/// <summary>
/// The container-owned singleton wrapping the RabbitMQ connection: opens it lazily on first use from
/// the configured <see cref="ConnectionFactory"/> (with automatic recovery), guards the open with a
/// gate so concurrent callers share one connection, and re-opens it if it has dropped. Hands out a
/// fresh channel per request — the connection is shared and thread-safe, the channels are not. Every
/// channel is opened with <b>publisher confirmations</b> on: a publish completes only when the broker
/// has accepted the message, which is what lets the consumers ack an original only after its parked
/// copy truly exists.
/// <para>
/// The wrapper also keeps what the health check reads: whether the last open failed, and whether the
/// broker blocks the connection (a resource alarm), with the broker's reason.
/// </para>
/// </summary>
internal sealed class Connection : Domain.IConnection
{
    private readonly IConnectionFactory _factory;
    private readonly bool _automaticRecovery;
    private readonly ILogger _logger;
    private readonly SemaphoreSlim _gate = new SemaphoreSlim(1, 1);

    private volatile IConnection? _connection;
    private volatile bool _openFailed;
    private volatile string? _blockedReason;
    private bool _disposed;

    /// <summary>Creates the connection wrapper over the configured factory.</summary>
    /// <param name="factory">The RabbitMQ connection factory (host, credentials, vhost, recovery).</param>
    /// <param name="logger">The client logger — connection shutdown/recovery/callback events log through it.</param>
    public Connection(
        ConnectionFactory factory,
        ILogger logger
    ) : this(factory, factory.AutomaticRecoveryEnabled, logger)
    {
    }

    /// <summary>Creates the connection wrapper over any connection factory — the tests' seam.</summary>
    /// <param name="factory">The connection factory.</param>
    /// <param name="automaticRecovery">Whether the factory's connections recover on their own.</param>
    /// <param name="logger">The client logger.</param>
    internal Connection(
        IConnectionFactory factory,
        bool automaticRecovery,
        ILogger logger
    )
    {
        _factory = factory;
        _automaticRecovery = automaticRecovery;
        _logger = logger;
    }

    /// <inheritdoc />
    public async Task<IChannel> CreateChannelAsync(CancellationToken cancellationToken = default)
    {
        IConnection connection = await OpenAsync(cancellationToken);

        // confirmations on: BasicPublishAsync completes when the broker accepts the message, not
        // when the frame hits the socket — the ack protocol of the failure lanes depends on it.
        CreateChannelOptions options = new CreateChannelOptions(
            publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true);

        return await connection.CreateChannelAsync(options, cancellationToken);
    }

    /// <summary>
    /// Whether the wrapped connection is open: a connection never opened yet counts as open (it is
    /// opened lazily on first use, so nothing has needed it), an open one is open, a dropped one
    /// reports <see langword="false"/> while automatic recovery re-establishes it, and so does a failed
    /// open until an open succeeds.
    /// </summary>
    public bool IsOpen => _connection is { } connection ? connection.IsOpen : !_openFailed;

    /// <summary>The broker's reason while it blocks the connection (a resource alarm), otherwise
    /// <see langword="null"/>.</summary>
    public string? BlockedReason => _blockedReason;

    /// <summary>Returns the open connection, opening (or re-opening) it under the gate when needed.</summary>
    private async Task<IConnection> OpenAsync(CancellationToken cancellationToken)
    {
        // one read of the field: a dispose or a reopen can set it to null between two reads.
        if (_connection is { IsOpen: true } open)
        {
            return open;
        }

        await _gate.WaitAsync(cancellationToken);

        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (_connection is { IsOpen: true } reopened)
            {
                return reopened;
            }

            // a dropped connection that automatic recovery is bringing back: replacing it would cancel that
            // recovery and the channels it restores. Its channel request fails until it is back, and the
            // caller's failure lane (nack, retry) covers the gap.
            if (_connection is not null && Recovering(_connection))
            {
                return _connection;
            }

            if (_connection is not null)
            {
                await _connection.DisposeAsync();

                _connection = null;
            }

            IConnection connection;

            try
            {
                connection = await _factory.CreateConnectionAsync(cancellationToken);
            }
            catch (Exception exception)
                when (exception is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                _openFailed = true;

                throw;
            }

            _openFailed = false;
            _blockedReason = null;

            Wire(connection);

            _connection = connection;

            return connection;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// Whether the client's automatic recovery is bringing the dropped connection back — the client's own rule
    /// (RabbitMQ.Client 7.3): a close by the broker other than an access refusal, or a close by the library such as a
    /// lost socket. A close by the application or an access refusal is never recovered, so that connection is
    /// replaced.
    /// </summary>
    /// <param name="connection">The dropped connection.</param>
    private bool Recovering(IConnection connection)
        => _automaticRecovery
            && connection.CloseReason is { } reason
            && ((reason.Initiator is ShutdownInitiator.Peer && reason.ReplyCode != Constants.AccessRefused)
                || reason.Initiator is ShutdownInitiator.Library);

    /// <summary>Routes the connection's client callbacks (shutdown, automatic recovery, blocks, callback exceptions) to
    /// the client logger, and keeps the block's reason for the health check.</summary>
    private void Wire(IConnection connection)
    {
        connection.ConnectionShutdownAsync += (_, args) =>
        {
            _blockedReason = null;

            RabbitLogger.LogShutdown(
                _logger,
                args.ReplyCode,
                args.ReplyText,
                args.Initiator == ShutdownInitiator.Application);

            return Task.CompletedTask;
        };

        connection.RecoverySucceededAsync += (_, _) =>
        {
            RabbitLogger.LogRecovered(_logger);

            return Task.CompletedTask;
        };

        connection.ConnectionRecoveryErrorAsync += (_, args) =>
        {
            RabbitLogger.LogRecoveryError(_logger, args.Exception);

            return Task.CompletedTask;
        };

        connection.ConnectionBlockedAsync += (_, args) =>
        {
            _blockedReason = args.Reason;

            RabbitLogger.LogBlocked(_logger, args.Reason);

            return Task.CompletedTask;
        };

        connection.ConnectionUnblockedAsync += (_, _) =>
        {
            _blockedReason = null;

            RabbitLogger.LogUnblocked(_logger);

            return Task.CompletedTask;
        };

        connection.CallbackExceptionAsync += (_, args) =>
        {
            RabbitLogger.LogCallbackException(_logger, args.Exception);

            return Task.CompletedTask;
        };
    }

    /// <summary>
    /// Closes the shared connection — under the gate, so it cannot race a concurrent open, and a
    /// late caller is rejected as disposed instead of resurrecting the connection. The gate itself
    /// is not disposed: a waiter may still hold it, and an undisposed <see cref="SemaphoreSlim"/>
    /// leaks nothing.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        await _gate.WaitAsync();

        try
        {
            _disposed = true;

            if (_connection is not null)
            {
                await _connection.DisposeAsync();
            }

            _connection = null;
        }
        finally
        {
            _gate.Release();
        }
    }
}
