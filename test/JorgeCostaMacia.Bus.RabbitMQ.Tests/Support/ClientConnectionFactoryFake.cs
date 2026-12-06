using RabbitMQ.Client;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;

/// <summary>
/// In-memory double of the client's connection factory: each open hands out a new
/// <see cref="ClientConnectionFake"/>, or fails with <see cref="Failure"/>. Only the plain open is in reach.
/// </summary>
internal sealed class ClientConnectionFactoryFake : IConnectionFactory
{
    /// <summary>The connections opened, in order.</summary>
    public List<ClientConnectionFake> Opened { get; } = new List<ClientConnectionFake>();

    /// <summary>An exception to fail every open with, or <see langword="null"/> to succeed.</summary>
    public Exception? Failure { get; set; }

    public Task<IConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<IConnection>(cancellationToken);
        }

        if (Failure is not null)
        {
            return Task.FromException<IConnection>(Failure);
        }

        ClientConnectionFake connection = new ClientConnectionFake();

        Opened.Add(connection);

        return Task.FromResult<IConnection>(connection);
    }

    public Task<IConnection> CreateConnectionAsync(
        string clientProvidedName,
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException();

    public Task<IConnection> CreateConnectionAsync(
        IEnumerable<string> hostnames,
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException();

    public Task<IConnection> CreateConnectionAsync(
        IEnumerable<string> hostnames,
        string clientProvidedName,
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException();

    public Task<IConnection> CreateConnectionAsync(
        IEnumerable<AmqpTcpEndpoint> endpoints,
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException();

    public Task<IConnection> CreateConnectionAsync(
        IEnumerable<AmqpTcpEndpoint> endpoints,
        string clientProvidedName,
        CancellationToken cancellationToken = default
    ) => throw new NotSupportedException();

    public IAuthMechanismFactory? AuthMechanismFactory(IEnumerable<string> mechanismNames)
        => throw new NotSupportedException();

    public IDictionary<string, object?> ClientProperties { get; set; } = new Dictionary<string, object?>();

    public string? ClientProvidedName { get; set; }

    public ushort ConsumerDispatchConcurrency { get; set; }

    public TimeSpan ContinuationTimeout { get; set; }

    public ICredentialsProvider? CredentialsProvider { get; set; }

    public TimeSpan HandshakeContinuationTimeout { get; set; }

    public string Password { get; set; } = string.Empty;

    public ushort RequestedChannelMax { get; set; }

    public uint RequestedFrameMax { get; set; }

    public TimeSpan RequestedHeartbeat { get; set; }

    public Uri Uri { get; set; } = new Uri("amqp://localhost");

    public string UserName { get; set; } = string.Empty;

    public string VirtualHost { get; set; } = string.Empty;
}
