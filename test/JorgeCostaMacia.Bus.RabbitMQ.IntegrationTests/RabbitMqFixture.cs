using System.Globalization;
using DotNet.Testcontainers.Containers;
using Microsoft.Extensions.Configuration;
using Testcontainers.RabbitMq;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests;

/// <summary>
/// The shared RabbitMQ broker for the integration suite: boots one ephemeral, plain-AMQP
/// <see cref="RabbitMqContainer"/> from a pinned image, exposes its mapped endpoint, and disposes
/// it (stop + remove) when the fixture tears down. Shared across a test class as an
/// <see cref="IClassFixture{TFixture}"/> so the broker starts once, not once per test.
/// </summary>
public sealed class RabbitMqFixture : IAsyncLifetime
{
    private const string RabbitMqImage = "rabbitmq:4.0-management";

    private readonly RabbitMqContainer _container = new RabbitMqBuilder(RabbitMqImage)
        .Build();

    /// <summary>Starts the container, pulling the image on first use.</summary>
    public ValueTask InitializeAsync()
        => new ValueTask(_container.StartAsync(TestContext.Current.CancellationToken));

    /// <summary>Stops and removes the container.</summary>
    public ValueTask DisposeAsync()
        => _container.DisposeAsync();

    /// <summary>
    /// Makes the broker close every client connection (<c>rabbitmqctl close_all_connections</c>, run inside
    /// the container). The broker closes each one with <c>CONNECTION_FORCED</c>, so the client sees a close by
    /// the peer and its automatic recovery reconnects. The broker keeps running on the same mapped port. The
    /// chaos test uses this for a real connection drop mid-load, which a short Docker pause cannot cause: the
    /// heartbeat is longer than the pause, so the connection never drops.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public async Task CloseClientConnectionsAsync(CancellationToken cancellationToken)
    {
        ExecResult result = await _container.ExecAsync(
            new List<string> { "rabbitmqctl", "close_all_connections", "--global", "integration test outage" },
            cancellationToken);

        if (result.ExitCode != 0)
        {
            throw new InvalidOperationException(
                $"rabbitmqctl close_all_connections failed with exit code {result.ExitCode}: {result.Stderr}");
        }
    }

    /// <summary>
    /// Builds the bus configuration for the running container's <c>Bus:Connection</c> section: the
    /// mapped plain-AMQP endpoint and the module's provisioned credentials, with <c>Ssl</c> forced
    /// <see langword="false"/> — the container speaks plain AMQP while the bus defaults to TLS on
    /// 5671, so the integration config must disable TLS and point at the mapped 5672.
    /// </summary>
    /// <returns>An in-memory configuration carrying the <c>Bus:Connection</c> keys.</returns>
    public IConfiguration BuildConfiguration()
    {
        // GetConnectionString() reflects whatever user/password the module provisioned (a custom,
        // non-loopback-restricted user — never the loopback-only 'guest'), so parse it rather than
        // hard-coding credentials.
        Uri uri = new Uri(_container.GetConnectionString());
        string[] userInfo = uri.UserInfo.Split(':');

        Dictionary<string, string?> settings = new Dictionary<string, string?>()
        {
            ["Bus:Connection:HostName"] = _container.Hostname,
            ["Bus:Connection:UserName"] = userInfo[0],
            ["Bus:Connection:Password"] = userInfo[1],
            ["Bus:Connection:Ssl"] = "false",
            ["Bus:Connection:Port"] = _container.GetMappedPublicPort(5672).ToString(CultureInfo.InvariantCulture)
        };

        return new ConfigurationBuilder()
            .AddInMemoryCollection(settings)
            .Build();
    }
}
