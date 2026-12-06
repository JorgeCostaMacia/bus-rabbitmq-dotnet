using JorgeCostaMacia.Bus.RabbitMQ.Infrastructure;
using JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;
using Microsoft.Extensions.Logging.Abstractions;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Infrastructure;

/// <summary>
/// The connection wrapper over a fake client factory: when it opens, keeps or replaces the client's connection, and
/// what it tells the health check. The client's own recovery needs a broker and belongs to the integration suite.
/// </summary>
public sealed class ConnectionTests
{
    private readonly ClientConnectionFactoryFake _factory = new ClientConnectionFactoryFake();

    private Connection Sut(bool automaticRecovery = true)
        => new Connection(_factory, automaticRecovery, NullLogger.Instance);

    [Fact]
    public void IsOpen_BeforeAnythingHasConnected_IsTrue()
    {
        // the connection is opened lazily on first use, so a process that has not produced or consumed
        // yet has no connection at all — and that must read as healthy. Answering false here would make
        // every pod fail its readiness probe until the first message moved, which for a consumer-only
        // service could be a long time.
        Connection connection = new Connection(new ConnectionFactory(), NullLogger.Instance);

        Assert.True(connection.IsOpen);
    }

    [Fact]
    public async Task IsOpen_AfterAFailedFirstOpen_IsFalseUntilAnOpenSucceeds()
    {
        // a broker that refuses the first open is a failure the health check must see, not an untouched connection.
        _factory.Failure = new BrokerUnreachableException(new IOException("refused"));
        Connection sut = Sut();

        await Assert.ThrowsAsync<BrokerUnreachableException>(
            () => sut.CreateChannelAsync(TestContext.Current.CancellationToken));

        Assert.False(sut.IsOpen);

        _factory.Failure = null;
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);

        Assert.True(sut.IsOpen);
    }

    [Fact]
    public async Task IsOpen_AnOpenCanceledByTheCaller_StaysTrue()
    {
        // a caller that gave up is no failure of the broker.
        Connection sut = Sut();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => sut.CreateChannelAsync(new CancellationToken(canceled: true)));

        Assert.True(sut.IsOpen);
    }

    [Fact]
    public async Task IsOpen_AfterADrop_IsFalse()
    {
        Connection sut = Sut();
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);

        await _factory.Opened[0].Drop(ShutdownInitiator.Library);

        Assert.False(sut.IsOpen);
    }

    [Fact]
    public async Task CreateChannelAsync_Twice_OpensOneConnection()
    {
        Connection sut = Sut();

        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);

        ClientConnectionFake connection = Assert.Single(_factory.Opened);
        Assert.Equal(2, connection.Channels.Count);
    }

    [Theory]
    [InlineData(ShutdownInitiator.Library, Constants.ConnectionForced)]
    [InlineData(ShutdownInitiator.Peer, Constants.ConnectionForced)]
    public async Task CreateChannelAsync_AfterADropThatRecovers_KeepsTheConnection(
        ShutdownInitiator initiator,
        ushort replyCode
    )
    {
        // replacing a connection that automatic recovery is bringing back would cancel that recovery and the
        // channels it restores: the request goes to the dropped connection, and fails until it is back.
        Connection sut = Sut();
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);

        await _factory.Opened[0].Drop(initiator, replyCode);
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);

        ClientConnectionFake connection = Assert.Single(_factory.Opened);
        Assert.False(connection.Disposed);
    }

    [Theory]
    [InlineData(ShutdownInitiator.Application, Constants.ReplySuccess, true)]
    [InlineData(ShutdownInitiator.Peer, Constants.AccessRefused, true)]
    [InlineData(ShutdownInitiator.Library, Constants.ConnectionForced, false)]
    public async Task CreateChannelAsync_AfterADropThatDoesNotRecover_ReplacesTheConnection(
        ShutdownInitiator initiator,
        ushort replyCode,
        bool automaticRecovery
    )
    {
        // an application close or an access refusal is never recovered, and nothing is with recovery off.
        Connection sut = Sut(automaticRecovery);
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);

        await _factory.Opened[0].Drop(initiator, replyCode);
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);

        Assert.Equal(2, _factory.Opened.Count);
        Assert.True(_factory.Opened[0].Disposed);
        Assert.Single(_factory.Opened[1].Channels);
        Assert.True(sut.IsOpen);
    }

    [Fact]
    public async Task CreateChannelAsync_AfterDispose_Throws()
    {
        Connection sut = Sut();
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);

        await sut.DisposeAsync();

        Assert.True(_factory.Opened[0].Disposed);
        await Assert.ThrowsAsync<ObjectDisposedException>(
            () => sut.CreateChannelAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task BlockedReason_WhileTheBrokerBlocks_IsTheBrokersReason()
    {
        Connection sut = Sut();
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);

        await _factory.Opened[0].Block("low on memory");

        Assert.Equal("low on memory", sut.BlockedReason);

        await _factory.Opened[0].Unblock();

        Assert.Null(sut.BlockedReason);
    }

    [Fact]
    public async Task BlockedReason_AfterADrop_IsCleared()
    {
        // a recovered connection that the broker still blocks gets the block again.
        Connection sut = Sut();
        await sut.CreateChannelAsync(TestContext.Current.CancellationToken);
        await _factory.Opened[0].Block("low on memory");

        await _factory.Opened[0].Drop(ShutdownInitiator.Library);

        Assert.Null(sut.BlockedReason);
    }
}
