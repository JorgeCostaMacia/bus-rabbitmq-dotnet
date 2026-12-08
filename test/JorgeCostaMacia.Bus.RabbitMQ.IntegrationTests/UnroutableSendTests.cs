using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client.Exceptions;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests;

/// <summary>
/// A command has exactly one consumer. Without <c>mandatory</c>, the broker confirms a command that no queue
/// receives and then drops it, so the send succeeds and the command is lost. The bus sends every command
/// mandatory: a send that no queue receives throws.
/// </summary>
[Trait("Category", "Integration")]
public sealed class UnroutableSendTests : IClassFixture<RabbitMqFixture>
{
    private readonly RabbitMqFixture _fixture;

    /// <summary>Takes the shared broker fixture.</summary>
    /// <param name="fixture">The running RabbitMQ container.</param>
    public UnroutableSendTests(RabbitMqFixture fixture)
    {
        _fixture = fixture;
    }

    /// <summary>A command sent to an exchange with no bound queue throws a returned publish.</summary>
    [Fact(Timeout = TestTimeout.Milliseconds)]
    public async Task Send_ToAnExchangeWithNoQueue_Throws()
    {
        CancellationToken cancellationToken = TestContext.Current.CancellationToken;
        string exchange = "unroutable-send-integration-tests-" + Guid.NewGuid().ToString("N");

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Services.AddBusContext(
            _fixture.BuildConfiguration(),
            producer => producer.AddCommand<ParkingCommand>(exchange));

        using IHost host = builder.Build();
        await host.StartAsync(cancellationToken);

        try
        {
            using IServiceScope scope = host.Services.CreateScope();
            IBus bus = scope.ServiceProvider.GetRequiredService<IBus>();

            await Assert.ThrowsAsync<PublishReturnException>(
                () => bus.Send(new ParkingCommand("nobody-receives-this"), cancellationToken));
        }
        finally
        {
            await host.StopAsync(cancellationToken);
        }
    }
}
