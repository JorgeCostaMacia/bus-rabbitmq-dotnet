using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests.Support;

/// <summary>
/// The handler for the at-least-once delivery test: it counts every delivery on the shared
/// <see cref="DeliveryProbe"/> with the command's payload and the message id the bus stamped on the send.
/// </summary>
public sealed class DeliveryCommandHandler : CommandHandler<ChaosCommand>
{
    private readonly DeliveryProbe _probe;

    /// <summary>Takes the shared delivery counter.</summary>
    /// <param name="probe">The counter shared with the test.</param>
    public DeliveryCommandHandler(DeliveryProbe probe)
    {
        _probe = probe;
    }

    /// <summary>Counts the delivery on the probe.</summary>
    /// <param name="context">The delivery's context.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public override Task Handle(
        CommandContext<ChaosCommand> context,
        CancellationToken cancellationToken = default
    )
    {
        _probe.Record(context.Message.Payload, context.MessageId);

        return Task.CompletedTask;
    }
}
