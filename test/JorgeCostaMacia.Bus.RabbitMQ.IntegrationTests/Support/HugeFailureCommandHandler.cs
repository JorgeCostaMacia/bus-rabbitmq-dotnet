using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests.Support;

/// <summary>
/// A handler for <see cref="ParkingCommand"/> that always throws with a message larger than the AMQP frame
/// (128 KiB by default): without the cut, the error header would close the whole connection.
/// </summary>
public sealed class HugeFailureCommandHandler : CommandHandler<ParkingCommand>
{
    /// <summary>The length of the exception message.</summary>
    public const int MessageLength = 200_000;

    /// <summary>Always throws with a message of <see cref="MessageLength"/> characters.</summary>
    /// <param name="context">The delivery's context.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public override Task Handle(
        CommandContext<ParkingCommand> context,
        CancellationToken cancellationToken = default
    ) => throw new InvalidOperationException(new string('x', MessageLength));
}
