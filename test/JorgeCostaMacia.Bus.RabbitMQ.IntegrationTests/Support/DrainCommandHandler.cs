using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests.Support;

/// <summary>
/// The handler for the stop drain test: it says that it started, then waits for the test to release it, and ignores
/// its token — a handler still running when the host stops.
/// </summary>
public sealed class DrainCommandHandler : CommandHandler<ChaosCommand>
{
    private readonly DrainProbe _probe;

    /// <summary>Takes the probe shared with the test.</summary>
    /// <param name="probe">The probe shared with the test.</param>
    public DrainCommandHandler(DrainProbe probe)
    {
        _probe = probe;
    }

    /// <summary>Signals the start, waits for the release, then counts the delivery as finished.</summary>
    /// <param name="context">The delivery's context.</param>
    /// <param name="cancellationToken">A token to cancel the operation, ignored on purpose.</param>
    public override async Task Handle(
        CommandContext<ChaosCommand> context,
        CancellationToken cancellationToken = default
    )
    {
        _probe.Entered.TrySetResult();

        await _probe.Release.Task;

        Interlocked.Increment(ref _probe.Finished);
    }
}

/// <summary>What the stop drain test and its handler share.</summary>
public sealed class DrainProbe
{
    /// <summary>How many deliveries the handler finished.</summary>
    public int Finished;

    /// <summary>Completes when the handler starts.</summary>
    public TaskCompletionSource Entered { get; }
        = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>The test completes it to let the handler finish.</summary>
    public TaskCompletionSource Release { get; }
        = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
}
