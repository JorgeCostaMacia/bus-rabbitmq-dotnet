using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;

/// <summary>Command handler double — records the command it received and optionally fails, to drive the handler's
/// success and error paths.</summary>
internal sealed class RecordingCommandHandler : CommandHandler<TestCommand>
{
    /// <summary>The command handed to the handler, or <see langword="null"/> if it never ran.</summary>
    public TestCommand? Received { get; private set; }

    /// <summary>An exception to fail with, or <see langword="null"/> to succeed.</summary>
    public Exception? Failure { get; set; }

    /// <summary>When set, the handler waits for it, and ignores its token — a handler still running when the host
    /// stops.</summary>
    public Task? Release { get; set; }

    /// <summary>Completes when the handler starts.</summary>
    public TaskCompletionSource Entered { get; }
        = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>The token the handler received.</summary>
    public CancellationToken Token { get; private set; }

    public override async Task Handle(
        CommandContext<TestCommand> context,
        CancellationToken cancellationToken = default
    )
    {
        Received = context.Message;
        Token = cancellationToken;
        Entered.TrySetResult();

        if (Release is not null)
        {
            await Release;
        }

        if (Failure is not null)
        {
            throw Failure;
        }
    }
}
