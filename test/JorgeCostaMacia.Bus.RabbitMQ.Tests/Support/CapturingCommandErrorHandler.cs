using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands.Errors;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;

/// <summary>
/// Error handler double that captures the context it receives and, when <see cref="WaitForStop"/> is set,
/// waits until its token is cancelled — drives the arrived body and the token of a stop.
/// </summary>
internal sealed class CapturingCommandErrorHandler : CommandErrorHandlerBase<TestCommand, RecordingCommandHandler>
{
    private readonly TaskCompletionSource _entered
        = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Waits for the token to be cancelled instead of returning at once.</summary>
    public bool WaitForStop { get; set; }

    /// <summary>The context the handler received, or <see langword="null"/> if it never ran.</summary>
    public CommandErrorContext<TestCommand>? Context { get; private set; }

    /// <summary>Completes when the handler starts.</summary>
    public Task Entered => _entered.Task;

    /// <summary>The token the handler received.</summary>
    public CancellationToken Token { get; private set; }

    public override async Task Handle(
        CommandErrorContext<TestCommand> context,
        CancellationToken cancellationToken = default
    )
    {
        Context = context;
        Token = cancellationToken;
        _entered.SetResult();

        if (WaitForStop)
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }
    }
}
