namespace JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.IntegrationTests;

/// <summary>
/// The longest time an integration test runs. A test that hangs fails with its name after it, and the run goes on,
/// so the CI log names the test instead of the job ending at its own time limit with no log.
/// </summary>
internal static class TestTimeout
{
    /// <summary>Three minutes: above the longest wait of a test, 60 seconds, so that wait fails first with its own message.</summary>
    public const int Milliseconds = 180000;
}
