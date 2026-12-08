namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests;

/// <summary>
/// The longest time an integration test runs. A test that hangs fails with its name after it, and the run goes on,
/// so the CI log names the test instead of the job ending at its own time limit with no log.
/// </summary>
internal static class TestTimeout
{
    /// <summary>Eight minutes: above the waits of the broker outage test, which add up to under seven minutes, so a wait fails first with its own message.</summary>
    public const int Milliseconds = 480000;
}
