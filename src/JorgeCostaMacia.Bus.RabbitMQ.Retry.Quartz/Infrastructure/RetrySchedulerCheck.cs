using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Quartz;

namespace JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.Infrastructure;

/// <summary>
/// Fails the host start when the application registered the retry scheduler but not Quartz. The check
/// runs in the constructor: the host resolves every hosted service before it starts any, so no consumer
/// takes a delivery whose retry could not be parked.
/// </summary>
internal sealed class RetrySchedulerCheck : IHostedService
{
    /// <summary>Checks that the Quartz scheduler factory resolves.</summary>
    /// <param name="services">The application's service provider.</param>
    /// <exception cref="InvalidOperationException">The application did not register Quartz.</exception>
    public RetrySchedulerCheck(IServiceProvider services)
    {
        if (services.GetService<ISchedulerFactory>() is null)
        {
            throw new InvalidOperationException(
                $"'{nameof(RetryContext.AddRetryContext)}' needs Quartz: "
                + "register it with 'AddQuartz' and a persistent store.");
        }
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
