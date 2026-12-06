using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Quartz;

namespace JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.Tests;

public sealed class RetryContextTests
{
    [Fact]
    public void AddRetryContext_OnAnEmptyCollection_RegistersTheQuartzRetrySchedulerAsSingleton()
    {
        ServiceCollection services = new ServiceCollection();

        services.AddRetryContext();

        ServiceDescriptor scheduler = Assert.Single(
            services,
            descriptor => descriptor.ServiceType == typeof(IRetryScheduler));
        Assert.Equal(typeof(RetryScheduler), scheduler.ImplementationType);
        Assert.Equal(ServiceLifetime.Singleton, scheduler.Lifetime);
    }

    [Fact]
    public void AddRetryContext_WithoutQuartz_FailsTheHostStart()
    {
        // the host resolves every hosted service before it starts any, so no consumer takes a delivery whose
        // retry could not be parked.
        ServiceCollection services = new ServiceCollection();
        services.AddRetryContext();

        using (ServiceProvider provider = services.BuildServiceProvider())
        {
            InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
                () => provider.GetServices<IHostedService>().ToList());

            Assert.Contains("AddQuartz", exception.Message);
        }
    }

    [Fact]
    public void AddRetryContext_WithQuartz_StartsTheHost()
    {
        ServiceCollection services = new ServiceCollection();
        services.AddSingleton<ISchedulerFactory>(QuartzSchedulerBuilder.Create().Build());
        services.AddRetryContext();

        using (ServiceProvider provider = services.BuildServiceProvider())
        {
            Assert.IsType<RetrySchedulerCheck>(Assert.Single(provider.GetServices<IHostedService>()));
        }
    }
}
