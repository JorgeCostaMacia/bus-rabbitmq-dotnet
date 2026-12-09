using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using CommandErrorHandlerBase = JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands.Errors.CommandErrorHandlerBase<
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.TestCommand,
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.TestCommandHandler>;
using CommandFaultHandlerBase = JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands.Faults.CommandFaultHandlerBase<
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.TestCommand,
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.TestCommandHandler>;
using EventErrorHandlerBase = JorgeCostaMacia.Bus.RabbitMQ.Domain.Events.Errors.EventErrorHandlerBase<
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.TestEvent,
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.TestEventSubscriber>;
using EventFaultHandlerBase = JorgeCostaMacia.Bus.RabbitMQ.Domain.Events.Faults.EventFaultHandlerBase<
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.TestEvent,
    JorgeCostaMacia.Bus.RabbitMQ.Tests.Support.TestEventSubscriber>;
using IBus = JorgeCostaMacia.Bus.RabbitMQ.Domain.IBus;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests;

public sealed class BusContextTests
{
    private static IConfiguration Configuration(
        bool connection = true,
        string? hostName = "bus",
        string? userName = "user",
        string? password = "pass"
    )
    {
        Dictionary<string, string?> values = new Dictionary<string, string?>();

        if (connection)
        {
            values["Bus:Connection:HostName"] = hostName;
            values["Bus:Connection:UserName"] = userName;
            values["Bus:Connection:Password"] = password;
        }

        return new ConfigurationBuilder().AddInMemoryCollection(values).Build();
    }

    [Fact]
    public void AddBusContext_MissingConnectionSection_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(Configuration(connection: false), _ => { }, _ => { }));

        Assert.Contains("Bus:Connection", exception.Message);
    }

    [Fact]
    public void AddBusContext_MissingHostName_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(Configuration(hostName: null), _ => { }, _ => { }));

        Assert.Contains("HostName", exception.Message);
    }

    [Fact]
    public void AddBusContext_MissingUserName_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(Configuration(userName: null), _ => { }, _ => { }));

        Assert.Contains("UserName", exception.Message);
    }

    [Fact]
    public void AddBusContext_MissingPassword_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(Configuration(password: null), _ => { }, _ => { }));

        Assert.Contains("Password", exception.Message);
    }

    [Fact]
    public void AddBusContext_WithoutAConsumer_RegistersOnlyTheSendSide()
    {
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(Configuration(), _ => { });

        Assert.Contains(services, e => e.ServiceType == typeof(IConnection));
        Assert.Equal(
            ServiceLifetime.Singleton,
            Assert.Single(
                services,
                e => e.ServiceType
                    == typeof(IProducer)).Lifetime);   // one channel per destination, shared by every scope
        Assert.Equal(
            ServiceLifetime.Singleton,
            Assert.Single(services, e => e.ServiceType == typeof(IBus)).Lifetime); // injectable anywhere
        Assert.Single(services, e => e.ServiceType == typeof(IHostedService)); // the topology declarer alone
        Assert.DoesNotContain(services, e => e.ServiceType == typeof(TestCommandHandler));
    }

    [Fact]
    public async Task AddBusContext_TheBus_IsOneInstanceAcrossScopes()
    {
        // a singleton over the shared producer: a handler, a hosted service and a request all get the same bus.
        ServiceCollection services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddBusContext(Configuration(), producer => producer.AddCommand<TestCommand>("orders"));

        await using ServiceProvider provider = services.BuildServiceProvider();

        using (IServiceScope first = provider.CreateScope())
        using (IServiceScope second = provider.CreateScope())
        {
            Assert.Same(
                first.ServiceProvider.GetRequiredService<IBus>(),
                second.ServiceProvider.GetRequiredService<IBus>());
        }
    }

    [Fact]
    public void AddBusContext_Twice_Throws()
    {
        // a second call would register a second connection and a second set of workers.
        ServiceCollection services = new ServiceCollection();
        services.AddBusContext(Configuration(), _ => { });

        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => services.AddBusContext(Configuration(), _ => { }));

        Assert.Equal("AddBusContext is already called; register the bus once.", exception.Message);
    }

    [Fact]
    public void AddCommandHandler_TheSameHandlerTwice_Throws()
    {
        // a second registration would share the first one's keyed error and fault handlers.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer.AddCommand<TestCommand>("orders"),
                consumer => consumer
                    .AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler")
                    .AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler.other")));

        Assert.Contains(nameof(TestCommandHandler), exception.Message);
    }

    [Fact]
    public void AddCommandHandler_ASecondHandlerOfTheSameCommand_Throws()
    {
        // a command is sent to one handler: two queues on its direct exchange would each get a copy.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer.AddCommand<TestCommand>("orders"),
                consumer => consumer
                    .AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler")
                    .AddCommandHandler<TestCommand, OtherCommandHandler>("orders.other.handler")));

        Assert.Contains("one handler", exception.Message);
    }

    [Fact]
    public void AddEventSubscriber_TheSameSubscriberTwice_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer.AddEvent<TestEvent>("orders.created"),
                consumer => consumer
                    .AddEventSubscriber<TestEvent, TestEventSubscriber>("billing.on.orders.created.subscriber")
                    .AddEventSubscriber<TestEvent, TestEventSubscriber>("billing.on.orders.created.other")));

        Assert.Contains(nameof(TestEventSubscriber), exception.Message);
    }

    [Fact]
    public void AddEventSubscriber_TwoSubscribersOfTheSameEvent_RegistersBoth()
    {
        // an event fans out: each subscriber has its own queue and receives its own copy.
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(
            Configuration(),
            producer => producer.AddEvent<TestEvent>("orders.created"),
            consumer => consumer
                .AddEventSubscriber<TestEvent, TestEventSubscriber>("billing.on.orders.created.subscriber")
                .AddEventSubscriber<TestEvent, OtherEventSubscriber>("shipping.on.orders.created.subscriber"));

        Assert.Equal(3, services.Count(e => e.ServiceType == typeof(IHostedService)));
    }

    [Fact]
    public void AddEventSubscriber_OnAQueueAHandlerAlreadyConsumes_Throws()
    {
        // two consumers on one queue would split its deliveries between them.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer.AddCommand<TestCommand>("orders").AddEvent<TestEvent>("orders.created"),
                consumer => consumer
                    .AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler")
                    .AddEventSubscriber<TestEvent, TestEventSubscriber>("orders.handler")));

        Assert.Contains("orders.handler", exception.Message);
    }

    [Fact]
    public void AddCommand_DuplicateType_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer
                    .AddCommand<TestCommand>("orders")
                    .AddCommand<TestCommand>("other"),
                _ => { }));

        Assert.Contains(nameof(TestCommand), exception.Message);
    }

    [Fact]
    public void AddBusContext_ACommandAndAnEventSharingAnExchange_Throws()
    {
        // an exchange cannot be direct (commands) and fanout (events) at once — the broker would
        // reject the second declare, so the misconfiguration must surface at registration.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer
                    .AddCommand<TestCommand>("orders")
                    .AddEvent<TestEvent>("orders"),
                _ => { }));

        Assert.Contains("orders", exception.Message);
        Assert.Contains("cannot share one", exception.Message);
    }

    [Fact]
    public void AddBusContext_TwoCommandsSharingAnExchange_Throws()
    {
        // every message is published with an empty routing key and every queue binds with one, so each handler
        // would receive the other type's messages and deserialize them as its own.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer
                    .AddCommand<TestCommand>("orders")
                    .AddCommand<UnmappedCommand>("orders"),
                _ => { }));

        Assert.Equal(
            $"'orders' is already mapped to '{typeof(TestCommand).FullName}'; "
            + $"'{typeof(UnmappedCommand).FullName}' needs an exchange of its own.",
            exception.Message);
    }

    [Fact]
    public void AddBusContext_TwoEventsSharingAnExchange_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                producer => producer
                    .AddEvent<TestEvent>("orders.created")
                    .AddEvent<OtherEvent>("orders.created"),
                _ => { }));

        Assert.Equal(
            $"'orders.created' is already mapped to '{typeof(TestEvent).FullName}'; "
            + $"'{typeof(OtherEvent).FullName}' needs an exchange of its own.",
            exception.Message);
    }

    [Fact]
    public void AddCommandHandler_WithoutTheCommandMapped_Throws()
    {
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                _ => { },
                consumer => consumer.AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler")));

        Assert.Contains(nameof(TestCommand), exception.Message);
    }

    [Fact]
    public void AddCommandHandler_ForAMappedCommand_RegistersTheHandlerAndItsWorker()
    {
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(
            Configuration(),
            producer => producer.AddCommand<TestCommand>("orders"),
            consumer => consumer.AddCommandHandler<TestCommand, TestCommandHandler>("orders.handler"));

        ServiceDescriptor handler = Assert.Single(services, e => e.ServiceType == typeof(TestCommandHandler));
        Assert.Equal(ServiceLifetime.Scoped, handler.Lifetime);
        Assert.Equal(
            2,
            services.Count(
                e => e.ServiceType
                    == typeof(IHostedService)));   // the consumer worker + the producer topology declarer

        ServiceDescriptor errorHandler = Assert.Single(services, e => e.ServiceType == typeof(CommandErrorHandlerBase));
        Assert.Equal(ServiceLifetime.Scoped, errorHandler.Lifetime);
        ServiceDescriptor faultHandler = Assert.Single(services, e => e.ServiceType == typeof(CommandFaultHandlerBase));
        Assert.Equal(ServiceLifetime.Scoped, faultHandler.Lifetime);
    }

    [Fact]
    public void AddEventSubscriber_ForAMappedEvent_RegistersTheSubscriberAndItsWorker()
    {
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(
            Configuration(),
            producer => producer.AddEvent<TestEvent>("orders.created"),
            consumer => consumer.AddEventSubscriber<TestEvent, TestEventSubscriber>(
                "billing.on.orders.created.subscriber"));

        Assert.Single(services, e => e.ServiceType == typeof(TestEventSubscriber));
        Assert.Equal(
            2,
            services.Count(
                e => e.ServiceType
                    == typeof(IHostedService)));   // the consumer worker + the producer topology declarer

        ServiceDescriptor errorHandler = Assert.Single(services, e => e.ServiceType == typeof(EventErrorHandlerBase));
        Assert.Equal(ServiceLifetime.Scoped, errorHandler.Lifetime);
        ServiceDescriptor faultHandler = Assert.Single(services, e => e.ServiceType == typeof(EventFaultHandlerBase));
        Assert.Equal(ServiceLifetime.Scoped, faultHandler.Lifetime);
    }

    [Fact]
    public void AddEventSubscriber_TheFaultHandlerRegistration_BuildsAFaultHandler()
    {
        // the factory runs only when a delivery breaks, so it is resolved here over the producer and a logger.
        ServiceCollection services = new ServiceCollection();

        services.AddBusContext(
            Configuration(),
            producer => producer.AddEvent<TestEvent>("orders.created"),
            consumer => consumer.AddEventSubscriber<TestEvent, TestEventSubscriber>(
                "billing.on.orders.created.subscriber"));

        ServiceDescriptor faultHandler = Assert.Single(services, e => e.ServiceType == typeof(EventFaultHandlerBase));
        ServiceCollection dependencies = new ServiceCollection();
        dependencies.AddSingleton<IProducer>(new ProducerFake());
        dependencies.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));

        using (ServiceProvider provider = dependencies.BuildServiceProvider())
        {
            Assert.IsAssignableFrom<EventFaultHandlerBase>(faultHandler.ImplementationFactory!(provider));
        }
    }

    [Fact]
    public void AddEventSubscriber_WithoutTheEventMapped_Throws()
    {
        // the mirror of the command case: subscribing to an event nobody mapped to an exchange is a
        // wiring mistake, and the message names the type so it is obvious which map is missing an entry.
        InvalidOperationException exception = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddBusContext(
                Configuration(),
                _ => { },
                consumer => consumer.AddEventSubscriber<TestEvent, TestEventSubscriber>(
                    "billing.on.orders.created.subscriber")));

        Assert.Contains(nameof(TestEvent), exception.Message);
    }
}
