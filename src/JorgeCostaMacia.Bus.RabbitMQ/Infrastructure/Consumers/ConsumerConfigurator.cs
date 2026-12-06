using System.Collections.Immutable;
using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands.Errors;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands.Faults;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Events;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Events.Errors;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Events.Faults;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.RabbitMQ.Infrastructure.Consumers;

/// <summary>
/// The consume side of the bus's configuration: registers the service's handlers
/// (<see cref="AddCommandHandler{TCommand, TCommandHandler}"/> /
/// <see cref="AddEventSubscriber{TEvent, TEventSubscriber}"/>) — each with its own hosted consumer and
/// the framework's error and fault handlers wired in. The consumer binds its queue to the message's
/// exchange (a command's <c>direct</c>, an event's <c>fanout</c>); its <c>.error</c> / <c>.fault</c>
/// park queues are not declared up front — they are born lazily on the first park. It reads (never writes) the routing
/// map the
/// <see cref="Producers.ProducerConfigurator"/> owns to resolve each handler's exchange by type. The
/// shared connection is bound once elsewhere.
/// <para>
/// A registration that would collide throws at once: a queue has one consumer, a command has one
/// handler, and a handler is registered once for its message. An event may have many subscribers,
/// each on its own queue.
/// </para>
/// </summary>
public sealed class ConsumerConfigurator
{
    private const ushort DefaultPrefetchCount = 10;

    private readonly IServiceCollection _services;
    private readonly IReadOnlyDictionary<Type, string> _messages;
    private readonly HashSet<string> _queues = new HashSet<string>(StringComparer.Ordinal);
    private readonly HashSet<Type> _commands = new HashSet<Type>();
    private readonly HashSet<(Type Message, Type Handler)> _handlers = new HashSet<(Type Message, Type Handler)>();

    /// <summary>Takes the service collection and the routing map to resolve exchanges.</summary>
    /// <param name="services">The service collection.</param>
    /// <param name="messages">The type → exchange routing map the producer side owns.</param>
    internal ConsumerConfigurator(
        IServiceCollection services,
        IReadOnlyDictionary<Type, string> messages
    )
    {
        _services = services;
        _messages = messages;
    }

    /// <summary>Registers a command handler (scoped, one per delivery), its error and fault handlers, and its hosted
    /// consumer on the queue.</summary>
    /// <typeparam name="TCommand">The command type consumed.</typeparam>
    /// <typeparam name="TCommandHandler">The handler type.</typeparam>
    /// <param name="queue">The queue this handler consumes, bound to the command's exchange.</param>
    /// <param name="retryIntervals">Delays before each retry when handling fails (one entry per attempt, <c>00:00</c>
    /// re-publishes to the exchange immediately), or <see langword="null"/> for the default (none).</param>
    /// <param name="retryExcludeExceptionTypes">Exceptions excluded from retry, or <see langword="null"/> for
    /// none.</param>
    /// <param name="prefetchCount">The maximum unacked messages delivered before waiting for acks.</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    /// <exception cref="InvalidOperationException">The command is not mapped to an exchange, the handler is
    /// already registered for it, the command already has a handler, or another handler consumes the
    /// queue.</exception>
    public ConsumerConfigurator AddCommandHandler<TCommand, TCommandHandler>(
        string queue,
        ImmutableList<TimeSpan>? retryIntervals = null,
        ImmutableList<Type>? retryExcludeExceptionTypes = null,
        ushort prefetchCount = DefaultPrefetchCount
    )
        where TCommand : Command
        where TCommandHandler : CommandHandler<TCommand>
    {
        string exchange = Exchange<TCommand>();
        ImmutableList<TimeSpan> intervals = retryIntervals ?? ConsumerWorkerDefaults.RetryIntervals;
        ImmutableList<Type> excludes = retryExcludeExceptionTypes ?? ConsumerWorkerDefaults.RetryExcludeExceptionTypes;

        Unique<TCommand, TCommandHandler>(queue);

        if (_commands.Contains(typeof(TCommand)))
        {
            throw new InvalidOperationException(
                $"'{typeof(TCommand).FullName}' already has a handler; a command has one handler.");
        }

        Register<TCommand, TCommandHandler>(queue);
        _commands.Add(typeof(TCommand));

        _services.AddScoped<TCommandHandler>();

        _services.AddScoped<CommandErrorHandlerBase<TCommand, TCommandHandler>>(provider =>
            new Commands.CommandErrorHandler<TCommand, TCommandHandler>(
                provider.GetRequiredService<IProducer>(),
                provider.GetService<IRetryScheduler>(),
                provider.GetRequiredService<ILogger<Commands.CommandErrorHandler<TCommand, TCommandHandler>>>(),
                exchange,
                queue,
                intervals,
                excludes));

        _services.AddScoped<CommandFaultHandlerBase<TCommand, TCommandHandler>>(provider =>
            new Commands.CommandFaultHandler<TCommand, TCommandHandler>(
                provider.GetRequiredService<IProducer>(),
                provider.GetRequiredService<ILogger<Commands.CommandFaultHandler<TCommand, TCommandHandler>>>(),
                queue));

        _services.AddSingleton<IHostedService>(provider => new Commands.CommandWorker<TCommand, TCommandHandler>(
            provider.GetRequiredService<IConsumerChannelFactory>(),
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<ILogger<Commands.CommandWorker<TCommand, TCommandHandler>>>(),
            exchange,
            queue,
            prefetchCount));

        return this;
    }

    /// <summary>Registers an event subscriber (scoped, one per delivery), its error and fault handlers, and its hosted
    /// consumer on the queue.</summary>
    /// <typeparam name="TEvent">The event type consumed.</typeparam>
    /// <typeparam name="TEventSubscriber">The subscriber type.</typeparam>
    /// <param name="queue">The queue this subscriber consumes, bound to the event's exchange.</param>
    /// <param name="retryIntervals">Delays before each retry when handling fails (one entry per attempt, <c>00:00</c>
    /// re-publishes to the exchange immediately), or <see langword="null"/> for the default (none).</param>
    /// <param name="retryExcludeExceptionTypes">Exceptions excluded from retry, or <see langword="null"/> for
    /// none.</param>
    /// <param name="prefetchCount">The maximum unacked messages delivered before waiting for acks.</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    /// <exception cref="InvalidOperationException">The event is not mapped to an exchange, the subscriber is
    /// already registered for it, or another handler consumes the queue.</exception>
    public ConsumerConfigurator AddEventSubscriber<TEvent, TEventSubscriber>(
        string queue,
        ImmutableList<TimeSpan>? retryIntervals = null,
        ImmutableList<Type>? retryExcludeExceptionTypes = null,
        ushort prefetchCount = DefaultPrefetchCount
    )
        where TEvent : Event
        where TEventSubscriber : EventSubscriber<TEvent>
    {
        string exchange = Exchange<TEvent>();
        ImmutableList<TimeSpan> intervals = retryIntervals ?? ConsumerWorkerDefaults.RetryIntervals;
        ImmutableList<Type> excludes = retryExcludeExceptionTypes ?? ConsumerWorkerDefaults.RetryExcludeExceptionTypes;

        Unique<TEvent, TEventSubscriber>(queue);
        Register<TEvent, TEventSubscriber>(queue);

        _services.AddScoped<TEventSubscriber>();

        _services.AddScoped<EventErrorHandlerBase<TEvent, TEventSubscriber>>(provider =>
            new Events.EventErrorHandler<TEvent, TEventSubscriber>(
                provider.GetRequiredService<IProducer>(),
                provider.GetService<IRetryScheduler>(),
                provider.GetRequiredService<ILogger<Events.EventErrorHandler<TEvent, TEventSubscriber>>>(),
                exchange,
                queue,
                intervals,
                excludes));

        _services.AddScoped<EventFaultHandlerBase<TEvent, TEventSubscriber>>(provider =>
            new Events.EventFaultHandler<TEvent, TEventSubscriber>(
                provider.GetRequiredService<IProducer>(),
                provider.GetRequiredService<ILogger<Events.EventFaultHandler<TEvent, TEventSubscriber>>>(),
                queue));

        _services.AddSingleton<IHostedService>(provider => new Events.EventWorker<TEvent, TEventSubscriber>(
            provider.GetRequiredService<IConsumerChannelFactory>(),
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<ILogger<Events.EventWorker<TEvent, TEventSubscriber>>>(),
            exchange,
            queue,
            prefetchCount));

        return this;
    }

    /// <summary>Throws when the handler is already registered for the message, or another handler consumes the
    /// queue: the second registration would share the first one's error and fault handlers, or take half of its
    /// deliveries.</summary>
    private void Unique<TMessage, THandler>(string queue)
    {
        if (_handlers.Contains((typeof(TMessage), typeof(THandler))))
        {
            throw new InvalidOperationException(
                $"'{typeof(THandler).FullName}' is already registered for '{typeof(TMessage).FullName}'.");
        }

        if (_queues.Contains(queue))
        {
            throw new InvalidOperationException($"Queue '{queue}' is already consumed by another handler.");
        }
    }

    /// <summary>Records a registration that passed <see cref="Unique{TMessage, THandler}"/>.</summary>
    private void Register<TMessage, THandler>(string queue)
    {
        _handlers.Add((typeof(TMessage), typeof(THandler)));
        _queues.Add(queue);
    }

    /// <summary>Resolves the exchange a message type was mapped to on the producer side.</summary>
    private string Exchange<TMessage>()
        => _messages.TryGetValue(typeof(TMessage), out string? exchange)
            ? exchange
            : throw new InvalidOperationException(
                $"'{typeof(TMessage).FullName}' is not mapped to an exchange; map it with AddCommand/AddEvent first.");
}
