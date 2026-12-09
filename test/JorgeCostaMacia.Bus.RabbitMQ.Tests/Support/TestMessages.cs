using System.Collections.Immutable;
using System.Text.Json.Serialization;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Events;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Support;

/// <summary>Command used across the tests — the serializer's constructor on top, the convenient one below.</summary>
internal sealed record TestCommand : Command
{
    public string Name { get; init; }

    [JsonConstructor]
    public TestCommand(
        Guid aggregateId,
        Guid aggregateCorrelationId,
        DateTime aggregateOccurredAt,
        ImmutableList<string> aggregateConsumers,
        string name
    ) : base(aggregateId, aggregateCorrelationId, aggregateOccurredAt, aggregateConsumers)
    {
        Name = name;
    }

    public TestCommand(
        string name,
        Guid? aggregateId = null,
        Guid? aggregateCorrelationId = null,
        DateTime? aggregateOccurredAt = null,
        IEnumerable<string>? aggregateConsumers = null
    ) : base(aggregateId, aggregateCorrelationId, aggregateOccurredAt, aggregateConsumers)
    {
        Name = name;
    }
}

/// <summary>A generic command: its type name carries a type argument.</summary>
internal sealed record GenericCommand<TValue> : Command
{
    public TValue Value { get; init; }

    public GenericCommand(TValue value) : base(null, null, null, null)
    {
        Value = value;
    }
}

/// <summary>A command that the tests leave unmapped, except to share an exchange with <see cref="TestCommand"/>.</summary>
internal sealed record UnmappedCommand : Command
{
    public UnmappedCommand() : base(null, null, null, null)
    {
    }
}

/// <summary>A second event, to share an exchange with <see cref="TestEvent"/>.</summary>
internal sealed record OtherEvent : Event
{
    public OtherEvent() : base(null, null, null, null)
    {
    }
}

/// <summary>Event used across the tests — the serializer's constructor on top, the convenient one below.</summary>
internal sealed record TestEvent : Event
{
    public string Name { get; init; }

    [JsonConstructor]
    public TestEvent(
        Guid aggregateId,
        Guid aggregateCorrelationId,
        DateTime aggregateOccurredAt,
        ImmutableList<string> aggregateConsumers,
        string name
    ) : base(aggregateId, aggregateCorrelationId, aggregateOccurredAt, aggregateConsumers)
    {
        Name = name;
    }

    public TestEvent(
        string name,
        Guid? aggregateId = null,
        Guid? aggregateCorrelationId = null,
        DateTime? aggregateOccurredAt = null,
        IEnumerable<string>? aggregateConsumers = null
    ) : base(aggregateId, aggregateCorrelationId, aggregateOccurredAt, aggregateConsumers)
    {
        Name = name;
    }
}

/// <summary>No-op handler used to exercise the configurator registrations.</summary>
internal sealed class TestCommandHandler : CommandHandler<TestCommand>
{
    public override Task Handle(
        CommandContext<TestCommand> context,
        CancellationToken cancellationToken = default
    ) => Task.CompletedTask;
}

/// <summary>No-op subscriber used to exercise the configurator registrations.</summary>
internal sealed class TestEventSubscriber : EventSubscriber<TestEvent>
{
    public override Task Handle(
        EventContext<TestEvent> context,
        CancellationToken cancellationToken = default
    ) => Task.CompletedTask;
}

/// <summary>A second handler of <see cref="TestCommand"/>: a command has one handler, so registering it as well
/// throws.</summary>
internal sealed class OtherCommandHandler : CommandHandler<TestCommand>
{
    public override Task Handle(
        CommandContext<TestCommand> context,
        CancellationToken cancellationToken = default
    ) => Task.CompletedTask;
}

/// <summary>A second subscriber of <see cref="TestEvent"/>: an event may have many, each on its own queue.</summary>
internal sealed class OtherEventSubscriber : EventSubscriber<TestEvent>
{
    public override Task Handle(
        EventContext<TestEvent> context,
        CancellationToken cancellationToken = default
    ) => Task.CompletedTask;
}
