using JorgeCostaMacia.Bus.RabbitMQ.Domain.Commands;
using JorgeCostaMacia.Bus.RabbitMQ.Domain.Events;
using RabbitMQ.Client;

namespace JorgeCostaMacia.Bus.RabbitMQ.Infrastructure.Producers;

/// <summary>
/// The send side of the bus's configuration: maps each message this service sends, publishes or consumes to its
/// exchange (<see cref="AddCommand{TCommand}"/> / <see cref="AddEvent{TEvent}"/>). It owns the
/// type → exchange routing map — the single source of truth for a message's exchange — which the bus
/// reads to publish and the consumer side reads to bind its queues. The connection is shared (bound
/// once from <c>Bus:Connection</c>), so it is not configured here.
/// </summary>
public sealed class ProducerConfigurator
{
    private readonly Dictionary<Type, string> _messages = new Dictionary<Type, string>();
    private readonly Dictionary<string, string> _exchanges = new Dictionary<string, string>();
    private readonly Dictionary<string, Type> _types = new Dictionary<string, Type>();

    /// <summary>Creates an empty configurator.</summary>
    internal ProducerConfigurator() { }

    /// <summary>The type → exchange routing map the bus publishes through and the consumers bind from.</summary>
    internal IReadOnlyDictionary<Type, string> Messages => _messages;

    /// <summary>The exchange → kind (direct/fanout) map the startup topology declarer creates.</summary>
    internal IReadOnlyDictionary<string, string> Exchanges => _exchanges;

    /// <summary>Maps a command this service sends to its exchange.</summary>
    /// <typeparam name="TCommand">The command type.</typeparam>
    /// <param name="exchange">The exchange the command is sent to.</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    /// <exception cref="InvalidOperationException">
    /// <typeparamref name="TCommand"/> is already mapped, or <paramref name="exchange"/> already carries another
    /// message type.
    /// </exception>
    public ProducerConfigurator AddCommand<TCommand>(string exchange)
        where TCommand : Command
    {
        Register(typeof(TCommand), exchange, ExchangeType.Direct);

        return this;
    }

    /// <summary>Maps an event this service publishes to its exchange.</summary>
    /// <typeparam name="TEvent">The event type.</typeparam>
    /// <param name="exchange">The exchange the event is published to.</param>
    /// <returns>The same configurator, to allow method chaining.</returns>
    /// <exception cref="InvalidOperationException">
    /// <typeparamref name="TEvent"/> is already mapped, or <paramref name="exchange"/> already carries another
    /// message type.
    /// </exception>
    public ProducerConfigurator AddEvent<TEvent>(string exchange)
        where TEvent : Event
    {
        Register(typeof(TEvent), exchange, ExchangeType.Fanout);

        return this;
    }

    /// <summary>
    /// Maps the message to its exchange and records the exchange's kind for the startup declarer. Every check runs
    /// before a map changes. An exchange cannot be a command's (direct) and an event's (fanout) at once: the broker
    /// would reject the second declare. And an exchange carries one message type: every message is published with
    /// an empty routing key and every queue binds with one, so a second type would reach the handlers of the first.
    /// </summary>
    private void Register(
        Type message,
        string exchange,
        string exchangeType
    )
    {
        if (_messages.ContainsKey(message))
        {
            throw new InvalidOperationException($"'{message.FullName}' is already mapped to an exchange.");
        }

        if (_exchanges.TryGetValue(exchange, out string? registered) && registered != exchangeType)
        {
            throw new InvalidOperationException(
                $"'{exchange}' is already mapped as a '{registered}' exchange; commands (direct) and events (fanout) cannot share one.");
        }

        if (_types.TryGetValue(exchange, out Type? taken))
        {
            throw new InvalidOperationException(
                $"'{exchange}' is already mapped to '{taken.FullName}'; "
                + $"'{message.FullName}' needs an exchange of its own.");
        }

        _messages.Add(message, exchange);
        _types.Add(exchange, message);
        _exchanges[exchange] = exchangeType;
    }
}
