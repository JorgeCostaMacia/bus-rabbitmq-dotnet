using System.Collections.Immutable;
using System.Globalization;

namespace JorgeCostaMacia.Bus.RabbitMQ.Domain;

/// <summary>
/// The header hub — the <c>jcm-</c>-prefixed header keys that carry the message envelope, which keys
/// travel as Guids/ints, how a value is rendered to its canonical header text (<see cref="ToHeader(string)"/>
/// and overloads), and how a key is re-stamped (<see cref="Restamp"/>). The RabbitMQ wire carries a
/// <c>string → string</c> table: every header travels as canonical text — Guids in their dashed "D"
/// form, ints as invariant digits, dates as ISO round-trip — so the whole envelope is human-readable in
/// the management UI, and the typed materialization happens at the reading boundary on <see cref="Transport"/>.
/// </summary>
internal static class TransportHeaders
{
    /// <summary>The common prefix shared by every envelope header key.</summary>
    public const string Prefix = "jcm-";

    public const string MessageId = Prefix + "message-id";
    public const string MessageType = Prefix + "message-type";
    public const string MessageDestinationAddress = Prefix + "message-destination-address";
    public const string MessageOriginAddress = Prefix + "message-origin-address";
    public const string MessageOccurredAt = Prefix + "message-occurred-at";
    public const string ConversationId = Prefix + "conversation-id";
    public const string ConversationAddress = Prefix + "conversation-address";
    public const string ConversationOccurredAt = Prefix + "conversation-occurred-at";
    public const string AggregateId = Prefix + "aggregate-id";
    public const string AggregateCorrelationId = Prefix + "aggregate-correlation-id";
    public const string AggregateOccurredAt = Prefix + "aggregate-occurred-at";
    public const string AggregateConsumers = Prefix + "aggregate-consumers";
    public const string RetryCount = Prefix + "retry-count";
    public const string ErrorType = Prefix + "error-type";
    public const string ErrorMessage = Prefix + "error-message";
    public const string ErrorGroupId = Prefix + "error-group-id";
    public const string ErrorOccurredAt = Prefix + "error-occurred-at";
    public const string HostMachineName = Prefix + "host-machine-name";
    public const string HostAssembly = Prefix + "host-assembly";
    public const string HostAssemblyVersion = Prefix + "host-assembly-version";
    public const string HostFrameworkVersion = Prefix + "host-framework-version";
    public const string HostBusVersion = Prefix + "host-bus-version";
    public const string HostOperatingSystemVersion = Prefix + "host-operating-system-version";

    /// <summary>The keys whose canonical text is a dashed <see cref="Guid"/> — the reader materializes them back with
    /// <c>Guid.TryParse</c>.</summary>
    public static readonly ImmutableList<string> GuidHeaders = ImmutableList.Create(
        MessageId,
        ConversationId,
        AggregateId,
        AggregateCorrelationId);

    /// <summary>The keys whose canonical text is invariant integer digits (the resilience counter).</summary>
    public static readonly ImmutableList<string> IntHeaders = ImmutableList.Create(RetryCount);

    /// <summary>The keys of the failure that a park stamps (<see cref="StampError"/>).</summary>
    public static readonly ImmutableList<string> ErrorHeaders = ImmutableList.Create(
        ErrorType,
        ErrorMessage,
        ErrorGroupId,
        ErrorOccurredAt);

    /// <summary>Renders a text value to its header text (itself).</summary>
    public static string ToHeader(string value) => value;

    /// <summary>Renders a <see cref="Guid"/> to its header text (the canonical dashed "D" form).</summary>
    public static string ToHeader(Guid value) => value.ToString();

    /// <summary>Renders an integer to its header text (invariant decimal digits).</summary>
    public static string ToHeader(int value) => value.ToString(CultureInfo.InvariantCulture);

    /// <summary>Renders a string list to its header text (comma-joined).</summary>
    public static string ToHeader(IEnumerable<string> values) => string.Join(',', values);

    /// <summary>Sets a header key to the given text on an outbound header table (replacing any existing
    /// entry).</summary>
    /// <param name="headers">The outbound header table.</param>
    /// <param name="key">The header key.</param>
    /// <param name="value">The canonical header text.</param>
    public static void Restamp(
        IDictionary<string, string> headers,
        string key,
        string value
    ) => headers[key] = value;

    /// <summary>
    /// The longest exception message that the <see cref="ErrorMessage"/> header carries. RabbitMQ refuses a
    /// header frame larger than its frame size (128 KiB by default) and closes the whole connection, so a longer
    /// message is cut here; the parked body keeps the whole message.
    /// </summary>
    public const int MaxErrorMessageLength = 1024;

    /// <summary>
    /// Stamps a failure onto the (already cloned) envelope — the exception type and message, the
    /// failing queue and the UTC time — so the parked delivery is filterable and reinjectable
    /// header-side. Shared by every error and fault handler so the stamp stays identical across lanes.
    /// The type is <see cref="Type.ToString"/> (no assembly details in generic arguments), and a message
    /// longer than <see cref="MaxErrorMessageLength"/> is cut, with its whole length after it.
    /// </summary>
    /// <param name="headers">The headers to stamp — typically a clone of the delivery's envelope.</param>
    /// <param name="error">The failure whose type and message are stamped.</param>
    /// <param name="groupId">The failing consumer queue.</param>
    public static void StampError(
        IDictionary<string, string> headers,
        Exception error,
        string groupId
    )
    {
        Type type = error.GetType();

        Restamp(headers, ErrorType, ToHeader(type.ToString()));
        Restamp(headers, ErrorMessage, ToHeader(Cut(error.Message)));
        Restamp(headers, ErrorGroupId, ToHeader(groupId));
        Restamp(headers, ErrorOccurredAt, ToHeader(DateTime.UtcNow.ToString("O")));
    }

    /// <summary>Removes the failure that a park stamped (<see cref="ErrorHeaders"/>) from the headers.</summary>
    /// <param name="headers">The headers to clean — typically a clone of an inbound envelope.</param>
    public static void StripError(IDictionary<string, string> headers)
    {
        foreach (string key in ErrorHeaders)
        {
            headers.Remove(key);
        }
    }

    /// <summary>Cuts a message to <see cref="MaxErrorMessageLength"/> characters, never between the two halves of a
    /// surrogate pair, and writes its whole length after the cut.</summary>
    /// <param name="message">The exception message.</param>
    /// <returns>The message itself when it fits, or its first characters and its length.</returns>
    private static string Cut(string message)
    {
        if (message.Length <= MaxErrorMessageLength)
        {
            return message;
        }

        int length = char.IsHighSurrogate(message[MaxErrorMessageLength - 1])
            ? MaxErrorMessageLength - 1
            : MaxErrorMessageLength;

        return string.Concat(message.AsSpan(0, length), $"…[truncated, {message.Length} chars]");
    }
}
