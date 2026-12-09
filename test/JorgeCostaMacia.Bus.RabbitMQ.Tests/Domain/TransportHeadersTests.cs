using JorgeCostaMacia.Bus.RabbitMQ.Domain;

namespace JorgeCostaMacia.Bus.RabbitMQ.Tests.Domain;

public sealed class TransportHeadersTests
{
    private sealed class GenericFailure<TValue> : Exception;

    private static Dictionary<string, string> Stamp(Exception error)
    {
        Dictionary<string, string> headers = new Dictionary<string, string>();
        TransportHeaders.StampError(headers, error, "orders.on.place-order");

        return headers;
    }

    [Fact]
    public void StripError_AStampedEnvelope_RemovesOnlyTheErrorHeaders()
    {
        Dictionary<string, string> headers = Stamp(new InvalidOperationException("boom"));
        headers["foreign"] = "kept";

        TransportHeaders.StripError(headers);

        Assert.Equal("foreign", Assert.Single(headers).Key);
    }

    [Fact]
    public void StampError_AShortMessage_StampsItWhole()
    {
        Dictionary<string, string> headers = Stamp(new InvalidOperationException("boom"));

        Assert.Equal("boom", headers[TransportHeaders.ErrorMessage]);
        Assert.Equal("orders.on.place-order", headers[TransportHeaders.ErrorGroupId]);
    }

    [Fact]
    public void StampError_AMessageOfTheMaximumLength_StampsItWhole()
    {
        string message = new string('x', TransportHeaders.MaxErrorMessageLength);

        Assert.Equal(message, Stamp(new InvalidOperationException(message))[TransportHeaders.ErrorMessage]);
    }

    [Fact]
    public void StampError_ALongerMessage_CutsItAndWritesItsLength()
    {
        // RabbitMQ closes the whole connection on a header frame larger than its frame size (128 KiB).
        string message = new string('x', 200_000);

        string stamped = Stamp(new InvalidOperationException(message))[TransportHeaders.ErrorMessage];

        Assert.Equal(
            new string('x', TransportHeaders.MaxErrorMessageLength) + "…[truncated, 200000 chars]",
            stamped);
    }

    [Fact]
    public void StampError_ACutInsideASurrogatePair_KeepsThePairWhole()
    {
        // the emoji takes two chars; the cut would fall between them.
        string message = new string('x', TransportHeaders.MaxErrorMessageLength - 1) + "😀" + new string('y', 10);

        string stamped = Stamp(new InvalidOperationException(message))[TransportHeaders.ErrorMessage];

        Assert.Equal(
            new string('x', TransportHeaders.MaxErrorMessageLength - 1) + $"…[truncated, {message.Length} chars]",
            stamped);
    }

    [Fact]
    public void StampError_AGenericException_StampsTheTypeNameWithoutAssemblyDetails()
    {
        string stamped = Stamp(new GenericFailure<int>())[TransportHeaders.ErrorType];

        Assert.Equal(typeof(GenericFailure<int>).ToString(), stamped);
        Assert.DoesNotContain("Version=", stamped);
    }

    [Fact]
    public void StampError_ANonGenericException_StampsItsFullName()
        => Assert.Equal(
            typeof(InvalidOperationException).FullName,
            Stamp(new InvalidOperationException())[TransportHeaders.ErrorType]);
}
