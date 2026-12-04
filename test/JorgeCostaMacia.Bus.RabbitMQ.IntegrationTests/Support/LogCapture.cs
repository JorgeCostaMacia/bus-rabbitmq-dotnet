using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace JorgeCostaMacia.Bus.RabbitMQ.IntegrationTests.Support;

/// <summary>
/// A logger provider that keeps every log entry of the host in memory, with its category and its formatted
/// message, so a test can observe what the bus logged (for example that the connection recovered). Add it to
/// the host with <c>builder.Logging.AddProvider</c>.
/// </summary>
public sealed class LogCapture : ILoggerProvider
{
    private readonly ConcurrentQueue<KeyValuePair<string, string>> _entries
        = new ConcurrentQueue<KeyValuePair<string, string>>();

    /// <summary>Whether an entry with this category and this message was logged.</summary>
    /// <param name="category">The logger category.</param>
    /// <param name="message">The formatted message.</param>
    /// <returns><see langword="true"/> when such an entry was logged.</returns>
    public bool Contains(
        string category,
        string message
    ) => _entries.Any(entry => entry.Key == category && entry.Value == message);

    /// <inheritdoc />
    public ILogger CreateLogger(string categoryName) => new CaptureLogger(this, categoryName);

    /// <inheritdoc />
    public void Dispose()
    {
    }

    /// <summary>The logger of one category: it adds each entry to the provider's list.</summary>
    private sealed class CaptureLogger : ILogger
    {
        private readonly LogCapture _capture;
        private readonly string _category;

        /// <summary>Creates the logger of <paramref name="category"/>.</summary>
        /// <param name="capture">The provider that keeps the entries.</param>
        /// <param name="category">The logger category.</param>
        public CaptureLogger(
            LogCapture capture,
            string category
        )
        {
            _capture = capture;
            _category = category;
        }

        /// <inheritdoc />
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        /// <inheritdoc />
        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

        /// <inheritdoc />
        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => _capture._entries.Enqueue(new KeyValuePair<string, string>(_category, formatter(state, exception)));
    }
}
