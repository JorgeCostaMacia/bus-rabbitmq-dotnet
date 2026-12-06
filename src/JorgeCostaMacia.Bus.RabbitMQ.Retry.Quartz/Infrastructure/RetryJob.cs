using System.Text.Json;
using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using Quartz;

namespace JorgeCostaMacia.Bus.RabbitMQ.Retry.Quartz.Infrastructure;

/// <summary>
/// The parked retry's job: produces the delivery back to its exchange (with an empty routing key,
/// like the bus's own retries) each time its repeating trigger fires (see <see cref="RetryScheduler"/>).
/// </summary>
/// <remarks>
/// <para>
/// A successful produce deletes the job — pending repetitions included. A failed produce writes and
/// handles nothing: the exception just bubbles — Quartz wraps it and hands it to any job listeners —
/// and the trigger repeats the produce on its own. The dead-letter needs no code at all: with the
/// attempts exhausted Quartz completes the trigger, and the job — durable — stays parked in the
/// store, trigger-less and visible, re-firable with <c>IScheduler.TriggerJob</c> (a re-fire that
/// fails again just stays parked; one that finally succeeds deletes the job).
/// </para>
/// <para>
/// One execution at a time per job: a produce that hangs past the five-minute repetition (a blocked
/// connection, a confirmation that never comes) must not let the next fire produce the same message again.
/// And a produce gives up after <see cref="ProduceTimeout"/>: a blocked connection fails the fire, and the
/// trigger repeats it, instead of holding a scheduler thread.
/// </para>
/// <para>
/// No Quartz retry policy: the trigger's own repetitions are the retries, so a scheduler-wide
/// <c>UseDefaultRetryPolicy</c> must not add extra produces between them. The attribute also covers
/// the jobs parked by an earlier version.
/// </para>
/// </remarks>
[DisallowConcurrentExecution]
[RetryPolicy(0)]
internal sealed class RetryJob : IJob
{
    /// <summary>How long one produce may take before the fire fails.</summary>
    internal static readonly TimeSpan ProduceTimeout = TimeSpan.FromSeconds(30);

    public const string ExchangeKey = "exchange";
    public const string BodyKey = "body";

    /// <summary>The job-data key of whether the retry must reach a queue: <c>true</c> for a command. A job parked by an
    /// earlier version has no such key and is produced as before, without it.</summary>
    public const string MandatoryKey = "mandatory";
    public const string HeadersKey = "headers";

    private readonly IProducer _producer;

    /// <summary>Creates the job over the outbound producer.</summary>
    /// <param name="producer">The outbound gate — the retry is produced through it.</param>
    public RetryJob(IProducer producer)
    {
        _producer = producer;
    }

    /// <inheritdoc />
    public async ValueTask Execute(
        IJobExecutionContext context,
        CancellationToken cancellationToken
    )
    {
        string exchange = Exchange(context.MergedJobDataMap);
        byte[] body = Body(context.MergedJobDataMap);
        Dictionary<string, string> headers = Headers(context.MergedJobDataMap);

        // a failed produce just throws: Quartz wraps it and hands it to the job listeners, and the
        // trigger repeats the produce on its own until the attempts run out — nothing to do here.
        using (CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
        {
            timeout.CancelAfter(ProduceTimeout);
            await _producer.Produce(
                exchange,
                string.Empty,
                Mandatory(context.MergedJobDataMap),
                body,
                headers,
                timeout.Token);
        }

        // produced: the job is done for good — deleting the durable job takes any pending
        // repetition with it (and cleans up a re-fired dead-letter). Not cancellable: a shutdown
        // between the produce and the delete would leave the trigger to produce the message again.
        try
        {
            await context.Scheduler.DeleteJob(context.JobDetail.Key, CancellationToken.None);
        }
        catch (Exception exception) when (exception is not JobExecutionException)
        {
            // the store refused the delete: at least stop the repetitions of a message already produced.
            throw new JobExecutionException("The retry was produced, but its job could not be deleted.", exception)
            {
                UnscheduleAllTriggers = true
            };
        }
    }

    private static string Exchange(JobDataMap data)
    {
        string? value = data.GetString(ExchangeKey);

        if (string.IsNullOrEmpty(value))
        {
            throw new InvalidOperationException($"Retry job data is empty '{ExchangeKey}'.");
        }

        return value;
    }

    /// <summary>Reads whether the retry must reach a queue; <see langword="false"/> for a job without the
    /// key.</summary>
    private static bool Mandatory(JobDataMap data)
        => string.Equals(data.GetString(MandatoryKey), "true", StringComparison.Ordinal);

    private static byte[] Body(JobDataMap data)
    {
        string? value = data.GetString(BodyKey);

        if (string.IsNullOrEmpty(value))
        {
            throw new InvalidOperationException($"Retry job data is empty '{BodyKey}'.");
        }

        return Convert.FromBase64String(value);
    }

    private static Dictionary<string, string> Headers(JobDataMap data)
    {
        string? value = data.GetString(HeadersKey);

        if (string.IsNullOrEmpty(value))
        {
            throw new InvalidOperationException($"Retry job data is empty '{HeadersKey}'.");
        }

        Dictionary<string, string> headers = new Dictionary<string, string>();

        foreach (KeyValuePair<string, string> header
            in JsonSerializer.Deserialize<List<KeyValuePair<string, string>>>(value)
            ?? new List<KeyValuePair<string, string>>())
        {
            headers[header.Key] = header.Value;
        }

        return headers;
    }
}
