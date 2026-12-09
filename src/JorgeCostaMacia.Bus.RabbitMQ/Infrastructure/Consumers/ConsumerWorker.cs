using JorgeCostaMacia.Bus.Domain;
using JorgeCostaMacia.Bus.RabbitMQ.Domain;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace JorgeCostaMacia.Bus.RabbitMQ.Infrastructure.Consumers;

/// <summary>
/// The base consumer hosting one handler over one queue: on start it opens its channel from the
/// factory, declares its topology (the message exchange of the right kind and the durable queue bound
/// straight to the exchange — the <c>.error</c> / <c>.fault</c> park queues are born lazily, on the
/// first park), sets the
/// prefetch, and subscribes with a push consumer. Each delivery runs in its own service scope with
/// each failure in its own lane: a malformed delivery (undeserializable body, unreadable envelope)
/// goes to the fault handler; every other handling failure goes to the error handler, and on to the
/// fault handler as the relay when it reports <see cref="ErrorResult.Faulted"/>. A dealt-with delivery
/// is acked; an unresolved one is nacked with requeue to redeliver. The channel is not shared (one per
/// worker), so the push loop is safe. A channel that dies outside a stop is resurrected: after a
/// backoff the worker reopens it from the factory and redeclares — unless the client's automatic
/// recovery already revived it.
/// </summary>
/// <typeparam name="TContext">The context type the handler receives.</typeparam>
/// <typeparam name="THandler">The handler type resolved per delivery.</typeparam>
internal abstract class ConsumerWorker<TContext, THandler> : IHostedLifecycleService
    where TContext : IContext
    where THandler : IHandler
{
    private static readonly TimeSpan[] _defaultResurrectionBackoff = new TimeSpan[]
    {
        TimeSpan.FromSeconds(5),
        TimeSpan.FromSeconds(10),
        TimeSpan.FromSeconds(30),
        TimeSpan.FromSeconds(60)
    };

    private readonly IConsumerChannelFactory _channelFactory;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger _logger;
    private readonly string _exchange;
    private readonly string _exchangeType;
    private readonly string _queue;
    private readonly ushort _prefetchCount;
    private readonly CancellationTokenSource _stopping = new CancellationTokenSource();
    private readonly CancellationTokenSource _abortHandling = new CancellationTokenSource();
    private readonly TaskCompletionSource _drained
        = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    private IConsumerChannel? _channel;
    private int _inFlight;
    private int _resurrecting;
    private int _deathPending;
    private int _cancellations;
    private int _cancellationsHandled;
    private Task _resurrection = Task.CompletedTask;

    /// <summary>Creates the consumer over the channel factory, the scope factory, the logger and its
    /// topology.</summary>
    /// <param name="channelFactory">The factory the worker opens its channel from on start.</param>
    /// <param name="scopeFactory">The factory creating one service scope per delivered message.</param>
    /// <param name="logger">The logger for the deliveries.</param>
    /// <param name="exchange">The message exchange the queue binds to.</param>
    /// <param name="exchangeType">The exchange type — <c>direct</c> for commands, <c>fanout</c> for events.</param>
    /// <param name="queue">The queue this handler consumes.</param>
    /// <param name="prefetchCount">The maximum unacked messages the broker delivers before waiting for acks.</param>
    protected ConsumerWorker(
        IConsumerChannelFactory channelFactory,
        IServiceScopeFactory scopeFactory,
        ILogger logger,
        string exchange,
        string exchangeType,
        string queue,
        ushort prefetchCount
    )
    {
        _channelFactory = channelFactory;
        _scopeFactory = scopeFactory;
        _logger = logger;
        _exchange = exchange;
        _exchangeType = exchangeType;
        _queue = queue;
        _prefetchCount = prefetchCount;
    }

    /// <summary>The queue this worker consumes — the consumer identity used for targeted retries and
    /// filtering.</summary>
    protected string Queue => _queue;

    /// <summary>
    /// The delays before each resurrection attempt, the last one repeating. An instance member rather
    /// than the constant it defaults to only as the test seam: a test shrinks it to milliseconds so the
    /// resurrection runs inside the test, without widening any constructor.
    /// </summary>
    internal IReadOnlyList<TimeSpan> ResurrectionBackoff { get; set; } = _defaultResurrectionBackoff;

    /// <summary>The running resurrection, or a completed task when none runs — the tests' seam to wait for it, or to
    /// see that none started.</summary>
    internal Task Resurrection => _resurrection;

    /// <summary>
    /// Consumer-side filtering hook: a filtered delivery is acked and skipped before deserializing the
    /// body. Default: nothing is filtered.
    /// </summary>
    /// <param name="args">The delivered message.</param>
    /// <returns>Whether the delivery is skipped.</returns>
    protected virtual bool Filtered(BasicDeliverEventArgs args) => false;

    /// <summary>Builds the concrete context for a delivery from its args.</summary>
    /// <param name="args">The delivered message.</param>
    /// <returns>The context handed to the handler.</returns>
    protected abstract TContext CreateContext(BasicDeliverEventArgs args);

    /// <summary>Invokes the handler over the delivery's context.</summary>
    /// <param name="handler">The handler resolved from the delivery's scope.</param>
    /// <param name="context">The delivery's context.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    protected abstract Task Handle(
        THandler handler,
        TContext context,
        CancellationToken cancellationToken
    );

    /// <summary>Hands a handling failure to the error handler resolved from the delivery's scope, and reports its
    /// verdict.</summary>
    /// <param name="services">The delivery's scoped service provider.</param>
    /// <param name="context">The delivery's context (the handler already ran).</param>
    /// <param name="body">The bytes of the delivery as they arrived, which a retry produces again.</param>
    /// <param name="exception">The failure the handler raised.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    protected abstract Task<ErrorResult> HandleError(
        IServiceProvider services,
        TContext context,
        ReadOnlyMemory<byte> body,
        Exception exception,
        CancellationToken cancellationToken
    );

    /// <summary>Hands a broken (or relayed) delivery to the fault handler resolved from the delivery's scope, and
    /// reports its verdict.</summary>
    /// <param name="services">The delivery's scoped service provider.</param>
    /// <param name="body">The delivered raw body, never deserialized.</param>
    /// <param name="transport">The broken delivery's transport.</param>
    /// <param name="exception">The failure that broke the delivery.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    protected abstract Task<FaultResult> HandleFault(
        IServiceProvider services,
        ReadOnlyMemory<byte> body,
        Transport transport,
        Exception exception,
        CancellationToken cancellationToken
    );

    /// <summary>Nothing to do before the start.</summary>
    /// <param name="cancellationToken">A token to cancel startup.</param>
    public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Nothing to do after the start.</summary>
    /// <param name="cancellationToken">A token to cancel startup.</param>
    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>
    /// Signals the stop as soon as the application starts to stop. The host calls this on every service before
    /// it calls <see cref="StopAsync"/> on any one, and it calls <see cref="StopAsync"/> one service at a time:
    /// without this, the last workers would keep starting new deliveries while the first ones stop, and the
    /// shared grace period could run out before their turn. From here on a new delivery is left unacked, not
    /// handled. The deliveries in progress keep their token: they finish their work, and
    /// <see cref="StopAsync"/> cancels their token only when the host's shutdown timeout runs out.
    /// </summary>
    /// <param name="cancellationToken">A token bounding the stop.</param>
    public Task StoppingAsync(CancellationToken cancellationToken) => _stopping.CancelAsync();

    /// <summary>Nothing to do after the stop.</summary>
    /// <param name="cancellationToken">A token bounding the stop.</param>
    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Opens the channel, declares the topology (message exchange + queue bound to it), and starts consuming —
    /// the <c>.error</c> / <c>.fault</c> park queues are born lazily, on the first park.</summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        IConsumerChannel channel = await _channelFactory.CreateAsync(cancellationToken);
        _channel = channel;

        await channel.DeclareAsync(_exchange, _exchangeType, _queue, _prefetchCount, cancellationToken);
        await channel.ConsumeAsync(_queue, args => OnReceivedAsync(channel, args), OnClosedAsync, cancellationToken);
    }

    /// <summary>
    /// The channel (or its consumer) died under the worker: the death is logged with the shutdown
    /// reason in the context, nothing is torn down, and it is recorded for the resurrection — started
    /// here unless one is already running, which then takes this death in its next pass. A clean stop
    /// stays silent and resurrects nothing.
    /// </summary>
    /// <param name="reason">The shutdown reason, or <see langword="null"/> when the broker cancelled the consumer
    /// without one.</param>
    private Task OnClosedAsync(ShutdownEventArgs? reason)
    {
        if (_stopping.IsCancellationRequested)
        {
            return Task.CompletedTask;
        }

        // our own close, not a death: disposing the dead channel after a resurrection raises its
        // shutdown event one last time — logging it would stamp a spurious warning per resurrection.
        if (reason?.Initiator == ShutdownInitiator.Application)
        {
            return Task.CompletedTask;
        }

        using (BusLogger.WorkerContext(_exchange, _queue))
        using (BusLogger.ShutdownContext(reason))
        using (BusLogger.DescriptionContext(BusLoggerDescriptions.ConsumerChannelClosed))
        {
            _logger.LogWarning("ChannelClosed");
        }

        if (reason is null)
        {
            Interlocked.Increment(ref _cancellations);
        }

        Volatile.Write(ref _deathPending, 1);
        StartResurrection();

        return Task.CompletedTask;
    }

    /// <summary>Starts the resurrection unless one is already running — that one takes the recorded death in its
    /// next pass.</summary>
    private void StartResurrection()
    {
        if (Interlocked.CompareExchange(ref _resurrecting, 1, 0) == 0)
        {
            _resurrection = ResurrectAsync();
        }
    }

    /// <summary>
    /// Runs one restore pass per recorded death until none is left, so a death that arrives while a
    /// pass runs — the new channel dying, or the broker cancelling the consumer — is never folded away.
    /// A death recorded between the last check and the release of the flag starts a new resurrection.
    /// </summary>
    private async Task ResurrectAsync()
    {
        try
        {
            while (Interlocked.Exchange(ref _deathPending, 0) == 1)
            {
                if (!await RestoreAsync())
                {
                    return;
                }
            }
        }
        finally
        {
            Interlocked.Exchange(ref _resurrecting, 0);
        }

        if (Volatile.Read(ref _deathPending) == 1 && !_stopping.IsCancellationRequested)
        {
            StartResurrection();
        }
    }

    /// <summary>
    /// Restores the dead channel — wait, check, then act. The client's automatic recovery already
    /// restores channels and consumers after a connection-level drop (the same channel comes back open
    /// with its consumer re-registered), but not a channel closed by a channel-level exception nor a
    /// consumer the broker cancelled — and resurrecting blindly would double-subscribe when recovery
    /// also acts. So each attempt waits out a backoff step first, then: a stop ends the loop; after a
    /// channel shutdown, a channel recovery reopened is left alone; a <b>cancelled consumer</b>
    /// (e.g. its queue deleted) leaves the channel open but deaf, so it always rebuilds — the open
    /// channel proves nothing there. The rebuild is a new channel from the factory, same topology,
    /// same handler, the old one disposed. A failed attempt disposes the channel it opened and waits
    /// for the next step, silently: the death already logged its warning, and per-attempt noise groups
    /// nothing.
    /// </summary>
    /// <returns><see langword="false"/> when the worker is stopping.</returns>
    private async Task<bool> RestoreAsync()
    {
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                await Task.Delay(
                    ResurrectionBackoff[Math.Min(attempt, ResurrectionBackoff.Count - 1)],
                    _stopping.Token);
            }
            catch (OperationCanceledException)
            {
                return false;
            }

            if (_stopping.IsCancellationRequested)
            {
                return false;
            }

            // the cancellations seen before this attempt: one that arrives later is a new death and gets
            // its own pass.
            int cancellations = Volatile.Read(ref _cancellations);

            if (cancellations == _cancellationsHandled && _channel!.IsOpen)
            {
                return true;
            }

            IConsumerChannel? opened = null;

            try
            {
                opened = await _channelFactory.CreateAsync(_stopping.Token);

                IConsumerChannel channel = opened;

                await channel.DeclareAsync(_exchange, _exchangeType, _queue, _prefetchCount, _stopping.Token);
                await channel.ConsumeAsync(
                    _queue,
                    args => OnReceivedAsync(channel, args),
                    OnClosedAsync,
                    _stopping.Token);

                IConsumerChannel dead = _channel!;
                _channel = channel;
                _cancellationsHandled = cancellations;
                opened = null; // adopted: the worker owns it now

                await DisposeQuietly(dead);

                using (BusLogger.WorkerContext(_exchange, _queue))
                using (BusLogger.DescriptionContext(BusLoggerDescriptions.ConsumerChannelRestored))
                {
                    _logger.LogInformation("ChannelRestored");
                }

                return true;
            }
            catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception)
            {
                // the attempt failed — the next backoff step retries; the death already logged.
            }
            finally
            {
                if (opened is not null)
                {
                    await DisposeQuietly(opened);
                }
            }
        }
    }

    /// <summary>Disposes a channel the worker no longer uses: the dead one a resurrection replaced, or one a failed
    /// attempt opened but never adopted, so no attempt leaks a channel. A failure to dispose it is not news: the
    /// death already logged.</summary>
    /// <param name="channel">The channel to dispose.</param>
    private static async Task DisposeQuietly(IConsumerChannel channel)
    {
        try
        {
            await channel.DisposeAsync();
        }
        catch (Exception)
        {
            // the channel was already broken — nothing to add.
        }
    }

    /// <summary>
    /// One delivery inside its own service scope: build the context, run the handler resolved from the
    /// scope, then ack. The two steps fail into different lanes — a context that cannot be built is a
    /// malformed delivery and goes to the fault handler, while any exception thrown by the handler
    /// itself (whatever its type) goes to the error handler and its retry ladder (which still relays to
    /// the fault handler on <see cref="ErrorResult.Faulted"/>). The handlers get a token that the stop
    /// cancels only when the host's shutdown timeout runs out; that cancellation leaves the delivery
    /// unacked for the broker to requeue. Ack/nack target <paramref name="channel"/> — the
    /// channel that delivered this message, captured in the consume closure — so a resurrection swapping
    /// the field mid-flight can never cross-ack the fresh channel with this channel's delivery tag.
    /// </summary>
    /// <param name="channel">The channel that delivered this message — the one every ack/nack targets.</param>
    /// <param name="args">The delivered message.</param>
    private async Task OnReceivedAsync(
        IConsumerChannel channel,
        BasicDeliverEventArgs args
    )
    {
        // counted before the stop is read: a stop that starts after this line waits for this delivery to settle.
        Interlocked.Increment(ref _inFlight);

        try
        {
            // stopping: not handled, left unacked; the broker requeues it when the channel closes.
            if (!_stopping.IsCancellationRequested)
            {
                await ReceiveAsync(channel, args);
            }
        }
        finally
        {
            if (Interlocked.Decrement(ref _inFlight) == 0 && _stopping.IsCancellationRequested)
            {
                _drained.TrySetResult();
            }
        }
    }

    /// <summary>Builds the context, runs the handler and settles the delivery — the body of
    /// <see cref="OnReceivedAsync"/>.</summary>
    /// <param name="channel">The channel that delivered this message — the one every ack/nack targets.</param>
    /// <param name="args">The delivered message.</param>
    private async Task ReceiveAsync(
        IConsumerChannel channel,
        BasicDeliverEventArgs args
    )
    {
        using IDisposable workerScope = BusLogger.WorkerContext(_exchange, _queue);
        using IDisposable deliveryScope = BusLogger.ConsumerContext(args);

        await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();

        if (Filtered(args))
        {
            await AckQuietly(channel, args);

            return;
        }

        TContext context;

        try
        {
            context = CreateContext(args);
        }
        catch (OperationCanceledException) when (_abortHandling.IsCancellationRequested)
        {
            // the grace period ran out: leave the delivery unacked for the broker to requeue on channel close.
            return;
        }
        catch (Exception exception)
        {
            await Fault(channel, scope.ServiceProvider, args, exception);

            return;
        }

        try
        {
            await Handle(scope.ServiceProvider.GetRequiredService<THandler>(), context, _abortHandling.Token);
        }
        catch (OperationCanceledException) when (_abortHandling.IsCancellationRequested)
        {
            // the grace period ran out: leave the delivery unacked for the broker to requeue on channel close.
            return;
        }
        catch (Exception exception)
        {
            await Error(channel, scope.ServiceProvider, args, context, exception);

            return;
        }

        await AckQuietly(channel, args);
    }

    /// <summary>
    /// Acks a delivery whose work is already done (handled or filtered). An ack failure must never
    /// reach the error lane — its re-publish would duplicate the work — so it is only logged: left
    /// unacked, the broker redelivers on channel recovery and the idempotent handler absorbs it.
    /// </summary>
    /// <param name="channel">The channel that delivered the message — the ack targets it, never the field.</param>
    /// <param name="args">The delivery to ack.</param>
    private async Task AckQuietly(
        IConsumerChannel channel,
        BasicDeliverEventArgs args
    )
    {
        try
        {
            await Ack(channel, args);
        }
        catch (Exception exception)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.RedeliveredOnRecovery))
            {
                _logger.LogWarning(exception, "AckFailed");
            }
        }
    }

    /// <summary>
    /// A handling failure: hands the delivery to the error handler and acts on its verdict — a requeue,
    /// schedule or park acks it; a report of <see cref="ErrorResult.Faulted"/> relays to the fault
    /// handler; anything else nacks with requeue to redeliver. An error handler that itself throws
    /// leaves the delivery nacked-with-requeue rather than tearing down. Ack/nack target
    /// <paramref name="channel"/> — the channel that delivered the message.
    /// </summary>
    /// <param name="channel">The channel that delivered the message — every ack/nack here targets it.</param>
    /// <param name="services">The delivery's scope — the error and fault handlers come from it.</param>
    /// <param name="args">The delivery that failed.</param>
    /// <param name="context">The context that the handler received.</param>
    /// <param name="exception">The handler's failure.</param>
    private async Task Error(
        IConsumerChannel channel,
        IServiceProvider services,
        BasicDeliverEventArgs args,
        TContext context,
        Exception exception
    )
    {
        ErrorResult outcome;

        try
        {
            outcome = await HandleError(services, context, args.Body, exception, _abortHandling.Token);
        }
        catch (OperationCanceledException) when (_abortHandling.IsCancellationRequested)
        {
            // the grace period ran out, not a failure: the delivery stays unacked and the broker redelivers it.
            return;
        }
        catch (Exception failure)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.NackedWithRequeue))
            {
                _logger.LogError(failure, "ErrorHandlerFailed");
            }

            await Nack(channel, args);

            return;
        }

        switch (outcome)
        {
            // the retry/park is already published: an ack failure here must not undo that work —
            // quietly logged, the broker redelivers and the idempotent handling absorbs it.
            case ErrorResult.Retried or ErrorResult.Scheduled or ErrorResult.Parked:
                await AckQuietly(channel, args);
                break;

            case ErrorResult.Faulted:
                await Fault(channel, services, args, exception);
                break;

            default:
                await Nack(channel, args);
                break;
        }
    }

    /// <summary>
    /// A broken (or relayed) delivery: hands it to the fault handler and acks it when the handler parks
    /// it; an unparked delivery is nacked with requeue to redeliver. Never throws for control flow — a
    /// fault handler that itself fails leaves the delivery nacked-with-requeue rather than tearing down.
    /// Ack/nack target <paramref name="channel"/> — the channel that delivered the message.
    /// </summary>
    /// <param name="channel">The channel that delivered the message — every ack/nack here targets it.</param>
    /// <param name="services">The delivery's scope — the fault handler comes from it.</param>
    /// <param name="args">The delivery that broke.</param>
    /// <param name="exception">The failure that broke it.</param>
    private async Task Fault(
        IConsumerChannel channel,
        IServiceProvider services,
        BasicDeliverEventArgs args,
        Exception exception
    )
    {
        FaultResult outcome;

        try
        {
            outcome = await HandleFault(
                services,
                args.Body,
                Transport.Create(args),
                exception,
                _abortHandling.Token);
        }
        catch (OperationCanceledException) when (_abortHandling.IsCancellationRequested)
        {
            // the grace period ran out, not a failure: the delivery stays unacked and the broker redelivers it.
            return;
        }
        catch (Exception failure)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.NackedWithRequeue))
            {
                _logger.LogError(failure, "FaultHandlerFailed");
            }

            await Nack(channel, args);

            return;
        }

        // the fault is already parked: an ack failure here must not undo that work (a nack would
        // redeliver and park a duplicate) — quietly logged, the broker redelivers on recovery.
        if (outcome is FaultResult.Parked)
        {
            await AckQuietly(channel, args);
        }
        else
        {
            await Nack(channel, args);
        }
    }

    /// <summary>Acks the delivery on the channel that delivered it — it was dealt with; the delivering channel is
    /// targeted so a resurrection swap can't cross-ack. Never cancelled by the stop: the work is done, and
    /// <see cref="StopAsync"/> keeps the channel open until the delivery settles.</summary>
    /// <param name="channel">The channel that delivered the message.</param>
    /// <param name="args">The delivery to ack.</param>
    private static async Task Ack(
        IConsumerChannel channel,
        BasicDeliverEventArgs args
    ) => await channel.AckAsync(args.DeliveryTag, CancellationToken.None);

    /// <summary>
    /// Nacks the delivery with requeue on the channel that delivered it — it was not dealt with and
    /// redelivers. A requeued delivery comes back immediately, so a persistent failure would spin hot:
    /// the nack waits a second first (like the Kafka worker's consume backoff), skipped
    /// when stopping so shutdown doesn't linger. Targeting the delivering channel keeps a resurrection
    /// swap from nacking the fresh channel with this channel's tag. A nack failure is tolerated like an
    /// ack failure: if that channel already died the nack throws, but the unacked delivery redelivers on
    /// recovery anyway — so it is swallowed and logged rather than surfaced as a client callback fault.
    /// </summary>
    /// <param name="channel">The channel that delivered the message.</param>
    /// <param name="args">The delivery to nack.</param>
    private async Task Nack(
        IConsumerChannel channel,
        BasicDeliverEventArgs args
    )
    {
        if (!_stopping.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromSeconds(1), CancellationToken.None);
        }

        try
        {
            await channel.NackAsync(args.DeliveryTag, requeue: true, CancellationToken.None);
        }
        catch (Exception exception)
        {
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.RedeliveredOnRecovery))
            {
                _logger.LogWarning(exception, "NackFailed");
            }
        }
    }

    /// <summary>
    /// Stops consuming and closes the channel: a resurrection still mid-flight exits on the stopping token
    /// and is awaited first, so it cannot install a channel after the stop. Then the deliveries in progress
    /// are awaited, so a handler that finishes its work still acks on an open channel — closing under it would
    /// lose the ack and redeliver work already done. Only then is the channel disposed. Every wait is bounded
    /// by <paramref name="cancellationToken"/>, the host's shutdown timeout. The handlers in flight keep their
    /// token until that timeout runs out; then their token is cancelled, and the worker is abandoned. The token
    /// sources are deliberately not disposed: a delivery still in flight reads them, and disposing them under
    /// that read is a shutdown-time race for no gain — a worker is an app-lifetime singleton.
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _stopping.CancelAsync();

        // a delivery that ends after this read finds the stop and completes the drain itself.
        if (Volatile.Read(ref _inFlight) == 0)
        {
            _drained.TrySetResult();
        }

        try
        {
            await _resurrection.WaitAsync(cancellationToken);
            await _drained.Task.WaitAsync(cancellationToken);

            if (_channel is not null)
            {
                await _channel.DisposeAsync().AsTask().WaitAsync(cancellationToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // the grace period ran out: the handlers in flight see their token cancelled, and the host's stop must
            // not wait for a channel that does not close. The broker redelivers what the channel left unacked once
            // the process exits.
            await _abortHandling.CancelAsync();

            using (BusLogger.WorkerContext(_exchange, _queue))
            using (BusLogger.DescriptionContext(BusLoggerDescriptions.WorkerAbandoned))
            {
                _logger.LogWarning("StopCanceled");
            }

            return;
        }

        using (BusLogger.WorkerContext(_exchange, _queue))
        using (BusLogger.DescriptionContext(BusLoggerDescriptions.WorkerStopped))
        {
            _logger.LogInformation("WorkerStopped");
        }
    }
}
