namespace SqlStreamStore.Subscriptions
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using SqlStreamStore.Imports.AsyncEx.Nito.AsyncEx.Coordination;
    using SqlStreamStore.Infrastructure;
    using Microsoft.Extensions.Logging;
    using Microsoft.Extensions.Logging.Abstractions;
    using SqlStreamStore.Streams;

    /// <summary>
    ///     Represents a subscription to a stream.
    /// </summary>
    public sealed class StreamSubscription: IStreamSubscription
    {
        /// <summary>
        ///     The default page size to read.
        /// </summary>
        public const int DefaultPageSize = 10;

        private int _pageSize = DefaultPageSize;
        private int _nextVersion;
        private readonly int? _continueAfterVersion;
        private readonly IReadonlyStreamStore _readonlyStreamStore;
        private readonly StreamMessageReceived _streamMessageReceived;
        private readonly bool _prefetchJsonData;
        private readonly HasCaughtUp _hasCaughtUp;
        private readonly SubscriptionDropped _subscriptionDropped;
        private readonly IDisposable _notification;
        private readonly CancellationTokenSource _disposed = new CancellationTokenSource();
        private readonly AsyncAutoResetEvent _streamStoreNotification = new AsyncAutoResetEvent();
        // Continuations run elsewhere: whoever awaits Started must not run on (and block) the subscription's loop.
        private readonly TaskCompletionSource<object?> _started
            = new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly InterlockedBoolean _notificationRaised = new InterlockedBoolean();
        private readonly ILogger _logger;

        public StreamSubscription(
            string streamId,
            int? continueAfterVersion,
            IReadonlyStreamStore readonlyStreamStore,
            IObservable<Unit> streamStoreAppendedNotification,
            StreamMessageReceived streamMessageReceived,
            SubscriptionDropped? subscriptionDropped,
            HasCaughtUp? hasCaughtUp,
            bool prefetchJsonData,
            string? name,
            ILoggerFactory? loggerFactory = null)
        {
            _logger = (loggerFactory ?? NullLoggerFactory.Instance).CreateLogger<StreamSubscription>();
            StreamId = streamId;
            _continueAfterVersion = continueAfterVersion;
            _readonlyStreamStore = readonlyStreamStore;
            _streamMessageReceived = streamMessageReceived;
            _prefetchJsonData = prefetchJsonData;
            _subscriptionDropped = subscriptionDropped ?? ((_, __, ___) => { });
            _hasCaughtUp = hasCaughtUp ?? ((_) => { });
            Name = string.IsNullOrWhiteSpace(name) ? Guid.NewGuid().ToString() : name;

            readonlyStreamStore.OnDispose += OnStoreDisposed;

            _notification = streamStoreAppendedNotification.Subscribe(_ =>
            {
                _streamStoreNotification.Set();
            });

            Task.Run(PullAndPush);

            _logger.LogInformation(
                "Stream subscription created {name} continuing after version {version}",
                Name,
                continueAfterVersion?.ToString() ?? "<null>");
        }

        /// <inheritdoc />
        public string Name { get; }

        /// <inheritdoc />
        public string StreamId { get; }

        /// <inheritdoc />
        public int? LastVersion { get; private set; }

        /// <inheritdoc />
        public Task Started => _started.Task;

        /// <inheritdoc />
        public int MaxCountPerRead
        {
            get => _pageSize;
            set => _pageSize = value <= 0 ? 1 : value;
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (_disposed.IsCancellationRequested)
            {
                return;
            }
            _disposed.Cancel();
            ReleaseStore();
            NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
        }

        private void OnStoreDisposed() => Dispose();

        /// <summary>
        ///     Stops listening to the store. Without this the store keeps every subscription it ever
        ///     had alive (and keeps notifying it) until the store itself is disposed.
        /// </summary>
        private void ReleaseStore()
        {
            _readonlyStreamStore.OnDispose -= OnStoreDisposed;
            _notification.Dispose();
        }

        private async Task PullAndPush()
        {
            if (!_continueAfterVersion.HasValue)
            {
                _nextVersion = 0;
            }
            else if (_continueAfterVersion.Value == StreamVersion.End)
            {
                try
                {
                    await Initialize().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    // The drop has been notified already. Whoever awaits Started must not wait forever.
                    if (ex is OperationCanceledException)
                    {
                        _started.TrySetCanceled();
                    }
                    else
                    {
                        _started.TrySetException(ex);
                    }
                    throw;
                }
            }
            else
            {
                _nextVersion = _continueAfterVersion.Value + 1;
            }

            _started.TrySetResult(null);

            while (true)
            {
                bool pause = false;
                bool? lastHasCaughtUp = null;

                while (!pause)
                {
                    var page = await Pull().ConfigureAwait(false);

                    await Push(page).ConfigureAwait(false);

                    // A page can be empty without being the end: when every message on it has expired.
                    // Continue after it, or the same page would be read over and over. Never go back: the
                    // next version of a stream that does not exist (yet) is -1.
                    if (page.NextStreamVersion > _nextVersion)
                    {
                        _nextVersion = page.NextStreamVersion;
                    }

                    if ((!lastHasCaughtUp.HasValue && page.IsEnd) ||
                        ((!lastHasCaughtUp.HasValue || lastHasCaughtUp.Value != page.IsEnd)))
                    {
                        // Only raise if the state changes
                        lastHasCaughtUp = page.IsEnd;
                        _hasCaughtUp(page.IsEnd);
                    }

                    pause = page.IsEnd && page.Messages.Length == 0;
                }

                // Wait for notification before starting again.
                try
                {
                    await _streamStoreNotification.WaitAsync(_disposed.Token).ConfigureAwait(false);
                }
                catch(OperationCanceledException)
                {
                    NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                    throw;
                }
            }
        }

        private async Task Initialize()
        {
            ReadStreamPage eventsPage;
            try
            {
                // Get the last stream version and subscribe from there.
                eventsPage = await _readonlyStreamStore.ReadStreamBackwards(
                    StreamId,
                    StreamVersion.End,
                    1,
                    _disposed.Token).ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                throw;
            }
            catch (OperationCanceledException)
            {
                NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error reading stream {name}/{streamId}", Name, StreamId);
                NotifySubscriptionDropped(SubscriptionDroppedReason.StreamStoreError, ex);
                throw;
            }

            // Only new messages, i.e. the ones after the current last one. That last one counts as
            // processed: continuing after LastVersion must not skip the first new message.
            _nextVersion = eventsPage.LastStreamVersion + 1;
            LastVersion = eventsPage.LastStreamVersion;
        }

        private async Task<ReadStreamPage> Pull()
        {
            ReadStreamPage readStreamPage;
            try
            {
                readStreamPage = await _readonlyStreamStore
                    .ReadStreamForwards(StreamId, _nextVersion, MaxCountPerRead, _prefetchJsonData, _disposed.Token)
                    .ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                throw;
            }
            catch (OperationCanceledException)
            {
                NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error reading stream {name}/{streamId}", Name, StreamId);
                NotifySubscriptionDropped(SubscriptionDroppedReason.StreamStoreError, ex);
                throw;
            }
            return readStreamPage;
        }

        private async Task Push(ReadStreamPage page)
        {
            foreach (var message in page.Messages)
            {
                if (_disposed.IsCancellationRequested)
                {
                    NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                    _disposed.Token.ThrowIfCancellationRequested();
                }
                _nextVersion = message.StreamVersion + 1;
                LastVersion = message.StreamVersion;
                try
                {
                    await _streamMessageReceived(this, message, _disposed.Token).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Exception with subscriber receiving message {name}/{streamId}. Message: {message}.",
                        Name,
                        StreamId,
                        message);
                    NotifySubscriptionDropped(SubscriptionDroppedReason.SubscriberError, ex);
                    throw;
                }
            }
        }

        private void NotifySubscriptionDropped(SubscriptionDroppedReason reason, Exception? exception = null)
        {
            if(_notificationRaised.CompareExchange(true, false))
            {
                return;
            }
            try
            {
                _logger.LogInformation(exception, "Subscription dropped {name}/{streamId}. Reason: {reason}", Name, StreamId, reason);
                _subscriptionDropped.Invoke(this, reason, exception);
            }
            catch(Exception ex)
            {
                _logger.LogError(
                    ex,
                    "Error notifying subscriber that subscription has been dropped ({name}/{streamId}).",
                    Name,
                    StreamId);
            }
            finally
            {
                // A dropped subscription never continues; the subscriber creates a new one.
                ReleaseStore();
            }
        }
    }
}
