namespace SqlStreamStore.Subscriptions
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using SqlStreamStore.Infrastructure;
    using SqlStreamStore.Streams;
    using SqlStreamStore;
    using SqlStreamStore.Imports.AsyncEx.Nito.AsyncEx.Coordination;
    using Microsoft.Extensions.Logging;
    using Microsoft.Extensions.Logging.Abstractions;

    /// <summary>
    ///     Represents a subscription to all streams.
    /// </summary>

    public sealed class AllStreamSubscription : IAllStreamSubscription
    {
        public const int DefaultPageSize = 10;
        private int _pageSize = DefaultPageSize;
        private long _nextPosition;
        private readonly IReadonlyStreamStore _readonlyStreamStore;
        private readonly AllStreamMessageReceived _streamMessageReceived;
        private readonly bool _prefetchJsonData;
        private readonly HasCaughtUp _hasCaughtUp;
        private readonly AllSubscriptionDropped _subscriptionDropped;
        private readonly IDisposable _notification;
        private readonly CancellationTokenSource _disposed = new CancellationTokenSource();
        private readonly AsyncAutoResetEvent _streamStoreNotification = new AsyncAutoResetEvent();
        // Continuations run elsewhere: whoever awaits Started must not run on (and block) the subscription's loop.
        private readonly TaskCompletionSource<object?> _started
            = new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly InterlockedBoolean _notificationRaised = new InterlockedBoolean();
        private readonly ILogger _logger;

        public AllStreamSubscription(
            long? continueAfterPosition,
            IReadonlyStreamStore readonlyStreamStore,
            IObservable<Unit> streamStoreAppendedNotification,
            AllStreamMessageReceived streamMessageReceived,
            AllSubscriptionDropped? subscriptionDropped,
            HasCaughtUp? hasCaughtUp,
            bool prefetchJsonData,
            string? name,
            ILoggerFactory? loggerFactory = null)
        {
            _logger = (loggerFactory ?? NullLoggerFactory.Instance).CreateLogger<AllStreamSubscription>();
            FromPosition = continueAfterPosition;
            LastPosition = continueAfterPosition;
            _nextPosition = continueAfterPosition + 1 ?? Position.Start;
            _readonlyStreamStore = readonlyStreamStore;
            _streamMessageReceived = streamMessageReceived;
            _prefetchJsonData = prefetchJsonData;
            _subscriptionDropped = subscriptionDropped ?? ((_, __, ___) => { });
            _hasCaughtUp = hasCaughtUp ?? (_ => { });
            Name = string.IsNullOrWhiteSpace(name) ? Guid.NewGuid().ToString() : name;

            readonlyStreamStore.OnDispose += OnStoreDisposed;

            _notification = streamStoreAppendedNotification.Subscribe(_ =>
            {
                _streamStoreNotification.Set();
            });

            Task.Run(PullAndPush);

            _logger.LogInformation(
                "AllStream subscription created {name} continuing after position {position}",
                Name,
                continueAfterPosition?.ToString() ?? "<null>");
        }

        /// <inheritdoc />
        public string Name { get; }

        /// <inheritdoc />
        public long? FromPosition { get; }

        /// <inheritdoc />
        public long? LastPosition { get; private set; }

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

            // The drop is notified by the loop when it notices, never from here: applications block in that
            // callback (they wait and subscribe again), which must not hold up whoever disposes.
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
            try
            {
                if (FromPosition == Position.End)
                {
                    await Initialize().ConfigureAwait(false);
                }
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
                    // Continue after it, or the same page would be read over and over.
                    if (page.NextPosition > _nextPosition)
                    {
                        _nextPosition = page.NextPosition;
                    }

                    if ((!lastHasCaughtUp.HasValue && page.IsEnd) ||
                       ((!lastHasCaughtUp.HasValue || lastHasCaughtUp.Value != page.IsEnd)
                       && page.Messages.Length > 0))
                    {
                        // Only raise if the state changes and there were messages read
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
                catch (OperationCanceledException)
                {
                    NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                    throw;
                }
            }
        }

        private async Task Initialize()
        {
            long headPosition;
            try
            {
                // Get the last stream version and subscribe from there.
                headPosition = await _readonlyStreamStore.ReadHeadPosition(_disposed.Token)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (EndedByDisposal(ex))
            {
                NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error reading stream {name}", Name);
                NotifySubscriptionDropped(SubscriptionDroppedReason.StreamStoreError, ex);
                throw;
            }

            // Only new messages, i.e. the ones after the current last one. The head position of an empty
            // store is -1, so this is 0 there. (Position 0 is the first message, not an empty store.)
            _nextPosition = headPosition + 1;
        }

        private async Task<ReadAllPage> Pull()
        {
            ReadAllPage readAllPage;
            try
            {
                readAllPage = await _readonlyStreamStore
                    .ReadAllForwards(_nextPosition, MaxCountPerRead, _prefetchJsonData, _disposed.Token)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (EndedByDisposal(ex))
            {
                NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error reading all stream {name}", Name);
                NotifySubscriptionDropped(SubscriptionDroppedReason.StreamStoreError, ex);
                throw;
            }
            return readAllPage;
        }

        /// <summary>
        ///     Whether a read failed because the subscription or the store was disposed. A read that the
        ///     disposal interrupts can fail in any way, which is not an error of the store.
        /// </summary>
        private bool EndedByDisposal(Exception exception)
            => exception is ObjectDisposedException or OperationCanceledException
               || _disposed.IsCancellationRequested;

        private async Task Push(ReadAllPage page)
        {
            foreach (var message in page.Messages)
            {
                if (_disposed.IsCancellationRequested)
                {
                    NotifySubscriptionDropped(SubscriptionDroppedReason.Disposed);
                    _disposed.Token.ThrowIfCancellationRequested();
                }
                _nextPosition = message.Position + 1;
                LastPosition = message.Position;
                try
                {
                    await _streamMessageReceived(this, message, _disposed.Token).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Exception with subscriber receiving message {name}. Message: {message}.",
                        Name,
                        message);
                    NotifySubscriptionDropped(SubscriptionDroppedReason.SubscriberError, ex);
                    throw;
                }
            }
        }

        private void NotifySubscriptionDropped(SubscriptionDroppedReason reason, Exception? exception = null)
        {
            if (_notificationRaised.CompareExchange(true, false))
            {
                return;
            }
            try
            {
                _logger.LogInformation(exception, "All stream subscription dropped {name}. Reason: {reason}", Name, reason);
                _subscriptionDropped.Invoke(this, reason, exception);
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    ex,
                    "Error notifying subscriber that subscription has been dropped ({name}).",
                    Name);
            }
            finally
            {
                // A dropped subscription never continues; the subscriber creates a new one.
                ReleaseStore();
            }
        }
    }
}
