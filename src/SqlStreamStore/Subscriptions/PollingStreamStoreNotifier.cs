namespace SqlStreamStore.Subscriptions
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using SqlStreamStore.Infrastructure;
    using Microsoft.Extensions.Logging;
    using Microsoft.Extensions.Logging.Abstractions;

    /// <summary>
    ///     Represents an implementation of <see cref="IStreamStoreNotifier"/> that polls
    ///     the target stream store for new message.
    /// </summary>
    public sealed class PollingStreamStoreNotifier : IStreamStoreNotifier
    {
        private readonly CancellationTokenSource _disposed = new CancellationTokenSource();
        private readonly Func<CancellationToken, Task<long>> _readHeadPosition;
        private readonly int _interval;
        private readonly Subject<Unit> _storeAppended = new Subject<Unit>();
        private readonly ILogger _logger;

        /// <summary>
        ///     Initializes a new instance of of <see cref="PollingStreamStoreNotifier"/>.
        /// </summary>
        /// <param name="readonlyStreamStore">The store to poll.</param>
        /// <param name="interval">The interval to poll in milliseconds. Default is 1000.</param>
        /// <param name="loggerFactory">Creates the logger of the notifier. <c>null</c> disables logging.</param>
        public PollingStreamStoreNotifier(
            IReadonlyStreamStore readonlyStreamStore,
            int interval = 1000,
            ILoggerFactory? loggerFactory = null)
            : this(readonlyStreamStore.ReadHeadPosition, interval, loggerFactory)
        {}

        /// <summary>
        ///     Initializes a new instance of of <see cref="PollingStreamStoreNotifier"/>.
        /// </summary>
        /// <param name="readHeadPosition">An operation to read the head position of a store.</param>
        /// <param name="interval">The interval to poll in milliseconds. Default is 1000.</param>
        /// <param name="loggerFactory">Creates the logger of the notifier. <c>null</c> disables logging.</param>
        public PollingStreamStoreNotifier(
            Func<CancellationToken, Task<long>> readHeadPosition,
            int interval = 1000,
            ILoggerFactory? loggerFactory = null)
        {
            _logger = (loggerFactory ?? NullLoggerFactory.Instance).CreateLogger<PollingStreamStoreNotifier>();
            _readHeadPosition = readHeadPosition;
            _interval = interval;
            Task.Run(Poll);
        }

        /// <summary>
        ///     Stops polling the store.
        /// </summary>
        public void Dispose()
        {
            _disposed.Cancel();
        }

        /// <inheritdoc />
        public IDisposable Subscribe(IObserver<Unit> observer) => _storeAppended.Subscribe(observer);

        private async Task Poll()
        {
            long headPosition = -1;
            long previousHeadPosition = headPosition;
            while (!_disposed.IsCancellationRequested)
            {
                try
                {
                    headPosition = await _readHeadPosition(_disposed.Token).ConfigureAwait(false);
                    _logger.LogTrace("Polling head position {headPosition}. Previous {previousHeadPosition}",
                        headPosition, previousHeadPosition);
                }
                catch(Exception) when(_disposed.IsCancellationRequested)
                {
                    return;
                }
                catch(Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Exception occurred polling stream store for messages. HeadPosition: {headPosition}",
                        headPosition);
                }

                if(headPosition > previousHeadPosition)
                {
                    _storeAppended.OnNext(Unit.Default);
                    previousHeadPosition = headPosition;
                }
                else
                {
                    try
                    {
                        await Task.Delay(_interval, _disposed.Token).ConfigureAwait(false);
                    }
                    catch(OperationCanceledException)
                    {
                        return;
                    }
                }
            }
        }
    }
}