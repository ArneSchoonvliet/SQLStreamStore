namespace SqlStreamStore.Subscriptions
{
    using System;
    using System.Collections.Concurrent;
    using System.Threading;
    using System.Threading.Tasks;
    using Microsoft.Extensions.Logging;
    using Shouldly;
    using SqlStreamStore.Infrastructure;
    using SqlStreamStore.TestUtils;
    using Xunit;

    public class PollingStreamStoreNotifierTests
    {
        [Fact]
        public async Task When_exception_occurs_reading_head_position_then_polling_should_continue()
        {
            int readHeadCount = 0;

            Task<long> ReadHeadPosition(CancellationToken _)
            {
                readHeadCount++;
                if(readHeadCount % 2 == 0)
                {
                    throw new Exception("oops");
                }

                return Task.FromResult((long) readHeadCount);
            }

            using(var notifier = new PollingStreamStoreNotifier(ReadHeadPosition, 10))
            {
                int received = 0;
                var tcs = new TaskCompletionSource<Unit>();
                notifier.Subscribe(new Observer(() =>
                {
                    received++;
                    if(received > 5)
                    {
                        tcs.SetResult(Unit.Default);
                    }
                }));

                await tcs.Task.WithTimeout();
            }
        }

        [Fact]
        public async Task When_disposed_while_reading_the_head_position_then_should_stop_without_logging_an_error()
        {
            var reading = new TaskCompletionSource<Unit>(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancelled = new TaskCompletionSource<Unit>(TaskCreationOptions.RunContinuationsAsynchronously);
            var readHeadCount = 0;
            var loggerFactory = new RecordingLoggerFactory();

            // As a store does: the read ends when the notifier is disposed.
            async Task<long> ReadHeadPosition(CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref readHeadCount);
                reading.TrySetResult(Unit.Default);
                try
                {
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                }
                catch(OperationCanceledException)
                {
                    cancelled.TrySetResult(Unit.Default);
                    throw;
                }

                return 0;
            }

#if BASELINE
            // The released package logs with LibLog, which this test cannot see: only the polling is checked.
            var notifier = new PollingStreamStoreNotifier(ReadHeadPosition, 10);
#else
            var notifier = new PollingStreamStoreNotifier(ReadHeadPosition, 10, loggerFactory);
#endif
            await reading.Task.WithTimeout();

            notifier.Dispose();

            await cancelled.Task.WithTimeout();
            // Time to log, and to poll again, if it were to do either.
            await Task.Delay(200);
            loggerFactory.Errors.ShouldBeEmpty();
            readHeadCount.ShouldBe(1);
        }

        private sealed class RecordingLoggerFactory : ILoggerFactory, ILogger
        {
            public ConcurrentQueue<string> Errors { get; } = new ConcurrentQueue<string>();

            public ILogger CreateLogger(string categoryName) => this;

            public void AddProvider(ILoggerProvider provider)
            { }

            public bool IsEnabled(LogLevel logLevel) => true;

            public IDisposable BeginScope<TState>(TState state) => null;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception exception,
                Func<TState, Exception, string> formatter)
            {
                if(logLevel >= LogLevel.Error)
                {
                    Errors.Enqueue(formatter(state, exception));
                }
            }

            public void Dispose()
            { }
        }

        private sealed class Observer : IObserver<Unit>
        {
            private readonly Action _onNext;

            public Observer(Action onNext) => _onNext = onNext;

            public void OnNext(Unit value) => _onNext();

            public void OnError(Exception error)
            { }

            public void OnCompleted()
            { }
        }
    }
}