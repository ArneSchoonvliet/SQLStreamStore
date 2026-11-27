namespace SqlStreamStore.Subscriptions
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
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