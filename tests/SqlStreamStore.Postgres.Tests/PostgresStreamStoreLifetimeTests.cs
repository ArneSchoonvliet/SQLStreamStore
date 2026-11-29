namespace SqlStreamStore
{
    using System;
    using System.Runtime.CompilerServices;
    using System.Threading;
    using System.Threading.Tasks;
    using Shouldly;
    using SqlStreamStore.Infrastructure;
    using SqlStreamStore.Streams;
    using SqlStreamStore.Subscriptions;
    using SqlStreamStore.TestUtils;
    using Xunit;

    /// <summary>
    ///     What a store and its subscriptions hold on to, and when they let go. A store usually lives as
    ///     long as the application while subscriptions come and go, so whatever a subscription leaves
    ///     behind in the store adds up.
    /// </summary>
    public class PostgresStreamStoreLifetimeTests : IClassFixture<PostgresStreamStoreFixturePool>
    {
        // The schema of the pool's default fixture, which has the tables.
        private const string Schema = "dbo";

        private readonly PostgresStreamStoreFixturePool _fixturePool;
        private readonly ITestOutputHelper _output;

        public PostgresStreamStoreLifetimeTests(PostgresStreamStoreFixturePool fixturePool, ITestOutputHelper output)
        {
            _fixturePool = fixturePool;
            _output = output;
        }

        [Fact]
        public async Task Disposing_the_store_disposes_the_notifier_it_created()
        {
            using var fixture = await _fixturePool.Get(_output);
            var notifier = new SpyNotifier();
            var store = CreateStore(fixture, notifier);
            using(var subscription = store.SubscribeToAll(Position.None, (_, __, ___) => Task.CompletedTask))
            {
                await subscription.Started.WithTimeout();
            }

            store.Dispose();

            notifier.IsDisposed.ShouldBeTrue();
        }

        [Fact]
        public async Task Disposing_a_store_that_never_had_a_subscription_does_not_create_a_notifier()
        {
            using var fixture = await _fixturePool.Get(_output);
            var notifiersCreated = 0;
            var store = new PostgresStreamStore(new PostgresStreamStoreSettings(fixture.ConnectionString)
            {
                Schema = Schema,
                CreateStreamStoreNotifier = _ =>
                {
                    notifiersCreated++;
                    return new SpyNotifier();
                }
            });

            store.Dispose();

            notifiersCreated.ShouldBe(0);
        }

        [Fact]
        public async Task A_disposed_subscription_no_longer_listens_to_the_notifier()
        {
            using var fixture = await _fixturePool.Get(_output);
            var notifier = new SpyNotifier();
            using var store = CreateStore(fixture, notifier);

            using(var all = store.SubscribeToAll(Position.None, (_, __, ___) => Task.CompletedTask))
            using(var stream = store.SubscribeToStream("stream-1", StreamVersion.None, (_, __, ___) => Task.CompletedTask))
            {
                await all.Started.WithTimeout();
                await stream.Started.WithTimeout();
                notifier.ObserverCount.ShouldBe(2);
            }

            notifier.ObserverCount.ShouldBe(0);
        }

        [Fact]
        public async Task A_dropped_all_subscription_no_longer_listens_to_the_notifier()
        {
            using var fixture = await _fixturePool.Get(_output);
            var notifier = new SpyNotifier();
            using var store = CreateStore(fixture, notifier);
            await store.AppendToStream("stream-1", ExpectedVersion.NoStream, NewMessage());

            var dropped = new TaskCompletionSource<SubscriptionDroppedReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            // Not disposed: a subscriber whose subscription was dropped has no reason to dispose it.
            store.SubscribeToAll(
                Position.None,
                (_, __, ___) => throw new InvalidOperationException("The subscriber fails."),
                (_, reason, __) => dropped.TrySetResult(reason));

            (await dropped.Task.WithTimeout()).ShouldBe(SubscriptionDroppedReason.SubscriberError);
            await Eventually(() => notifier.ObserverCount == 0);
        }

        [Fact]
        public async Task A_dropped_stream_subscription_no_longer_listens_to_the_notifier()
        {
            using var fixture = await _fixturePool.Get(_output);
            var notifier = new SpyNotifier();
            using var store = CreateStore(fixture, notifier);
            await store.AppendToStream("stream-1", ExpectedVersion.NoStream, NewMessage());

            var dropped = new TaskCompletionSource<SubscriptionDroppedReason>(TaskCreationOptions.RunContinuationsAsynchronously);
            store.SubscribeToStream(
                "stream-1",
                StreamVersion.None,
                (_, __, ___) => throw new InvalidOperationException("The subscriber fails."),
                (_, reason, __) => dropped.TrySetResult(reason));

            (await dropped.Task.WithTimeout()).ShouldBe(SubscriptionDroppedReason.SubscriberError);
            await Eventually(() => notifier.ObserverCount == 0);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task The_store_does_not_keep_a_disposed_subscription_alive(bool subscribeToAll)
        {
            using var fixture = await _fixturePool.Get(_output);
            using var store = CreateStore(fixture, new SpyNotifier());

            var subscription = SubscribeAndDispose(store, subscribeToAll);

            // The subscription's loop ends shortly after the disposal; only then can it be collected.
            await Eventually(() =>
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                return !subscription.IsAlive;
            });

            GC.KeepAlive(store);
        }

        // Not inlined, and not async: no local or state machine may keep the subscription alive.
        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference SubscribeAndDispose(PostgresStreamStore store, bool subscribeToAll)
        {
            IDisposable subscription;
            Task started;
            if(subscribeToAll)
            {
                var all = store.SubscribeToAll(Position.None, (_, __, ___) => Task.CompletedTask);
                (subscription, started) = (all, all.Started);
            }
            else
            {
                var stream = store.SubscribeToStream("stream-1", StreamVersion.None, (_, __, ___) => Task.CompletedTask);
                (subscription, started) = (stream, stream.Started);
            }

            started.Wait(TimeSpan.FromSeconds(10)).ShouldBeTrue();
            subscription.Dispose();

            return new WeakReference(subscription);
        }

        private PostgresStreamStore CreateStore(PostgresStreamStoreFixture fixture, IStreamStoreNotifier notifier)
        {
            var settings = new PostgresStreamStoreSettings(fixture.ConnectionString)
            {
                Schema = Schema,
                CreateStreamStoreNotifier = _ => notifier
            };

#if BASELINE
            return new PostgresStreamStore(settings);
#else
            return new PostgresStreamStore(settings, new TestOutputLoggerFactory(_output));
#endif
        }

        private static NewStreamMessage NewMessage() => new NewStreamMessage(Guid.NewGuid(), "type", "{}");

        private static async Task Eventually(Func<bool> condition)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while(!condition())
            {
                timeout.IsCancellationRequested.ShouldBeFalse("The condition was not met in time.");
                await Task.Delay(50);
            }
        }

        /// <summary>
        ///     A notifier that notifies once per subscriber and knows who is still listening.
        /// </summary>
        private sealed class SpyNotifier : IStreamStoreNotifier
        {
            private int _observerCount;

            public int ObserverCount => Volatile.Read(ref _observerCount);

            public bool IsDisposed { get; private set; }

            public IDisposable Subscribe(IObserver<Unit> observer)
            {
                Interlocked.Increment(ref _observerCount);
                observer.OnNext(Unit.Default);

                var unsubscribed = 0;
                return new Unsubscriber(() =>
                {
                    if(Interlocked.Exchange(ref unsubscribed, 1) == 0)
                    {
                        Interlocked.Decrement(ref _observerCount);
                    }
                });
            }

            public void Dispose() => IsDisposed = true;

            private sealed class Unsubscriber : IDisposable
            {
                private readonly Action _unsubscribe;

                public Unsubscriber(Action unsubscribe) => _unsubscribe = unsubscribe;

                public void Dispose() => _unsubscribe();
            }
        }
    }
}
