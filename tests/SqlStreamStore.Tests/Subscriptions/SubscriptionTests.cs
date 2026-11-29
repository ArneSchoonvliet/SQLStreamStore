namespace SqlStreamStore.Subscriptions
{
    using System;
    using System.Collections.Concurrent;
    using System.Linq;
    using System.Threading;
    using System.Threading.Tasks;
    using Shouldly;
    using SqlStreamStore.Infrastructure;
    using SqlStreamStore.Streams;
    using SqlStreamStore.TestUtils;
    using Xunit;

    /// <summary>
    ///     The read loop of the subscriptions, against a store that hands out the pages a test wants.
    /// </summary>
    public class SubscriptionTests
    {
        private const string StreamId = "stream-1";

        [Fact]
        public async Task Stream_subscription_continues_after_a_page_without_messages()
        {
            // What a store returns when every message on a page has expired: nothing, but not the end either.
            var store = new ScriptedStore
            {
                ReadStream = fromVersion => fromVersion switch
                {
                    0 => StreamPage(fromVersion, nextVersion: 10, isEnd: false),
                    10 => StreamPage(fromVersion, nextVersion: 11, isEnd: true, Message(version: 10)),
                    _ => StreamPage(fromVersion, nextVersion: fromVersion, isEnd: true)
                }
            };
            var received = new TaskCompletionSource<StreamMessage>(TaskCreationOptions.RunContinuationsAsynchronously);

            using(new StreamSubscription(
                StreamId,
                StreamVersion.None,
                store,
                store.Notifications,
                (_, message, __) =>
                {
                    received.TrySetResult(message);
                    return Task.CompletedTask;
                },
                null,
                null,
                true,
                null))
            {
                (await received.Task.WithTimeout()).StreamVersion.ShouldBe(10);
            }

            store.StreamReads.Take(2).ShouldBe(new[] { 0, 10 });
        }

        [Fact]
        public async Task All_subscription_continues_after_a_page_without_messages()
        {
            var store = new ScriptedStore
            {
                ReadAll = fromPosition => fromPosition switch
                {
                    0 => AllPage(fromPosition, nextPosition: 10, isEnd: false),
                    10 => AllPage(fromPosition, nextPosition: 11, isEnd: true, Message(position: 10)),
                    _ => AllPage(fromPosition, nextPosition: fromPosition, isEnd: true)
                }
            };
            var received = new TaskCompletionSource<StreamMessage>(TaskCreationOptions.RunContinuationsAsynchronously);

            using(new AllStreamSubscription(
                Position.None,
                store,
                store.Notifications,
                (_, message, __) =>
                {
                    received.TrySetResult(message);
                    return Task.CompletedTask;
                },
                null,
                null,
                true,
                null))
            {
                (await received.Task.WithTimeout()).Position.ShouldBe(10);
            }

            store.AllReads.Take(2).ShouldBe(new long[] { 0, 10 });
        }

        [Fact]
        public async Task Stream_subscription_does_not_go_back_when_the_stream_does_not_exist_yet()
        {
            // A stream that does not exist has -1 as its next version.
            var notFound = 0;
            var store = new ScriptedStore
            {
                ReadStream = fromVersion => Interlocked.Increment(ref notFound) == 1
                    ? new ReadStreamPage(StreamId, PageReadStatus.StreamNotFound, fromVersion, -1, -1, -1, ReadDirection.Forward, true)
                    : StreamPage(fromVersion, nextVersion: 1, isEnd: true, Message(version: 0))
            };
            var received = new TaskCompletionSource<StreamMessage>(TaskCreationOptions.RunContinuationsAsynchronously);

            using(new StreamSubscription(
                StreamId,
                StreamVersion.None,
                store,
                store.Notifications,
                (_, message, __) =>
                {
                    received.TrySetResult(message);
                    return Task.CompletedTask;
                },
                null,
                null,
                true,
                null))
            {
                store.Notifications.OnNext(Unit.Default);

                (await received.Task.WithTimeout()).StreamVersion.ShouldBe(0);
            }

            store.StreamReads.Take(2).ShouldBe(new[] { 0, 0 });
        }

        [Fact]
        public async Task When_the_head_of_the_stream_cannot_be_read_then_started_fails_instead_of_never_completing()
        {
            var store = new ScriptedStore { ReadStreamBackwardsError = new InvalidOperationException("No database.") };
            var dropped = new TaskCompletionSource<SubscriptionDroppedReason>(TaskCreationOptions.RunContinuationsAsynchronously);

            using(var subscription = new StreamSubscription(
                StreamId,
                StreamVersion.End,
                store,
                store.Notifications,
                (_, __, ___) => Task.CompletedTask,
                (_, reason, __) => dropped.TrySetResult(reason),
                null,
                true,
                null))
            {
                var exception = await Should.ThrowAsync<InvalidOperationException>(() => subscription.Started.WithTimeout());

                exception.Message.ShouldBe("No database.");
                (await dropped.Task.WithTimeout()).ShouldBe(SubscriptionDroppedReason.StreamStoreError);
            }
        }

        [Fact]
        public async Task When_the_head_of_the_store_cannot_be_read_then_started_fails_instead_of_never_completing()
        {
            var store = new ScriptedStore { ReadHeadPositionError = new InvalidOperationException("No database.") };
            var dropped = new TaskCompletionSource<SubscriptionDroppedReason>(TaskCreationOptions.RunContinuationsAsynchronously);

            using(var subscription = new AllStreamSubscription(
                Position.End,
                store,
                store.Notifications,
                (_, __, ___) => Task.CompletedTask,
                (_, reason, __) => dropped.TrySetResult(reason),
                null,
                true,
                null))
            {
                var exception = await Should.ThrowAsync<InvalidOperationException>(() => subscription.Started.WithTimeout());

                exception.Message.ShouldBe("No database.");
                (await dropped.Task.WithTimeout()).ShouldBe(SubscriptionDroppedReason.StreamStoreError);
            }
        }

        [Fact]
        public async Task When_all_subscription_is_disposed_during_a_read_then_should_drop_with_reason_Disposed()
        {
            var store = new ScriptedStore();
            var dropped = new TaskCompletionSource<SubscriptionDroppedReason>(TaskCreationOptions.RunContinuationsAsynchronously);

            var subscription = new AllStreamSubscription(
                Position.None,
                store,
                store.Notifications,
                (_, __, ___) => Task.CompletedTask,
                (_, reason, __) => dropped.TrySetResult(reason),
                null,
                true,
                null);
            await store.Reading.Task.WithTimeout();

            subscription.Dispose();

            (await dropped.Task.WithTimeout()).ShouldBe(SubscriptionDroppedReason.Disposed);
        }

        [Fact]
        public async Task When_stream_subscription_is_disposed_during_a_read_then_should_drop_with_reason_Disposed()
        {
            var store = new ScriptedStore();
            var dropped = new TaskCompletionSource<SubscriptionDroppedReason>(TaskCreationOptions.RunContinuationsAsynchronously);

            var subscription = new StreamSubscription(
                StreamId,
                StreamVersion.None,
                store,
                store.Notifications,
                (_, __, ___) => Task.CompletedTask,
                (_, reason, __) => dropped.TrySetResult(reason),
                null,
                true,
                null);
            await store.Reading.Task.WithTimeout();

            subscription.Dispose();

            (await dropped.Task.WithTimeout()).ShouldBe(SubscriptionDroppedReason.Disposed);
        }

        private static StreamMessage Message(int version = 0, long position = 0)
            => new StreamMessage(StreamId, Guid.NewGuid(), version, position, DateTime.UtcNow, "type", null, "{}");

        private static ReadStreamPage StreamPage(int fromVersion, int nextVersion, bool isEnd, params StreamMessage[] messages)
            => new ReadStreamPage(
                StreamId,
                PageReadStatus.Success,
                fromVersion,
                nextVersion,
                lastStreamVersion: 10,
                lastStreamPosition: 10,
                ReadDirection.Forward,
                isEnd,
                messages: messages);

        private static ReadAllPage AllPage(long fromPosition, long nextPosition, bool isEnd, params StreamMessage[] messages)
            => new ReadAllPage(
                fromPosition,
                nextPosition,
                isEnd,
                ReadDirection.Forward,
                (_, __) => throw new NotSupportedException(),
                messages);

        /// <summary>
        ///     A store that only reads forwards, returns what the test scripted, and records what was asked.
        ///     Without a script a read lasts until it is cancelled and then fails the way a driver can when
        ///     it is interrupted: not with a cancellation.
        /// </summary>
        private sealed class ScriptedStore : IReadonlyStreamStore
        {
            public Subject<Unit> Notifications { get; } = new Subject<Unit>();

            public Func<int, ReadStreamPage> ReadStream { get; set; }

            public Func<long, ReadAllPage> ReadAll { get; set; }

            public Exception ReadStreamBackwardsError { get; set; }

            public Exception ReadHeadPositionError { get; set; }

            public ConcurrentQueue<int> StreamReads { get; } = new ConcurrentQueue<int>();

            public ConcurrentQueue<long> AllReads { get; } = new ConcurrentQueue<long>();

            /// <summary>Completes when an unscripted read has started.</summary>
            public TaskCompletionSource<Unit> Reading { get; }
                = new TaskCompletionSource<Unit>(TaskCreationOptions.RunContinuationsAsynchronously);

            public event Action OnDispose
            {
                add { }
                remove { }
            }

            public Task<ReadStreamPage> ReadStreamForwards(
                StreamId streamId,
                int fromVersionInclusive,
                int maxCount,
                bool prefetchJsonData = true,
                CancellationToken cancellationToken = default)
            {
                StreamReads.Enqueue(fromVersionInclusive);
                return ReadStream == null
                    ? InterruptedRead<ReadStreamPage>(cancellationToken)
                    : Task.FromResult(ReadStream(fromVersionInclusive));
            }

            public Task<ReadAllPage> ReadAllForwards(
                long fromPositionInclusive,
                int maxCount,
                bool prefetchJsonData = true,
                CancellationToken cancellationToken = default)
            {
                AllReads.Enqueue(fromPositionInclusive);
                return ReadAll == null
                    ? InterruptedRead<ReadAllPage>(cancellationToken)
                    : Task.FromResult(ReadAll(fromPositionInclusive));
            }

            private async Task<T> InterruptedRead<T>(CancellationToken cancellationToken)
            {
                Reading.TrySetResult(Unit.Default);
                try
                {
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                }
                catch(OperationCanceledException)
                { }

                throw new InvalidOperationException("The connection was closed.");
            }

            public Task<ReadStreamPage> ReadStreamBackwards(
                StreamId streamId,
                int fromVersionInclusive,
                int maxCount,
                bool prefetchJsonData = true,
                CancellationToken cancellationToken = default)
                => Task.FromException<ReadStreamPage>(ReadStreamBackwardsError ?? new NotSupportedException());

            public Task<long> ReadHeadPosition(CancellationToken cancellationToken = default)
                => Task.FromException<long>(ReadHeadPositionError ?? new NotSupportedException());

            public Task<ReadAllPage> ReadAllBackwards(
                long fromPositionInclusive,
                int maxCount,
                bool prefetchJsonData = true,
                CancellationToken cancellationToken = default)
                => throw new NotSupportedException();

            public IStreamSubscription SubscribeToStream(
                StreamId streamId,
                int? continueAfterVersion,
                StreamMessageReceived streamMessageReceived,
                SubscriptionDropped subscriptionDropped = null,
                HasCaughtUp hasCaughtUp = null,
                bool prefetchJsonData = true,
                string name = null)
                => throw new NotSupportedException();

            public IAllStreamSubscription SubscribeToAll(
                long? continueAfterPosition,
                AllStreamMessageReceived streamMessageReceived,
                AllSubscriptionDropped subscriptionDropped = null,
                HasCaughtUp hasCaughtUp = null,
                bool prefetchJsonData = true,
                string name = null)
                => throw new NotSupportedException();

            public Task<long> ReadStreamHeadPosition(StreamId streamId, CancellationToken cancellationToken = default)
                => throw new NotSupportedException();

            public Task<int> ReadStreamHeadVersion(StreamId streamId, CancellationToken cancellationToken = default)
                => throw new NotSupportedException();

            public Task<StreamMetadataResult> GetStreamMetadata(string streamId, CancellationToken cancellationToken = default)
                => throw new NotSupportedException();

            public Task<ListStreamsPage> ListStreams(
                int maxCount = 100,
                string continuationToken = default,
                CancellationToken cancellationToken = default)
                => throw new NotSupportedException();

            public Task<ListStreamsPage> ListStreams(
                Pattern pattern,
                int maxCount = 100,
                string continuationToken = default,
                CancellationToken cancellationToken = default)
                => throw new NotSupportedException();

            public void Dispose()
            { }
        }
    }
}
