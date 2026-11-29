namespace SqlStreamStore
{
    using System;
    using System.Collections.Generic;
    using System.Diagnostics;
    using System.Linq;
    using System.Threading;
    using System.Threading.Tasks;
    using Npgsql;
    using Shouldly;
    using SqlStreamStore.Streams;
    using Xunit;

    // Reading while another writer has taken a position and has not committed yet: the reader sees a gap
    // and must not go past it, or the message that lands there is never delivered. These tests hold a real
    // append between taking its position and committing.
    public partial class PostgresStreamStoreApplicationSetupAcceptanceTests
    {
        private static readonly TimeSpan s_released = TimeSpan.FromSeconds(60);

        [Fact, Trait("Category", "Gaps")]
        public async Task When_an_append_has_not_committed_yet_then_read_all_forwards_should_wait_for_it()
        {
            var store = Fixture.Store;
            await store.AppendToStream("stream-a", ExpectedVersion.NoStream, CreateNewStreamMessages(1));

            await using (var held = await HoldAppend("stream-a", CreateNewStreamMessages(2)))
            {
                await store.AppendToStream("stream-b", ExpectedVersion.NoStream, CreateNewStreamMessages(3));

                var read = store.ReadAllForwards(Position.Start, 10);
                await ShouldStillBeWaiting(read, TimeSpan.FromSeconds(1), "the read went past a position that was still being written");

                await held.Commit();
                var page = await read.WaitAsync(s_released);

                page.Messages.Select(message => message.MessageId).ShouldBe(MessageIds(1, 2, 3));
                page.Messages.Select(message => message.Position)
                    .ShouldBe(Enumerable.Range(0, 3).Select(offset => page.Messages[0].Position + offset));
                page.IsEnd.ShouldBeTrue();
            }
        }

        [Fact, Trait("Category", "Gaps")]
        public async Task When_an_append_has_not_committed_yet_then_all_subscription_should_receive_every_message_in_order()
        {
            var store = Fixture.Store;
            var received = new List<Guid>();
            var receivedOne = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var receivedThree = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            await store.AppendToStream("stream-a", ExpectedVersion.NoStream, CreateNewStreamMessages(1));

            using (var subscription = store.SubscribeToAll(
                       null,
                       (_, message, __) =>
                       {
                           lock (received)
                           {
                               received.Add(message.MessageId);
                               if (received.Count == 1)
                               {
                                   receivedOne.TrySetResult(true);
                               }
                               if (received.Count == 3)
                               {
                                   receivedThree.TrySetResult(true);
                               }
                           }
                           return Task.CompletedTask;
                       }))
            {
                await receivedOne.Task.WaitAsync(s_released);

                await using (var held = await HoldAppend("stream-a", CreateNewStreamMessages(2)))
                {
                    await store.AppendToStream("stream-b", ExpectedVersion.NoStream, CreateNewStreamMessages(3));

                    // Longer than the interval at which the subscription looks for new messages, so that it
                    // has seen message 3 and had the chance to deliver it before message 2.
                    await Task.Delay(TimeSpan.FromSeconds(3));
                    lock (received)
                    {
                        received.ToArray().ShouldBe(MessageIds(1), "a message was delivered past a position that was still being written");
                    }

                    await held.Commit();
                    await receivedThree.Task.WaitAsync(s_released);
                }

                lock (received)
                {
                    received.ToArray().ShouldBe(MessageIds(1, 2, 3));
                }
            }
        }

        [Fact, Trait("Category", "Gaps")]
        public async Task When_an_append_is_rolled_back_then_read_all_forwards_should_continue_past_the_gap()
        {
            var store = Fixture.Store;
            await store.AppendToStream("stream-a", ExpectedVersion.NoStream, CreateNewStreamMessages(1));

            await using (var held = await HoldAppend("stream-a", CreateNewStreamMessages(2)))
            {
                await store.AppendToStream("stream-b", ExpectedVersion.NoStream, CreateNewStreamMessages(3));

                var read = store.ReadAllForwards(Position.Start, 10);
                await ShouldStillBeWaiting(read, TimeSpan.FromSeconds(1), "the read went past a position that was still being written");

                await held.RollBack();
                var page = await read.WaitAsync(s_released);

                page.Messages.Select(message => message.MessageId).ShouldBe(MessageIds(1, 3));
                page.IsEnd.ShouldBeTrue();

                await store.AppendToStream("stream-b", 0, CreateNewStreamMessages(4));
                (await store.ReadAllForwards(page.NextPosition, 10)).Messages
                    .Select(message => message.MessageId)
                    .ShouldBe(MessageIds(4));
            }
        }

        [Fact, Trait("Category", "Gaps")]
        public async Task When_a_page_had_a_gap_and_the_position_after_the_page_is_a_gap_too_then_the_page_should_not_be_the_end()
        {
            var store = Fixture.Store;
            await store.AppendToStream("stream-a", ExpectedVersion.NoStream, CreateNewStreamMessages(1));

            await using (var held = await HoldAppend("stream-a", CreateNewStreamMessages(2)))
            {
                await store.AppendToStream("stream-b", ExpectedVersion.NoStream, CreateNewStreamMessages(3));
                // Deleting this message leaves a gap right after the page, with messages after it.
                await store.AppendToStream("stream-c", ExpectedVersion.NoStream, CreateNewStreamMessages(4));
                await store.DeleteMessage("stream-c", MessageIds(4)[0]);
                await store.AppendToStream("stream-d", ExpectedVersion.NoStream, CreateNewStreamMessages(5));

                var read = store.ReadAllForwards(Position.Start, 2);
                await ShouldStillBeWaiting(read, TimeSpan.FromSeconds(1), "the read went past a position that was still being written");

                await held.RollBack();
                var page = await read.WaitAsync(s_released);

                page.Messages.Select(message => message.MessageId).ShouldBe(MessageIds(1, 3));
                page.IsEnd.ShouldBeFalse("there is a message after this page");
                (await store.ReadAllForwards(page.NextPosition, 10)).Messages
                    .Select(message => message.MessageId)
                    .ShouldContain(MessageIds(5)[0]);
            }
        }

        private static Guid[] MessageIds(params int[] messageNumbers)
            => CreateNewStreamMessages(messageNumbers).Select(message => message.MessageId).ToArray();

        private static async Task ShouldStillBeWaiting(Task task, TimeSpan duration, string because)
        {
            var first = await Task.WhenAny(task, Task.Delay(duration));
            if (task.IsFaulted)
            {
                await task;
            }
            first.ShouldNotBe(task, because);
        }

        /// <summary>
        ///     Starts an append to a stream that exists and holds it after it has taken its position and
        ///     before it commits, by locking the row of the stream that the append updates last.
        /// </summary>
        private async Task<HeldAppend> HoldAppend(string streamId, NewStreamMessage[] messages)
        {
            var connection = new NpgsqlConnection(((PostgresStreamStoreFixture) Fixture).ConnectionString);
            await connection.OpenAsync();
            var transaction = await connection.BeginTransactionAsync();
            using (var command = new NpgsqlCommand(
                       $"SELECT 1 FROM {DefaultSchema}.streams WHERE id_original = @id FOR UPDATE",
                       connection,
                       transaction))
            {
                command.Parameters.AddWithValue("id", streamId);
                (await command.ExecuteScalarAsync()).ShouldNotBeNull("the stream to hold an append on must exist");
            }

            var cancel = new CancellationTokenSource();
            var append = Fixture.Store.AppendToStream(streamId, ExpectedVersion.Any, messages, cancel.Token);
            var held = new HeldAppend(connection, transaction, cancel, append);

            try
            {
                var waited = Stopwatch.StartNew();
                while (true)
                {
                    // Is someone waiting for this transaction? Asked of pg_locks, which is live;
                    // pg_stat_activity shows a transaction what it saw the first time it looked.
                    using (var command = new NpgsqlCommand(
                               "SELECT count(*) FROM pg_locks WHERE NOT granted AND locktype = 'transactionid' "
                               + "AND transactionid = pg_current_xact_id()::xid",
                               connection,
                               transaction))
                    {
                        if ((long) await command.ExecuteScalarAsync() > 0)
                        {
                            return held;
                        }
                    }

                    if (append.IsCompleted)
                    {
                        await append;
                        throw new InvalidOperationException("The append finished instead of being held.");
                    }
                    if (waited.Elapsed > s_released)
                    {
                        throw new TimeoutException("The append did not get to the point where it is held.");
                    }

                    await Task.Delay(50);
                }
            }
            catch
            {
                await held.DisposeAsync();
                throw;
            }
        }

        private sealed class HeldAppend : IAsyncDisposable
        {
            private readonly NpgsqlConnection _connection;
            private readonly NpgsqlTransaction _lock;
            private readonly CancellationTokenSource _cancel;
            private readonly Task _append;
            private bool _released;

            public HeldAppend(NpgsqlConnection connection, NpgsqlTransaction @lock, CancellationTokenSource cancel, Task append)
            {
                _connection = connection;
                _lock = @lock;
                _cancel = cancel;
                _append = append;
            }

            /// <summary>Lets the append commit.</summary>
            public async Task Commit()
            {
                _released = true;
                await _lock.CommitAsync();
                await _append.WaitAsync(s_released);
            }

            /// <summary>Makes the append fail, which leaves the position it took unused for good.</summary>
            public async Task RollBack()
            {
                _released = true;
                _cancel.Cancel();
                var exception = await Record.ExceptionAsync(() => _append.WaitAsync(s_released));
                exception.ShouldNotBeNull("the held append should have been cancelled");
                await _lock.RollbackAsync();
            }

            public async ValueTask DisposeAsync()
            {
                if (!_released)
                {
                    _cancel.Cancel();
                    await _lock.RollbackAsync();
                    await Record.ExceptionAsync(() => _append.WaitAsync(s_released));
                }

                await _lock.DisposeAsync();
                await _connection.DisposeAsync();
                _cancel.Dispose();
            }
        }
    }
}
