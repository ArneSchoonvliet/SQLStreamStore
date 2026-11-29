// Enlist does not exist in a released package yet, so a baseline run (see tests/README.md) leaves this out.
#if !BASELINE
namespace SqlStreamStore
{
    using System;
    using System.Linq;
    using System.Threading;
    using System.Threading.Tasks;
    using Npgsql;
    using Shouldly;
    using SqlStreamStore.Streams;
    using Xunit;

    /// <summary>
    ///     Tests for <see cref="PostgresStreamStore.Enlist"/>, modelled on a transactional inbox:
    ///     claim an inbox row and write to streams atomically, in a transaction the caller owns.
    /// </summary>
    public class EnlistedStreamWriterTests : IClassFixture<PostgresStreamStoreFixturePool>
    {
        private readonly PostgresStreamStoreFixturePool _fixturePool;
        private readonly ITestOutputHelper _output;

        public EnlistedStreamWriterTests(PostgresStreamStoreFixturePool fixturePool, ITestOutputHelper output)
        {
            _fixturePool = fixturePool;
            _output = output;
        }

        [Fact]
        public async Task Commit_makes_stream_append_and_inbox_update_visible_together()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            var inboxId = await SeedInbox(store);

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            await using(var tx = await connection.BeginTransactionAsync())
            {
                await MarkInboxProcessed(tx, inboxId);
                var result = await store.Enlist(tx).AppendToStream("order-1", ExpectedVersion.NoStream, Messages(1, 2));

                result.CurrentVersion.ShouldBe(1);

                // Not visible to anybody else until commit.
                (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Status
                    .ShouldBe(PageReadStatus.StreamNotFound);

                await tx.CommitAsync();
            }

            var page = await store.ReadStreamForwards("order-1", StreamVersion.Start, 10);
            page.Messages.Select(m => m.MessageId).ShouldBe(new[] { Id(1), Id(2) });
            (await IsInboxProcessed(store, inboxId)).ShouldBeTrue();
        }

        [Fact]
        public async Task Rollback_discards_stream_append_and_inbox_update()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            var inboxId = await SeedInbox(store);

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            await using(var tx = await connection.BeginTransactionAsync())
            {
                await MarkInboxProcessed(tx, inboxId);
                await store.Enlist(tx).AppendToStream("order-1", ExpectedVersion.NoStream, Messages(1));
                await tx.RollbackAsync();
            }

            (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Status
                .ShouldBe(PageReadStatus.StreamNotFound);
            (await IsInboxProcessed(store, inboxId)).ShouldBeFalse();
            (await store.ReadHeadPosition()).ShouldBe(Position.End);
        }

        [Fact]
        public async Task Code_written_against_IStreamWriter_works_with_the_store_and_with_an_enlisted_writer()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;

            // The handler has no idea whether there is an outer transaction.
            static Task Handle(IStreamWriter writer, string streamId, int messageId)
                => writer.AppendToStream(streamId, ExpectedVersion.NoStream, Messages(messageId)[0]);

            await Handle(store, "direct", 1);

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            await using(var tx = await connection.BeginTransactionAsync())
            {
                await Handle(store.Enlist(tx), "enlisted", 2);
                await tx.CommitAsync();
            }

            (await store.ReadAllForwards(Position.Start, 10)).Messages
                .Select(m => (m.StreamId, m.MessageId))
                .ShouldBe(new[] { ("direct", Id(1)), ("enlisted", Id(2)) });
        }

        [Fact]
        public async Task Can_append_to_multiple_streams_atomically()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            await using(var tx = await connection.BeginTransactionAsync())
            {
                var writer = store.Enlist(tx);
                await writer.AppendToStream("a", ExpectedVersion.NoStream, Messages(1));
                await writer.AppendToStream("b", ExpectedVersion.NoStream, Messages(2));
                await writer.AppendToStream("a", 0, Messages(3));
                await tx.CommitAsync();
            }

            var all = await store.ReadAllForwards(Position.Start, 10);
            all.Messages.Select(m => (m.StreamId, m.StreamVersion, m.MessageId))
                .ShouldBe(new[] { ("a", 0, Id(1)), ("b", 0, Id(2)), ("a", 1, Id(3)) });
        }

        [Fact]
        public async Task Wrong_expected_version_keeps_the_callers_transaction_usable()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            await store.AppendToStream("order-1", ExpectedVersion.NoStream, Messages(1));
            var inboxId = await SeedInbox(store);

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            await using(var tx = await connection.BeginTransactionAsync())
            {
                var writer = store.Enlist(tx);

                var ex = await Should.ThrowAsync<WrongExpectedVersionException>(
                    () => writer.AppendToStream("order-1", 5, Messages(2)));
                ex.StreamId.Value.ShouldBe("order-1");
                ex.ExpectedVersion.ShouldBe(5);

                // e.g. dead-letter the inbox message; the transaction must still work.
                await MarkInboxProcessed(tx, inboxId);
                await writer.AppendToStream("order-1", 0, Messages(3));
                await tx.CommitAsync();
            }

            (await IsInboxProcessed(store, inboxId)).ShouldBeTrue();
            var page = await store.ReadStreamForwards("order-1", StreamVersion.Start, 10);
            page.Messages.Select(m => m.MessageId).ShouldBe(new[] { Id(1), Id(3) });
        }

        [Fact]
        public async Task A_failed_operation_only_undoes_itself()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            await using(var tx = await connection.BeginTransactionAsync())
            {
                var writer = store.Enlist(tx);
                await writer.AppendToStream("a", ExpectedVersion.NoStream, Messages(1));

                await Should.ThrowAsync<WrongExpectedVersionException>(
                    () => writer.AppendToStream("b", 3, Messages(2)));

                await tx.CommitAsync();
            }

            (await store.ReadStreamForwards("a", StreamVersion.Start, 10)).Messages.Length.ShouldBe(1);
            (await store.ReadStreamForwards("b", StreamVersion.Start, 10)).Status.ShouldBe(PageReadStatus.StreamNotFound);
        }

        [Fact]
        public async Task Redelivered_inbox_message_is_idempotent()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;

            for(var attempt = 0; attempt < 2; attempt++)
            {
                await using var connection = await store.OpenConnection(CancellationToken.None);
                await using var tx = await connection.BeginTransactionAsync();
                var result = await store.Enlist(tx).AppendToStream("order-1", ExpectedVersion.Any, Messages(1, 2));
                result.CurrentVersion.ShouldBe(1);
                await tx.CommitAsync();
            }

            (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Messages.Length.ShouldBe(2);
        }

        [Fact]
        public async Task Concurrent_appends_with_same_expected_version_only_one_wins()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            await store.AppendToStream("order-1", ExpectedVersion.NoStream, Messages(1));

            await using var c1 = await store.OpenConnection(CancellationToken.None);
            await using var t1 = await c1.BeginTransactionAsync();
            await store.Enlist(t1).AppendToStream("order-1", 0, Messages(2));

            // Second writer blocks on the first one's row locks until it commits, then must fail.
            var second = Task.Run(async () =>
            {
                await using var c2 = await store.OpenConnection(CancellationToken.None);
                await using var t2 = await c2.BeginTransactionAsync();
                await store.Enlist(t2).AppendToStream("order-1", 0, Messages(3));
                await t2.CommitAsync();
            });

            await Task.Delay(300);
            second.IsCompleted.ShouldBeFalse();
            await t1.CommitAsync();

            await Should.ThrowAsync<WrongExpectedVersionException>(() => second);
            (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(1), Id(2) });
        }

        [Fact]
        public async Task Scavenges_in_the_callers_transaction_when_scavenging_synchronously()
        {
            // The fixture configures ScavengeAsynchronously = false.
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            await store.SetStreamMetadata("order-1", maxCount: 2);

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            await using(var tx = await connection.BeginTransactionAsync())
            {
                await store.Enlist(tx).AppendToStream("order-1", ExpectedVersion.Any, Messages(1, 2, 3));
                await tx.CommitAsync();
            }

            (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(2), Id(3) });
        }

        [Fact]
        public async Task Delete_stream_follows_the_callers_transaction()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            await store.AppendToStream("order-1", ExpectedVersion.NoStream, Messages(1, 2));

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            {
                await using(var tx = await connection.BeginTransactionAsync())
                {
                    await store.Enlist(tx).DeleteStream("order-1");
                    await tx.RollbackAsync();
                }

                (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Messages.Length.ShouldBe(2);

                await using(var tx = await connection.BeginTransactionAsync())
                {
                    var writer = store.Enlist(tx);

                    await Should.ThrowAsync<WrongExpectedVersionException>(() => writer.DeleteStream("order-1", 7));

                    await writer.DeleteStream("order-1", 1);
                    await tx.CommitAsync();
                }
            }

            (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Status
                .ShouldBe(PageReadStatus.StreamNotFound);
            (await store.ReadStreamForwards(Deleted.DeletedStreamId, StreamVersion.Start, 10)).Messages
                .Select(m => m.Type).ShouldBe(new[] { Deleted.StreamDeletedMessageType });
        }

        [Fact]
        public async Task Delete_message_follows_the_callers_transaction()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            await store.AppendToStream("order-1", ExpectedVersion.NoStream, Messages(1, 2));

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            {
                await using(var tx = await connection.BeginTransactionAsync())
                {
                    await store.Enlist(tx).DeleteMessage("order-1", Id(1));
                    await tx.RollbackAsync();
                }

                (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Messages.Length.ShouldBe(2);

                await using(var tx = await connection.BeginTransactionAsync())
                {
                    await store.Enlist(tx).DeleteMessage("order-1", Id(1));
                    await tx.CommitAsync();
                }
            }

            (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(2) });
        }

        [Fact]
        public async Task Set_stream_metadata_follows_the_callers_transaction_and_scavenges()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            await store.AppendToStream("order-1", ExpectedVersion.NoStream, Messages(1, 2, 3));

            await using(var connection = await store.OpenConnection(CancellationToken.None))
            {
                await using(var tx = await connection.BeginTransactionAsync())
                {
                    await store.Enlist(tx).SetStreamMetadata("order-1", maxCount: 1, metadataJson: "{\"a\":1}");
                    await tx.RollbackAsync();
                }

                (await store.GetStreamMetadata("order-1")).MetadataStreamVersion.ShouldBe(-1);
                (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Messages.Length.ShouldBe(3);

                await using(var tx = await connection.BeginTransactionAsync())
                {
                    var writer = store.Enlist(tx);

                    await Should.ThrowAsync<WrongExpectedVersionException>(
                        () => writer.SetStreamMetadata("order-1", expectedStreamMetadataVersion: 4, maxCount: 2));

                    await writer.SetStreamMetadata("order-1", maxCount: 1, metadataJson: "{\"a\":1}");
                    await tx.CommitAsync();
                }
            }

            var metadata = await store.GetStreamMetadata("order-1");
            metadata.MaxCount.ShouldBe(1);
            metadata.MetadataJson.ShouldBe("{\"a\":1}");
            (await store.ReadStreamForwards("order-1", StreamVersion.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(3) });
        }

        [Fact]
        public async Task Append_without_messages_reports_the_position_the_transaction_has_reached()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;

            await using var connection = await store.OpenConnection(CancellationToken.None);
            await using var tx = await connection.BeginTransactionAsync();
            var writer = store.Enlist(tx);
            var appended = await writer.AppendToStream("order-1", ExpectedVersion.NoStream, Messages(1, 2));

            // With an expected version and no messages there is nothing to do, and the result is that
            // version at the head position. The head as this transaction sees it: it includes the two
            // messages above, which nobody else can see yet.
            var result = await writer.AppendToStream("order-1", 1, Array.Empty<NewStreamMessage>());

            result.CurrentVersion.ShouldBe(1);
            result.CurrentPosition.ShouldBe(appended.CurrentPosition);
            (await store.ReadHeadPosition()).ShouldBeLessThan(appended.CurrentPosition);
        }

        [Fact]
        public async Task Rejects_the_same_input_as_the_store()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;

            await using var connection = await store.OpenConnection(CancellationToken.None);
            await using var tx = await connection.BeginTransactionAsync();
            var writer = store.Enlist(tx);

            foreach(var target in new IStreamWriter[] { store, writer })
            {
                await Should.ThrowAsync<ArgumentException>(
                    () => target.AppendToStream("$system", ExpectedVersion.Any, Messages(1)));
                await Should.ThrowAsync<ArgumentNullException>(
                    () => target.AppendToStream("s", ExpectedVersion.Any, (NewStreamMessage[]) null));
                await Should.ThrowAsync<ArgumentException>(() => target.DeleteStream("$system"));
                await Should.ThrowAsync<ArgumentException>(() => target.DeleteMessage("$system", Guid.NewGuid()));
                await Should.ThrowAsync<ArgumentException>(() => target.SetStreamMetadata("$system"));
            }

            Should.Throw<ArgumentNullException>(() => store.Enlist(null));
        }

        [Fact]
        public async Task Connection_without_stream_store_types_gives_a_helpful_error()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;

            await using var dataSource = NpgsqlDataSource.Create(fixture.ConnectionString); // no AddPostgresStreamStoreTypes()
            await using var connection = await dataSource.OpenConnectionAsync();
            await using var tx = await connection.BeginTransactionAsync();

            var ex = await Should.ThrowAsync<InvalidOperationException>(
                () => store.Enlist(tx).AppendToStream("order-1", ExpectedVersion.Any, Messages(1)));
            ex.Message.ShouldContain("AddPostgresStreamStoreTypes");
        }

        [Fact]
        public async Task Completed_transaction_is_rejected()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;

            await using var connection = await store.OpenConnection(CancellationToken.None);
            var tx = await connection.BeginTransactionAsync();
            var writer = store.Enlist(tx);
            await tx.CommitAsync();

            await Should.ThrowAsync<InvalidOperationException>(
                () => writer.AppendToStream("order-1", ExpectedVersion.Any, Messages(1)));
        }

        private static Guid Id(int i) => Guid.Parse($"00000000-0000-0000-0000-{i:D12}");

        private static NewStreamMessage[] Messages(params int[] ids)
            => ids.Select(i => new NewStreamMessage(Id(i), "type", "{\"n\":" + i + "}")).ToArray();

        private static async Task<Guid> SeedInbox(PostgresStreamStore store)
        {
            var id = Guid.NewGuid();
            await using var connection = await store.OpenConnection(CancellationToken.None);
            await using(var create = new NpgsqlCommand(
                "CREATE TABLE IF NOT EXISTS public.inbox (id uuid PRIMARY KEY, processed boolean NOT NULL DEFAULT false)",
                connection))
            {
                await create.ExecuteNonQueryAsync();
            }

            await using var insert = new NpgsqlCommand("INSERT INTO public.inbox (id) VALUES ($1)", connection)
            {
                Parameters = { new NpgsqlParameter { Value = id } }
            };
            await insert.ExecuteNonQueryAsync();
            return id;
        }

        private static async Task MarkInboxProcessed(NpgsqlTransaction tx, Guid id)
        {
            await using var command = new NpgsqlCommand(
                "UPDATE public.inbox SET processed = true WHERE id = $1", tx.Connection, tx)
            {
                Parameters = { new NpgsqlParameter { Value = id } }
            };
            (await command.ExecuteNonQueryAsync()).ShouldBe(1);
        }

        private static async Task<bool> IsInboxProcessed(PostgresStreamStore store, Guid id)
        {
            await using var connection = await store.OpenConnection(CancellationToken.None);
            await using var command = new NpgsqlCommand("SELECT processed FROM public.inbox WHERE id = $1", connection)
            {
                Parameters = { new NpgsqlParameter { Value = id } }
            };
            return (bool)(await command.ExecuteScalarAsync())!;
        }
    }
}
#endif
