namespace SqlStreamStore
{
    using System;
    using System.Linq;
    using System.Threading.Tasks;
    using Npgsql;
    using Shouldly;
    using SqlStreamStore.Streams;
    using Xunit;

    /// <summary>
    ///     Several stores, each in its own schema, must be able to live in one database. Every schema
    ///     has its own <c>new_stream_message</c> composite type, so the store has to tell Npgsql which
    ///     one it means.
    /// </summary>
    public class MultipleSchemasTests : IClassFixture<PostgresStreamStoreFixturePool>
    {
        // Only this class uses these pool keys, so the extra schema never leaks into other tests' databases.
        private const string SchemaA = "tenant_a";
        private const string SchemaB = "tenant_b";

        private readonly PostgresStreamStoreFixturePool _fixturePool;
        private readonly ITestOutputHelper _output;

        public MultipleSchemasTests(PostgresStreamStoreFixturePool fixturePool, ITestOutputHelper output)
        {
            _fixturePool = fixturePool;
            _output = output;
        }

        [Fact]
        public async Task Stores_with_their_own_data_source_can_share_a_database()
        {
            using var fixture = await _fixturePool.Get(_output, SchemaA);
            var storeA = fixture.PostgresStreamStore;
            using var storeB = new PostgresStreamStore(
                new PostgresStreamStoreSettings(fixture.ConnectionString) { Schema = SchemaB });
            await Reset(storeB);

            await ExerciseEveryWriteOperation(storeA, storeB);
        }

        [Fact]
        public async Task Stores_can_share_one_data_source()
        {
            using var fixture = await _fixturePool.Get(_output, SchemaA);

            await using var dataSource = new NpgsqlDataSourceBuilder(fixture.ConnectionString)
                .AddPostgresStreamStoreTypes()
                .Build();
            using var storeA = new PostgresStreamStore(new PostgresStreamStoreSettings(dataSource) { Schema = SchemaA });
            using var storeB = new PostgresStreamStore(new PostgresStreamStoreSettings(dataSource) { Schema = SchemaB });
            await Reset(storeB);

            await ExerciseEveryWriteOperation(storeA, storeB);
        }

#if !BASELINE // Enlist is new.
        [Fact]
        public async Task Stores_in_different_schemas_can_write_in_the_same_transaction()
        {
            using var fixture = await _fixturePool.Get(_output, SchemaA);

            await using var dataSource = new NpgsqlDataSourceBuilder(fixture.ConnectionString)
                .AddPostgresStreamStoreTypes()
                .Build();
            using var storeA = new PostgresStreamStore(new PostgresStreamStoreSettings(dataSource) { Schema = SchemaA });
            using var storeB = new PostgresStreamStore(new PostgresStreamStoreSettings(dataSource) { Schema = SchemaB });
            await Reset(storeB);

            await using(var connection = await dataSource.OpenConnectionAsync())
            await using(var tx = await connection.BeginTransactionAsync())
            {
                await storeA.Enlist(tx).AppendToStream("stream-1", ExpectedVersion.NoStream, Messages(1));
                await storeB.Enlist(tx).AppendToStream("stream-1", ExpectedVersion.NoStream, Messages(2, 3));
                await tx.CommitAsync();
            }

            (await storeA.ReadStreamForwards("stream-1", StreamVersion.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(1) });
            (await storeB.ReadStreamForwards("stream-1", StreamVersion.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(2), Id(3) });
        }
#endif

        /// <summary>
        ///     Every operation that sends a <c>new_stream_message</c> to the server: append (array),
        ///     set metadata (single value), delete message (array) and delete stream (single value).
        /// </summary>
        private static async Task ExerciseEveryWriteOperation(PostgresStreamStore storeA, PostgresStreamStore storeB)
        {
            await storeA.AppendToStream("stream-1", ExpectedVersion.NoStream, Messages(1, 2));
            await storeB.AppendToStream("stream-1", ExpectedVersion.NoStream, Messages(1, 2, 3));

            (await storeA.ReadStreamHeadVersion("stream-1")).ShouldBe(1);
            (await storeB.ReadStreamHeadVersion("stream-1")).ShouldBe(2);

            foreach(var store in new[] { storeA, storeB })
            {
                await store.SetStreamMetadata("stream-1", maxAge: 600);
                (await store.GetStreamMetadata("stream-1")).MaxAge.ShouldBe(600);

                await store.DeleteMessage("stream-1", Id(1));
                await store.AppendToStream("stream-2", ExpectedVersion.NoStream, Messages(9));
                await store.DeleteStream("stream-2");
            }

            (await storeA.ReadStreamForwards("stream-1", StreamVersion.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(2) });
            (await storeB.ReadStreamForwards("stream-1", StreamVersion.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(2), Id(3) });

            foreach(var store in new[] { storeA, storeB })
            {
                (await store.ReadStreamForwards(Deleted.DeletedStreamId, StreamVersion.Start, 10)).Messages
                    .Select(m => m.Type)
                    .ShouldBe(new[] { Deleted.MessageDeletedMessageType, Deleted.StreamDeletedMessageType });
            }
        }

        /// <summary>The pooled database is reused between tests, so start the second schema from scratch.</summary>
        private static async Task Reset(PostgresStreamStore store)
        {
            await store.CreateSchemaIfNotExists();
            await store.DropAll();
            await store.CreateSchemaIfNotExists();
        }

        private static Guid Id(int i) => Guid.Parse($"00000000-0000-0000-0000-{i:D12}");

        private static NewStreamMessage[] Messages(params int[] ids)
            => ids.Select(i => new NewStreamMessage(Id(i), "type", "{\"n\":" + i + "}")).ToArray();
    }
}
