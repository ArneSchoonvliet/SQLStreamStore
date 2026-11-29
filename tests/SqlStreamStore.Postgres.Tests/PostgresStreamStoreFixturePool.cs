namespace SqlStreamStore
{
    using System;
    using System.Collections.Concurrent;
    using System.Threading.Tasks;
    using SqlStreamStore.TestUtils.Postgres;
    using Xunit;

    public class PostgresStreamStoreFixturePool : IAsyncLifetime
    {
        private readonly ConcurrentDictionary<string, ConcurrentQueue<PostgresStreamStoreFixture>> _fixturePoolBySchema
            = new ConcurrentDictionary<string, ConcurrentQueue<PostgresStreamStoreFixture>>();

        /// <summary>
        ///     A store on a database of its own. The databases are reused, per schema, by later tests.
        /// </summary>
        /// <param name="outputHelper">The output of the test; receives the store's logs.</param>
        /// <param name="schema">The schema of the store.</param>
        /// <param name="gapHandlingSettings">How the store handles gaps when reading all; <c>null</c> for the default.</param>
        /// <param name="ownDataSource">
        ///     Whether the store gets a data source that the caller built, as applications do, instead of a
        ///     connection string.
        /// </param>
        public async Task<PostgresStreamStoreFixture> Get(
            ITestOutputHelper outputHelper,
            string schema = "dbo",
            GapHandlingSettings gapHandlingSettings = null,
            bool ownDataSource = false)
        {
            var fixturePool = _fixturePoolBySchema.GetOrAdd(
                schema,
                _ => new ConcurrentQueue<PostgresStreamStoreFixture>());

            if (!fixturePool.TryDequeue(out var fixture))
            {
                var databaseName = $"test_{Guid.NewGuid():n}";
                var dockerInstance = new PostgresContainer(databaseName);
                await dockerInstance.CreateDatabase();

                fixture = new PostgresStreamStoreFixture(
                    schema,
                    dockerInstance,
                    databaseName,
                    onDispose:() => fixturePool.Enqueue(fixture));

                outputHelper.WriteLine($"Using new fixture with db {databaseName}");
            }
            else
            {
                outputHelper.WriteLine($"Using pooled fixture with db {fixture.DatabaseName}");
            }

            await fixture.Prepare(outputHelper, gapHandlingSettings, ownDataSource);

            return fixture;
        }

        public ValueTask InitializeAsync() => default;

        public ValueTask DisposeAsync() => default;
    }
}