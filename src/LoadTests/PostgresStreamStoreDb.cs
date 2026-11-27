namespace LoadTests
{
    using System;
    using System.Threading.Tasks;
    using Serilog.Extensions.Logging;
    using SqlStreamStore;
    using SqlStreamStore.TestUtils.Postgres;

    public class PostgresStreamStoreDb : IDisposable
    {
        public string ConnectionString => _databaseManager.ConnectionString;
        private readonly string _schema;
        private readonly PostgresDatabaseManager _databaseManager;
        
        public PostgresStreamStoreDb(string schema)
        {
            _schema = schema;
            _databaseManager = new PostgresContainer($"test_{Guid.NewGuid():n}");
        }

        public PostgresStreamStoreDb(string schema, string connectionString)
        {
            _schema = schema;
            _databaseManager = new PostgresServer(connectionString);
        }

        public async Task<PostgresStreamStore> GetPostgresStreamStore(GapHandlingSettings? gapHandlingSettings, bool scavengeAsynchronously = false)
        {
            var store = await GetUninitializedPostgresStreamStore(gapHandlingSettings, scavengeAsynchronously);

            await store.CreateSchemaIfNotExists();

            return store;
        }

        public async Task<PostgresStreamStore> GetUninitializedPostgresStreamStore(GapHandlingSettings? gapHandlingSettings, bool scavengeAsynchronously = false)
        {
            await CreateDatabase();

            var settings = new PostgresStreamStoreSettings(ConnectionString, gapHandlingSettings)
            {
                Schema = _schema,
                ScavengeAsynchronously = scavengeAsynchronously,
                // Program.Main configures Serilog's static logger; send the store's logs there too.
                LoggerFactory = new SerilogLoggerFactory()
            };

            return new PostgresStreamStore(settings);
        }

        public void Dispose()
        {
            _databaseManager?.Dispose();
        }
        
        public Task CreateDatabase() => _databaseManager.CreateDatabase();
    }
}