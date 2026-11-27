namespace SqlStreamStore
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using Npgsql;
    using SqlStreamStore.Infrastructure;
    using SqlStreamStore.TestUtils;
    using SqlStreamStore.TestUtils.Postgres;
    using Xunit;

    public class PostgresStreamStoreFixture : IStreamStoreFixture
    {
        private readonly Action _onDispose;
        private readonly string _connectionString;
        private readonly GapHandlingSettings _gapHandlingSettings;
        private readonly string _schema;
        private bool _preparedPreviously;

        private PostgresStreamStoreSettings _settings;

        public PostgresStreamStoreFixture(
            string schema,
            PostgresContainer dockerInstance,
            string databaseName,
            Action onDispose,
            GapHandlingSettings gapHandlingSettings)
        {
            _onDispose = onDispose;
            _gapHandlingSettings = gapHandlingSettings;
            _schema = schema;
            _connectionString = dockerInstance.ConnectionString;

            DatabaseName = databaseName;

        }

        public void Dispose()
        {
            Store.Dispose();
            PostgresStreamStore = null;
            _onDispose();
        }

        public string DatabaseName { get; }

        public string ConnectionString => _connectionString;

        public IStreamStore Store => PostgresStreamStore;

        public PostgresStreamStore PostgresStreamStore { get; private set; }

        public GetUtcNow GetUtcNow { get; set; } = SystemClock.GetUtcNow;

        public long MinPosition { get; set; } = 0;

        public int MaxSubscriptionCount { get; set; } = 100;

        public bool DisableDeletionTracking
        {
            get => _settings.DisableDeletionTracking;
            set => _settings.DisableDeletionTracking = value;
        }

        /// <param name="outputHelper">The output of the test that is about to use this fixture; receives the store's logs.</param>
        public async Task Prepare(ITestOutputHelper outputHelper)
        {
            _settings = new PostgresStreamStoreSettings(_connectionString, _gapHandlingSettings)
            {
                Schema = _schema,
                GetUtcNow = () => GetUtcNow(),
                DisableDeletionTracking = false,
                ScavengeAsynchronously = false,
                LoggerFactory = new TestOutputLoggerFactory(outputHelper),
            };
            PostgresStreamStore = new PostgresStreamStore(_settings);

            await PostgresStreamStore.CreateSchemaIfNotExists();
            if (_preparedPreviously)
            {
                using (var connection = await PostgresStreamStore.OpenConnection(CancellationToken.None))
                {
                    var schema = _settings.Schema;

                    var commandText = $"DELETE FROM {schema}.messages";
                    using (var command = new NpgsqlCommand(commandText, connection))
                    {
                        command.ExecuteNonQuery();
                    }

                    commandText = $"DELETE FROM {schema}.streams";
                    using (var command = new NpgsqlCommand(commandText, connection))
                    {
                        command.ExecuteNonQuery();
                    }

                    commandText = $"ALTER SEQUENCE {schema}.streams_seq RESTART WITH 1;";
                    using (var command = new NpgsqlCommand(commandText, connection))
                    {
                        command.ExecuteNonQuery();
                    }

                    commandText = $"ALTER SEQUENCE {schema}.messages_seq RESTART WITH 0;";
                    using (var command = new NpgsqlCommand(commandText, connection))
                    {
                        command.ExecuteNonQuery();
                    }
                }
            }

            _preparedPreviously = true;
        }
    }
}