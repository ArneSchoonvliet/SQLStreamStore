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
        private readonly string _schema;
        private bool _preparedPreviously;

        private PostgresStreamStoreSettings _settings;
        private NpgsqlDataSource _ownDataSource;

        public PostgresStreamStoreFixture(
            string schema,
            PostgresContainer dockerInstance,
            string databaseName,
            Action onDispose)
        {
            _onDispose = onDispose;
            _schema = schema;
            _connectionString = dockerInstance.ConnectionString;

            DatabaseName = databaseName;

        }

        public void Dispose()
        {
            Store.Dispose();
            PostgresStreamStore = null;
            _ownDataSource?.Dispose();
            _ownDataSource = null;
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
        /// <param name="gapHandlingSettings">How the store handles gaps when reading all; <c>null</c> for the default.</param>
        /// <param name="ownDataSource">
        ///     Whether the store gets a data source that the caller built, as applications do, instead of a
        ///     connection string.
        /// </param>
        public async Task Prepare(
            ITestOutputHelper outputHelper,
            GapHandlingSettings gapHandlingSettings = null,
            bool ownDataSource = false)
        {
            if(ownDataSource)
            {
                _ownDataSource = new NpgsqlDataSourceBuilder(_connectionString)
                    .AddPostgresStreamStoreTypes()
                    .Build();
                _settings = new PostgresStreamStoreSettings(_ownDataSource, gapHandlingSettings);
            }
            else
            {
                _settings = new PostgresStreamStoreSettings(_connectionString, gapHandlingSettings);
            }

            _settings.Schema = _schema;
            _settings.GetUtcNow = () => GetUtcNow();
            _settings.DisableDeletionTracking = false;
            _settings.ScavengeAsynchronously = false;
            PostgresStreamStore = new PostgresStreamStore(_settings, new TestOutputLoggerFactory(outputHelper));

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