namespace SqlStreamStore.TestUtils.Postgres
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using Npgsql;
    using Testcontainers.PostgreSql;

    /// <summary>
    ///     A database in a throwaway PostgreSQL container. The container is started once per process,
    ///     on a free port, and shared: every instance of this class manages its own database in it.
    ///     Testcontainers removes the container when the process exits.
    /// </summary>
    public class PostgresContainer : PostgresDatabaseManager
    {
        private const string Image = "postgres:18-alpine";

        private static readonly Lazy<Task<PostgreSqlContainer>> s_container
            = new Lazy<Task<PostgreSqlContainer>>(StartContainer, LazyThreadSafetyMode.ExecutionAndPublication);

        /// <param name="databaseName">
        ///     The database to manage. <see cref="PostgresDatabaseManager.ConnectionString"/> is only
        ///     usable after <see cref="CreateDatabase"/>, because that is when the container's port is known.
        /// </param>
        public PostgresContainer(string databaseName)
            : base(new NpgsqlConnectionStringBuilder
            {
                Database = databaseName,
                Pooling = true,
                MaxPoolSize = 1000
            })
        { }

        public override async Task CreateDatabase(CancellationToken cancellationToken = default)
        {
            var container = await s_container.Value.ConfigureAwait(false);

            var server = new NpgsqlConnectionStringBuilder(container.GetConnectionString());
            ConnectionStringBuilder.Host = server.Host;
            ConnectionStringBuilder.Port = server.Port;
            ConnectionStringBuilder.Username = server.Username;
            ConnectionStringBuilder.Password = server.Password;

            await base.CreateDatabase(cancellationToken).ConfigureAwait(false);
        }

        private static async Task<PostgreSqlContainer> StartContainer()
        {
            var container = new PostgreSqlBuilder(Image)
                .WithCommand("-c", "shared_buffers=128MB", "-c", "max_connections=1000")
                .Build();

            // Not cancellable on purpose: the container is shared by every test in the process.
            await container.StartAsync().ConfigureAwait(false);

            return container;
        }
    }
}
