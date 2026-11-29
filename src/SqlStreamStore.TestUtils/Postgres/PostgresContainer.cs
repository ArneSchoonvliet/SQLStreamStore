namespace SqlStreamStore.TestUtils.Postgres
{
    using System;
    using System.Diagnostics;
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

        private const int StartAttempts = 3;
        private static readonly TimeSpan s_pauseBetweenStartAttempts = TimeSpan.FromSeconds(5);
        private static readonly TimeSpan s_reachableTimeout = TimeSpan.FromMinutes(2);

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

        /// <remarks>
        ///     When Docker is busy, a container that reports that it is ready can stay unreachable through
        ///     its published port for a while: connections are accepted and then not answered. That
        ///     happens to the helper container of Testcontainers, which then gives up after a minute,
        ///     and to the database. So starting is tried again, and the database only counts as started
        ///     once a connection from this machine works.
        /// </remarks>
        private static async Task<PostgreSqlContainer> StartContainer()
        {
            for (var attempt = 1; ; attempt++)
            {
                var container = new PostgreSqlBuilder(Image)
                    .WithCommand("-c", "shared_buffers=128MB", "-c", "max_connections=1000")
                    .Build();

                try
                {
                    // Not cancellable on purpose: the container is shared by every test in the process.
                    await container.StartAsync().ConfigureAwait(false);
                    await WaitUntilReachable(container.GetConnectionString(), s_reachableTimeout).ConfigureAwait(false);

                    return container;
                }
                catch (Exception ex)
                {
                    try
                    {
                        await container.DisposeAsync().ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                        // Docker is struggling already; the reason the start failed is what matters.
                    }

                    if (attempt == StartAttempts)
                    {
                        throw new InvalidOperationException(
                            $"The PostgreSQL container for the tests did not start in {StartAttempts} attempts. "
                            + $"The last one failed with {ex.GetType().Name}: {ex.Message}",
                            ex);
                    }

                    Console.WriteLine(
                        $"Starting the PostgreSQL container failed (attempt {attempt} of {StartAttempts}), "
                        + $"trying again: {ex.GetType().Name}: {ex.Message}");
                }

                // Gives Docker time to remove the helper container of the failed attempt: the next one
                // gets the same name.
                await Task.Delay(s_pauseBetweenStartAttempts).ConfigureAwait(false);
            }
        }

        private static async Task WaitUntilReachable(string connectionString, TimeSpan timeout)
        {
            // A new connection every time, with a short limit: one that is not answered may never be,
            // while the next one is.
            var attemptConnectionString = new NpgsqlConnectionStringBuilder(connectionString)
            {
                Pooling = false,
                Timeout = 5
            }.ConnectionString;

            var waited = Stopwatch.StartNew();
            while (true)
            {
                try
                {
                    using (var connection = new NpgsqlConnection(attemptConnectionString))
                    {
                        await connection.OpenAsync().ConfigureAwait(false);
                    }

                    return;
                }
                catch (NpgsqlException ex) when (waited.Elapsed >= timeout)
                {
                    throw new TimeoutException(
                        "The PostgreSQL container is running, but could not be reached from this machine in "
                        + $"{timeout.TotalSeconds:0} seconds. The last attempt failed with: {ex.Message}",
                        ex);
                }
                catch (NpgsqlException)
                {
                    // Not reachable yet.
                }

                await Task.Delay(TimeSpan.FromMilliseconds(500)).ConfigureAwait(false);
            }
        }
    }
}
