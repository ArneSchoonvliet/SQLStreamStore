namespace SqlStreamStore
{
    using System;
    using System.Collections.Generic;
    using System.Data;
    using System.Threading;
    using System.Threading.Tasks;
    using Npgsql;
    using SqlStreamStore.Infrastructure;
    using Microsoft.Extensions.Logging;
    using SqlStreamStore.PgSqlScripts;
    using SqlStreamStore.Subscriptions;

    /// <summary>
    ///     Represents a PostgreSQL stream store implementation.
    /// </summary>
    public partial class PostgresStreamStore : StreamStoreBase
    {
        private readonly PostgresStreamStoreSettings _settings;
        private readonly Schema _schema;
        private readonly NpgsqlDataSource _dataSource;
        private readonly Lazy<IStreamStoreNotifier> _streamStoreNotifier;

        /// <summary>
        ///     The version of the database schema that this version of the store needs.
        ///     <see cref="CheckSchema"/> compares it with the version the database reports.
        /// </summary>
        /// <remarks>
        ///     Both <see cref="CreateSchemaIfNotExists"/> and <see cref="GetMigrationScript"/> stamp the
        ///     database with this number, so increase it in every release that changes the SQL scripts:
        ///     that is the only way <see cref="CheckSchema"/> can tell that a database still has the old
        ///     ones. (Once per release is enough: no database has the scripts of an unreleased version.)
        /// </remarks>
        public const int CurrentVersion = 6;

        /// <summary>
        ///     Initializes a new instance of <see cref="PostgresStreamStore"/>
        /// </summary>
        /// <param name="settings">A settings class to configure this instance.</param>
        /// <param name="loggerFactory">
        ///     Creates the loggers of the store, its subscriptions and the default notifier. Each logs under
        ///     the full name of its type, e.g. <c>SqlStreamStore.PostgresStreamStore</c>, so a log level for
        ///     <c>SqlStreamStore</c> covers all of them. Without it, nothing is logged. A store registered with
        ///     <see cref="PostgresStreamStoreServiceCollectionExtensions.AddPostgresStreamStore"/> gets the one
        ///     of the container.
        /// </param>
        public PostgresStreamStore(PostgresStreamStoreSettings settings, ILoggerFactory? loggerFactory = null)
            : base(settings.GetUtcNow, loggerFactory, settings.GapHandlingSettings)
        {
            _settings = settings;
            _schema = new Schema(_settings.Schema);
            _dataSource = _settings.DataSource;
            _streamStoreNotifier = new Lazy<IStreamStoreNotifier>(() =>
            {
                var createStreamStoreNotifier = _settings.CreateStreamStoreNotifier
                    ?? throw new InvalidOperationException(
                        "Cannot create notifier because supplied createStreamStoreNotifier was null");

                return createStreamStoreNotifier.Invoke(this);
            });
        }

        /// <summary>
        ///     Where this store logs. The default notifier, which the settings create, logs there too.
        /// </summary>
        internal ILoggerFactory ComponentLoggerFactory => LoggerFactory;

        internal async Task<NpgsqlConnection> OpenConnection(CancellationToken cancellationToken)
        {
            var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);

            if(_settings.ExplainAnalyze)
            {
                using(var command = new NpgsqlCommand(_schema.EnableExplainAnalyze, connection))
                {
                    await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }
            }

            return connection;
        }

        /// <summary>
        ///     Creates a scheme that will hold streams and messages, if the schema does not exist.
        ///     Calls to this should part of an application's deployment/upgrade process and
        ///     not every time your application boots up.
        /// </summary>
        /// <param name="cancellationToken">The cancellation instruction.</param>
        /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
        public async Task CreateSchemaIfNotExists(CancellationToken cancellationToken = default)
        {
            GuardAgainstDisposed();

            using(var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false))
            {
                using(var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
                {
                    using(var command = BuildCommand($"CREATE SCHEMA IF NOT EXISTS {_settings.Schema}", transaction))
                    {
                        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    }

                    using(var command = BuildCommand(_schema.Definition, transaction))
                    {
                        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    }

                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                }

                // The store's composite type may just have been created: make the driver aware of it.
                await connection.ReloadTypesAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>
        ///     Drops everything <see cref="CreateSchemaIfNotExists"/> created for this store instance:
        ///     its tables, sequences, functions and type. The schema itself is kept.
        /// </summary>
        /// <param name="cancellationToken">The cancellation instruction.</param>
        /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
        public async Task DropAll(CancellationToken cancellationToken = default)
        {
            GuardAgainstDisposed();

            using(var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false))
            {
                using(var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
                using(var command = BuildCommand(_schema.DropAll, transaction))
                {
                    await command
                        .ExecuteNonQueryAsync(cancellationToken)
                        .ConfigureAwait(false);

                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                }
            }
        }

        /// <summary>
        ///     Checks the store schema for the correct version. When it does not match, run the script
        ///     from <see cref="GetMigrationScript"/>.
        /// </summary>
        /// <param name="cancellationToken"></param>
        /// <returns>A <see cref="CheckSchemaResult"/> representing the result of the operation.</returns>
        public async Task<CheckSchemaResult> CheckSchema(CancellationToken cancellationToken = default)
        {
            GuardAgainstDisposed();

            using(var connection = await _dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false))
            {
                using(var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
                using(var command = BuildFunctionCommand(_schema.ReadSchemaVersion, transaction))
                {
                    var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);

                    // A schema without a version stamp is reported as version 0, which never matches.
                    return new CheckSchemaResult(result is int version ? version : 0, CurrentVersion);
                }
            }
        }

        private Func<CancellationToken, Task<string?>> GetJsonData(PostgresqlStreamId streamId, int version) => async cancellationToken =>
        {
            using(var connection = await OpenConnection(cancellationToken).ConfigureAwait(false))
            using(var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
            using(var command = BuildFunctionCommand(
                      _schema.ReadJsonData,
                      transaction,
                      Parameters.StreamId(streamId),
                      Parameters.Version(version)))
            using(var reader = await command
                      .ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken)
                      .ConfigureAwait(false))
            {
                if(!await reader.ReadAsync(cancellationToken).ConfigureAwait(false) || reader.IsDBNull(0))
                {
                    return null;
                }

                using(var textReader = await reader.GetTextReaderAsync(0, cancellationToken).ConfigureAwait(false))
                {
                    return await textReader.ReadToEndAsync(cancellationToken).ConfigureAwait(false);
                }
            }
        };

        private static NpgsqlCommand BuildFunctionCommand(string function, NpgsqlTransaction transaction, params NpgsqlParameter[] parameters)
        {
            var command = new NpgsqlCommand(function, transaction.Connection, transaction);

            foreach(var parameter in parameters)
            {
                command.Parameters.Add(parameter);
            }

            command.BuildFunction();
            return command;
        }

        private static NpgsqlCommand BuildCommand(string commandText, NpgsqlTransaction transaction) => new NpgsqlCommand(commandText, transaction.Connection, transaction);

        private async Task<int> TryScavenge(StreamIdInfo streamIdInfo, CancellationToken cancellationToken)
        {
            if(streamIdInfo.PostgresqlStreamId == PostgresqlStreamId.Deleted)
            {
                return -1;
            }

            try
            {
                using(var connection = await OpenConnection(cancellationToken).ConfigureAwait(false))
                using(var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
                {
                    var count = await ScavengeInTransaction(streamIdInfo, transaction, cancellationToken)
                        .ConfigureAwait(false);

                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);

                    return count;
                }
            }
            catch(Exception ex)
            {
                Logger.LogWarning(
                    ex,
                    "Scavenge attempt failed on stream {streamId}. Another attempt will be made when this stream is written to.",
                    streamIdInfo.PostgresqlStreamId.IdOriginal);
            }

            return -1;
        }

        private async Task<int> ScavengeInTransaction(
            StreamIdInfo streamIdInfo,
            NpgsqlTransaction transaction,
            CancellationToken cancellationToken)
        {
            var deletedMessageIds = new List<Guid>();
            using(var command = BuildFunctionCommand(
                      _schema.Scavenge,
                      transaction,
                      Parameters.StreamId(streamIdInfo.PostgresqlStreamId)))
            using(var reader = await command
                      .ExecuteReaderAsync(cancellationToken)
                      .ConfigureAwait(false))
            {
                while(await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    deletedMessageIds.Add(reader.GetGuid(0));
                }
            }

            // This runs after every append; only say something when there is something to scavenge.
            if(deletedMessageIds.Count > 0)
            {
                Logger.LogInformation(
                    "Found {count} message(s) for stream {streamId} to scavenge.",
                    deletedMessageIds.Count,
                    streamIdInfo.PostgresqlStreamId.IdOriginal);

                Logger.LogDebug(
                    "Scavenging the following messages on stream {streamId}: {messageIds}",
                    streamIdInfo.PostgresqlStreamId.IdOriginal,
                    deletedMessageIds);

                await DeleteEventsInternal(
                    streamIdInfo,
                    deletedMessageIds.ToArray(),
                    transaction,
                    cancellationToken).ConfigureAwait(false);
            }

            return deletedMessageIds.Count;
        }

        /// <summary>
        /// Returns the script that can be used to create the Sql Stream Store in a Postgres database.
        /// </summary>
        /// <returns>The database creation script.</returns>
        public string GetSchemaCreationScript()
        {
            return _schema.Definition;
        }

        /// <summary>
        ///     Returns the script that upgrades an existing database to <see cref="CurrentVersion"/>.
        /// </summary>
        /// <remarks>
        ///     <list type="bullet">
        ///     <item>It upgrades any database that was created or migrated by package version 4.0.1 or
        ///     later. Older databases are not covered: they lack the <c>messages.transaction_id</c>
        ///     column, which the migration script of package 4.0.1 adds.</item>
        ///     <item>Run it in a transaction. It is safe to run more than once.</item>
        ///     </list>
        /// </remarks>
        /// <returns>The database migration script.</returns>
        public string GetMigrationScript()
        {
            return _schema.Migration;
        }

        protected override void Dispose(bool disposing)
        {
            base.Dispose(disposing);

            if(!disposing)
            {
                return;
            }

            // The store created the notifier, so it stops it: a polling notifier would otherwise keep
            // querying (and failing on) a disposed store for as long as the process lives.
            if(_streamStoreNotifier.IsValueCreated)
            {
                _streamStoreNotifier.Value.Dispose();
            }

            if(_settings.InternalManagedDataSource)
            {
                _dataSource.Dispose();
            }
        }
    }
}