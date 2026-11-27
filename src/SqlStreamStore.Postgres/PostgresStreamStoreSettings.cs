namespace SqlStreamStore
{
    using System;
    using System.Text.RegularExpressions;
    using Microsoft.Extensions.Logging;
    using Microsoft.Extensions.Logging.Abstractions;
    using Npgsql;
    using SqlStreamStore.Imports.Ensure.That;
    using SqlStreamStore.Infrastructure;
    using SqlStreamStore.Subscriptions;

    public class PostgresStreamStoreSettings
    {
        private string _schema = "public";
        private GetUtcNow _getUtcNow = SystemClock.GetUtcNow;
        private ILoggerFactory _loggerFactory = NullLoggerFactory.Instance;

        /// <summary>
        /// Initializes a new instance of <see cref="PostgresStreamStoreSettings"/>.
        /// </summary>
        /// <param name="connectionString">The connection string.</param>
        /// <param name="gapHandlingSettings">Settings that are used for gap handling</param>
        public PostgresStreamStoreSettings(string connectionString, GapHandlingSettings? gapHandlingSettings = null)
            : this(BuildDataSource(connectionString), gapHandlingSettings, internalManagedDataSource: true)
        { }

        /// <summary>
        /// Initializes a new instance of <see cref="PostgresStreamStoreSettings"/>.
        /// </summary>
        /// <param name="dataSource">DataSource for db connection. Make sure you AddPostgresStreamStoreTypes() when building the DataSource</param>
        /// <param name="gapHandlingSettings">Settings that are used for gap handling</param>
        public PostgresStreamStoreSettings(NpgsqlDataSource dataSource, GapHandlingSettings? gapHandlingSettings = null)
            : this(dataSource, gapHandlingSettings, internalManagedDataSource: false)
        { }

        private PostgresStreamStoreSettings(
            NpgsqlDataSource dataSource,
            GapHandlingSettings? gapHandlingSettings,
            bool internalManagedDataSource)
        {
            Ensure.That(dataSource, nameof(dataSource)).IsNotNull();

            DataSource = dataSource;
            InternalManagedDataSource = internalManagedDataSource;
            GapHandlingSettings = gapHandlingSettings;

            // Reads LoggerFactory when the notifier is created, so the order of property assignment does not matter.
            CreateStreamStoreNotifier = store => new PollingStreamStoreNotifier(store, loggerFactory: LoggerFactory);
        }

        private static NpgsqlDataSource BuildDataSource(string connectionString)
        {
            Ensure.That(connectionString, nameof(connectionString)).IsNotNullOrWhiteSpace();

            return new NpgsqlDataSourceBuilder(connectionString)
                .AddPostgresStreamStoreTypes()
                .Build();
        }

        /// <summary>
        /// DataSource for all connection
        /// </summary>
        internal NpgsqlDataSource DataSource { get; }

        /// <summary>
        /// Represent information if the DataSource was external provided or not
        /// </summary>
        internal bool InternalManagedDataSource { get; }

        /// <summary>
        ///    Settings that are used for gap handling.
        /// </summary>
        public GapHandlingSettings? GapHandlingSettings { get; }

        /// <summary>
        ///     Allows overriding of the stream store notifier. The default implementation
        ///     creates <see cref="PollingStreamStoreNotifier"/>.
        /// </summary>
        public CreateStreamStoreNotifier? CreateStreamStoreNotifier { get; set; }

        /// <summary>
        ///     The schema SQL Stream Store should place database objects into. Defaults to "public".
        ///     Several stores, each with its own schema, can share one database.
        /// </summary>
        /// <remarks>
        ///     The name is placed in SQL statements as is, so it must be a plain (unquoted) PostgreSQL
        ///     identifier: a letter or underscore followed by letters, digits, underscores or dollar
        ///     signs, at most 63 characters. PostgreSQL folds it to lower case.
        /// </remarks>
        /// <exception cref="ArgumentException">The value is not a plain PostgreSQL identifier.</exception>
        public string Schema
        {
            get => _schema;
            set
            {
                Ensure.That(value, nameof(Schema)).IsNotNullOrWhiteSpace();

                if(!IsValidSchemaName(value))
                {
                    throw new ArgumentException(
                        $"'{value}' is not a valid schema name. The name is placed in SQL statements as is, so " +
                        "it must be a plain PostgreSQL identifier: a letter or underscore followed by letters, " +
                        "digits, underscores or dollar signs, at most 63 characters.",
                        nameof(Schema));
                }

                _schema = value;
            }
        }

        // 63 = NAMEDATALEN - 1, the longest identifier PostgreSQL keeps without truncating.
        internal static bool IsValidSchemaName(string value)
            => value != null && Regex.IsMatch(value, @"\A[A-Za-z_][A-Za-z0-9_$]{0,62}\z", RegexOptions.CultureInvariant);

        /// <summary>
        ///     Loads the auto_explain module and turns it on for all queries. Useful for index tuning.
        /// </summary>
        public bool ExplainAnalyze { get; set; }

        /// <summary>
        ///     A delegate to return the current UTC now. Used in testing to
        ///     control timestamps and time related operations.
        /// </summary>
        public GetUtcNow GetUtcNow
        {
            get => _getUtcNow;
            set => _getUtcNow = value ?? SystemClock.GetUtcNow;
        }

        /// <summary>
        ///     Creates the loggers of the store, its subscriptions and the default notifier. The log
        ///     categories are the full type names, e.g. <c>SqlStreamStore.PostgresStreamStore</c>.
        ///     Defaults to no logging.
        /// </summary>
        public ILoggerFactory LoggerFactory
        {
            get => _loggerFactory;
            set => _loggerFactory = value ?? NullLoggerFactory.Instance;
        }

        /// <summary>
        ///     Allows setting whether or not deleting expired (i.e., older than maxCount) messages happens in the same database transaction as append to stream or not.
        ///     This does not effect scavenging when setting a stream's metadata - it is always run in the same transaction.
        /// </summary>
        public bool ScavengeAsynchronously { get; set; } = true;

        /// <summary>
        ///     Disables stream and message deletion tracking. Will increase
        ///     performance, however subscribers won't know if a stream or a
        ///     message has been deleted. This can be modified at runtime.
        /// </summary>
        public bool DisableDeletionTracking { get; set; }
    }
}