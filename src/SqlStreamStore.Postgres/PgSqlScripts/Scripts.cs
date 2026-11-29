namespace SqlStreamStore.PgSqlScripts
{
    using System;
    using System.Collections.Concurrent;
    using System.Globalization;
    using System.IO;
    using System.Reflection;

    internal class Scripts
    {
        private static readonly Assembly s_assembly = typeof(Scripts)
            .GetTypeInfo()
            .Assembly;

        private readonly string _schema;

        private readonly ConcurrentDictionary<string, string> _scripts
            = new ConcurrentDictionary<string, string>();

        public Scripts(string schema)
        {
            _schema = schema;
        }

        public string DropAll => GetScript(nameof(DropAll));

        public string EnableExplainAnalyze => GetScript(nameof(EnableExplainAnalyze));

        private string Tables => GetScript(nameof(Tables));

        private string AppendToStream => GetScript(nameof(AppendToStream));
        private string DeleteStream => GetScript(nameof(DeleteStream));

        private string DeleteStreamMessages => GetScript(nameof(DeleteStreamMessages));
        private string EnforceIdempotentAppend => GetScript(nameof(EnforceIdempotentAppend));
        private string ListStreams => GetScript(nameof(ListStreams));
        private string ListStreamsStartingWith => GetScript(nameof(ListStreamsStartingWith));
        private string ListStreamsEndingWith => GetScript(nameof(ListStreamsEndingWith));
        private string ReadAll => GetScript(nameof(ReadAll));
        private string ReadTrustedForward => GetScript(nameof(ReadTrustedForward));

        private string Read => GetScript(nameof(Read));

        private string ReadJsonData => GetScript(nameof(ReadJsonData));

        private string ReadHeadPosition => GetScript(nameof(ReadHeadPosition));

        private string ReadStreamHeadPosition => GetScript(nameof(ReadStreamHeadPosition));

        private string ReadXmin => GetScript(nameof(ReadXmin));
        private string ReadTransactions => GetScript(nameof(ReadTransactions));

        private string ReadStreamHeadVersion => GetScript(nameof(ReadStreamHeadVersion));

        private string ReadSchemaVersion => GetScript(nameof(ReadSchemaVersion));

        private string ReadStreamVersionOfMessageId => GetScript(nameof(ReadStreamVersionOfMessageId));

        private string Scavenge => GetScript(nameof(Scavenge));

        private string SetStreamMetadata => GetScript(nameof(SetStreamMetadata));

        private string SchemaVersion => GetScript(nameof(SchemaVersion));

        private string MigrationPreamble => GetScript("Migration");

        /// <summary>
        ///     Upgrades an existing schema. It shares <see cref="Functions"/> and <see cref="SchemaVersion"/>
        ///     with <see cref="CreateSchema"/>, so an upgraded database cannot end up with different
        ///     functions or a different version than a new one.
        /// </summary>
        public string Migration => string.Join(
            Environment.NewLine,
            MigrationPreamble,
            Functions,
            SchemaVersion);

        public string CreateSchema => string.Join(
            Environment.NewLine,
            Tables,
            Functions,
            SchemaVersion);

        /// <summary>Every function of the store. All of them are CREATE OR REPLACE.</summary>
        private string Functions => string.Join(
            Environment.NewLine,
            AppendToStream,
            DeleteStream,
            DeleteStreamMessages,
            EnforceIdempotentAppend,
            ListStreams,
            ListStreamsStartingWith,
            ListStreamsEndingWith,
            Read,
            ReadAll,
            ReadTrustedForward,
            ReadJsonData,
            ReadHeadPosition,
            ReadStreamHeadPosition,
            ReadStreamHeadVersion,
            ReadSchemaVersion,
            ReadStreamVersionOfMessageId,
            ReadXmin,
            ReadTransactions,
            Scavenge,
            SetStreamMetadata);

        private string GetScript(string name) => _scripts.GetOrAdd(name,
            key =>
            {
                using(var stream = s_assembly.GetManifestResourceStream(typeof(Scripts), $"{key}.sql"))
                {
                    if(stream == null)
                    {
                        throw new Exception($"Embedded resource, {name}, not found. BUG!");
                    }

                    using(StreamReader reader = new StreamReader(stream))
                    {
                        return reader
                            .ReadToEnd()
                            .Replace("__schema__", _schema)
                            .Replace(
                                "__version__",
                                PostgresStreamStore.CurrentVersion.ToString(CultureInfo.InvariantCulture));
                    }
                }
            });
    }
}