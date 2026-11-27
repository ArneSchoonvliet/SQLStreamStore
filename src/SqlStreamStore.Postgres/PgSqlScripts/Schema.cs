namespace SqlStreamStore.PgSqlScripts
{
    internal class Schema
    {
        private readonly string _schema;
        private readonly Scripts _scripts;

        public string Definition => _scripts.CreateSchema;
        public string Migration => _scripts.Migration;
        public string DropAll => _scripts.DropAll;
        public string EnableExplainAnalyze => _scripts.EnableExplainAnalyze;
        public string AppendToStream => $"{_schema}.append_to_stream";
        public string Scavenge => $"{_schema}.scavenge";
        public string SetStreamMetadata => $"{_schema}.set_stream_metadata";
        public string DeleteStream => $"{_schema}.delete_stream";
        public string DeleteStreamMessages => $"{_schema}.delete_stream_messages";
        public string ListStreams => $"{_schema}.list_streams";
        public string ListStreamsStartingWith => $"{_schema}.list_streams_starting_with";
        public string ListStreamsEndingWith => $"{_schema}.list_streams_ending_with";
        public string Read => $"{_schema}.read";
        public string ReadAll => $"{_schema}.read_all";
        public string ReadTrustedForward => $"{_schema}.read_trusted_forward";
        public string ReadAllHeadPosition => $"{_schema}.read_head_position";
        public string ReadStreamHeadPosition => $"{_schema}.read_stream_head_position";
        public string ReadStreamHeadVersion => $"{_schema}.read_stream_head_version";
        public string ReadXmin => $"{_schema}.read_xmin";
        public string ReadTransactions => $"{_schema}.read_transactions";
        public string ReadJsonData => $"{_schema}.read_json_data";
        public string ReadSchemaVersion => $"{_schema}.read_schema_version";

        /// <summary>
        ///     The schema qualified name of this store's <c>new_stream_message</c> composite type. Every
        ///     schema has its own, so parameters must say which one they mean or Npgsql cannot choose
        ///     between them when several stores share a database.
        /// </summary>
        public string NewStreamMessageTypeName { get; }

        /// <summary>
        ///     The schema qualified name of an array of <see cref="NewStreamMessageTypeName"/>.
        /// </summary>
        public string NewStreamMessageArrayTypeName { get; }

        public static string FetchAll(string refcursor) => $@"FETCH ALL IN ""{refcursor}"";";

        public Schema(string schema)
        {
            _schema = schema;
            _scripts = new Scripts(schema);

            // PostgreSQL folds unquoted identifiers to lower case; Npgsql looks the name up as is.
            NewStreamMessageTypeName = $"{schema.ToLowerInvariant()}.{PostgresNewStreamMessage.DataTypeName}";
            NewStreamMessageArrayTypeName = NewStreamMessageTypeName + "[]";
        }
    }
}