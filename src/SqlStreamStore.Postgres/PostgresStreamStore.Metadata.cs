namespace SqlStreamStore
{
    using System.Threading;
    using System.Threading.Tasks;
    using Npgsql;
    using SqlStreamStore.PgSqlScripts;
    using SqlStreamStore.Streams;

    partial class PostgresStreamStore
    {
        protected override async Task<StreamMetadataResult> GetStreamMetadataInternal(
            string streamId,
            CancellationToken cancellationToken)
        {
            var streamIdInfo = new StreamIdInfo(streamId);

            using(var connection = await OpenConnection(cancellationToken).ConfigureAwait(false))
            using(var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
            {
                return await GetStreamMetadataInternal(streamIdInfo, transaction, cancellationToken).ConfigureAwait(false);
            }
        }

        private async Task<StreamMetadataResult> GetStreamMetadataInternal(
            StreamIdInfo streamIdInfo,
            NpgsqlTransaction transaction,
            CancellationToken cancellationToken)
        {
            var page = await ReadStreamInternal(
                streamIdInfo.MetadataPosgresqlStreamId,
                StreamVersion.End,
                1,
                ReadDirection.Backward,
                true,
                null,
                transaction,
                cancellationToken).ConfigureAwait(false);

            if(page.Status == PageReadStatus.StreamNotFound || page.Messages.Length == 0)
            {
                return new StreamMetadataResult(streamIdInfo.PostgresqlStreamId.IdOriginal, -1);
            }

            // Not null: the page was read with its data prefetched, and json_data is a NOT NULL column.
            var metadataMessage = (await page.Messages[0].GetJsonDataAs<MetadataMessage>(cancellationToken).ConfigureAwait(false))!;

            return new StreamMetadataResult(
                streamIdInfo.PostgresqlStreamId.IdOriginal,
                page.LastStreamVersion,
                metadataMessage.MaxAge,
                metadataMessage.MaxCount,
                metadataMessage.MetaJson);
        }

        protected override async Task<SetStreamMetadataResult> SetStreamMetadataInternal(
            string streamId,
            int expectedStreamMetadataVersion,
            int? maxAge,
            int? maxCount,
            string? metadataJson,
            CancellationToken cancellationToken)
        {
            int currentVersion;

            var streamIdInfo = new StreamIdInfo(streamId);

            using(var connection = await OpenConnection(cancellationToken).ConfigureAwait(false))
            using(var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
            {
                try
                {
                    currentVersion = await SetStreamMetadataInTransaction(
                        streamIdInfo,
                        expectedStreamMetadataVersion,
                        maxAge,
                        maxCount,
                        metadataJson,
                        transaction,
                        cancellationToken).ConfigureAwait(false);
                }
                catch(WrongExpectedVersionException)
                {
                    await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                    throw;
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }

            await TryScavenge(streamIdInfo, cancellationToken).ConfigureAwait(false);

            return new SetStreamMetadataResult(currentVersion);
        }

        /// <summary>
        ///     Writes the stream metadata. Never commits or rolls back the transaction.
        /// </summary>
        /// <returns>The current version of the metadata stream.</returns>
        private async Task<int> SetStreamMetadataInTransaction(
            StreamIdInfo streamIdInfo,
            int expectedStreamMetadataVersion,
            int? maxAge,
            int? maxCount,
            string? metadataJson,
            NpgsqlTransaction transaction,
            CancellationToken cancellationToken)
        {
            var metadata = new MetadataMessage
            {
                StreamId = streamIdInfo.PostgresqlStreamId.IdOriginal,
                MaxAge = maxAge,
                MaxCount = maxCount,
                MetaJson = metadataJson
            };

            using(var command = BuildFunctionCommand(
                _schema.SetStreamMetadata,
                transaction,
                Parameters.StreamId(streamIdInfo.PostgresqlStreamId),
                Parameters.MetadataStreamId(streamIdInfo.MetadataPosgresqlStreamId),
                Parameters.MetadataStreamIdOriginal(streamIdInfo.MetadataPosgresqlStreamId),
                Parameters.OptionalMaxAge(metadata.MaxAge),
                Parameters.OptionalMaxCount(metadata.MaxCount),
                Parameters.ExpectedVersion(expectedStreamMetadataVersion),
                Parameters.CreatedUtc(_settings.GetUtcNow?.Invoke()),
                Parameters.MetadataStreamMessage(
                    _schema,
                    streamIdInfo.MetadataPosgresqlStreamId,
                    expectedStreamMetadataVersion,
                    metadata)))
            {
                try
                {
                    return (int) (await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
                }
                catch(PostgresException ex) when(ex.IsWrongExpectedVersion())
                {
                    throw new WrongExpectedVersionException(
                        ErrorMessages.AppendFailedWrongExpectedVersion(
                            streamIdInfo.MetadataPosgresqlStreamId.IdOriginal,
                            expectedStreamMetadataVersion),
                        streamIdInfo.PostgresqlStreamId.IdOriginal,
                        expectedStreamMetadataVersion,
                        ex);
                }
            }
        }
    }
}
