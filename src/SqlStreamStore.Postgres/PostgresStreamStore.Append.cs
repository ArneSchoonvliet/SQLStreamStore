namespace SqlStreamStore
{
    using System.Threading;
    using System.Threading.Tasks;
    using Microsoft.Extensions.Logging;
    using Npgsql;
    using SqlStreamStore.Imports.Ensure.That;
    using SqlStreamStore.PgSqlScripts;
    using SqlStreamStore.Streams;

    partial class PostgresStreamStore
    {
        /// <summary>
        ///     How often an append is attempted when Postgres picks it as the victim of a deadlock.
        /// </summary>
        private const int MaxAppendAttempts = 2;

        protected override async Task<AppendResult> AppendToStreamInternal(
            string streamId,
            int expectedVersion,
            NewStreamMessage[] messages,
            CancellationToken cancellationToken)
        {
            var streamIdInfo = new StreamIdInfo(streamId);
            var result = await AppendWithDeadlockRetry(streamIdInfo, expectedVersion, messages, cancellationToken)
                .ConfigureAwait(false);

            if(_settings.ScavengeAsynchronously)
            {
                _ = Task.Run(() => TryScavenge(streamIdInfo, cancellationToken), cancellationToken);
            }
            else
            {
                await TryScavenge(streamIdInfo, cancellationToken).ConfigureAwait(false);
            }

            return result;
        }

        private async Task<AppendResult> AppendWithDeadlockRetry(
            StreamIdInfo streamIdInfo,
            int expectedVersion,
            NewStreamMessage[] messages,
            CancellationToken cancellationToken)
        {
            for(var attempt = 1;; attempt++)
            {
                try
                {
                    using(var connection = await OpenConnection(cancellationToken).ConfigureAwait(false))
                    using(var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false))
                    {
                        try
                        {
                            var result = await ExecuteAppend(transaction, streamIdInfo, expectedVersion, messages, cancellationToken)
                                .ConfigureAwait(false);

                            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);

                            return result;
                        }
                        catch(WrongExpectedVersionException)
                        {
                            await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                            throw;
                        }
                    }
                }
                catch(PostgresException ex) when(ex.IsDeadlock() && attempt < MaxAppendAttempts)
                {
                    Logger.LogDebug(
                        ex,
                        "Append to stream {streamId} was the victim of a deadlock; retrying (attempt {attempt} of {maxAttempts}).",
                        streamIdInfo.PostgresqlStreamId.IdOriginal,
                        attempt,
                        MaxAppendAttempts);
                }
            }
        }

        /// <summary>
        ///     Deletes messages that exceed the stream's max count. Normally this happens automatically
        ///     after an append. Call it after committing a transaction in which a writer from
        ///     <see cref="Enlist"/> appended to a stream that has a max count, when
        ///     <see cref="PostgresStreamStoreSettings.ScavengeAsynchronously"/> is enabled.
        /// </summary>
        /// <param name="streamId">The stream to scavenge.</param>
        /// <param name="cancellationToken">The cancellation instruction.</param>
        /// <returns>The number of scavenged messages, or -1 when scavenging failed (the failure is logged).</returns>
        public Task<int> ScavengeStream(StreamId streamId, CancellationToken cancellationToken = default)
        {
            GuardAgainstDisposed();
            Ensure.That(streamId, nameof(streamId)).IsNotNull();

            return TryScavenge(new StreamIdInfo(streamId), cancellationToken);
        }

        private async Task<AppendResult> ExecuteAppend(
            NpgsqlTransaction transaction,
            StreamIdInfo streamIdInfo,
            int expectedVersion,
            NewStreamMessage[] messages,
            CancellationToken cancellationToken)
        {
            using(var command = BuildFunctionCommand(
                      _schema.AppendToStream,
                      transaction,
                      Parameters.StreamId(streamIdInfo.PostgresqlStreamId),
                      Parameters.StreamIdOriginal(streamIdInfo.PostgresqlStreamId),
                      Parameters.MetadataStreamId(streamIdInfo.MetadataPosgresqlStreamId),
                      Parameters.ExpectedVersion(expectedVersion),
                      Parameters.CreatedUtc(_settings.GetUtcNow?.Invoke()),
                      Parameters.NewStreamMessages(_schema, messages)))
            {
                try
                {
                    using(var reader = await command
                              .ExecuteReaderAsync(cancellationToken)
                              .ConfigureAwait(false))
                    {
                        await reader.ReadAsync(cancellationToken).ConfigureAwait(false);

                        return new AppendResult(reader.GetInt32(0), reader.GetInt64(1));
                    }
                }
                catch(PostgresException ex) when(ex.IsWrongExpectedVersion())
                {
                    throw new WrongExpectedVersionException(
                        ErrorMessages.AppendFailedWrongExpectedVersion(streamIdInfo.PostgresqlStreamId.IdOriginal, expectedVersion),
                        streamIdInfo.PostgresqlStreamId.IdOriginal,
                        expectedVersion,
                        ex);
                }
            }
        }
    }
}
