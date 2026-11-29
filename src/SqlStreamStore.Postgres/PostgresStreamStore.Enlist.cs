namespace SqlStreamStore
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using Npgsql;
    using SqlStreamStore.Imports.Ensure.That;
    using Microsoft.Extensions.Logging;
    using SqlStreamStore.Streams;

    partial class PostgresStreamStore
    {
        /// <summary>
        ///     Returns a writer whose operations run inside a transaction that is owned by the caller.
        ///     Use this to make stream writes atomic with other work on the same database, e.g. the
        ///     transactional inbox / outbox pattern:
        ///     <code>
        ///     await using var connection = await dataSource.OpenConnectionAsync(ct);
        ///     await using var tx = await connection.BeginTransactionAsync(ct);
        ///     // ... claim / mark the inbox message as processed using the same tx ...
        ///     IStreamWriter writer = store.Enlist(tx);
        ///     await writer.AppendToStream(streamId, expectedVersion, messages, ct);
        ///     await tx.CommitAsync(ct);
        ///     </code>
        ///     Code that only needs to write can depend on <see cref="IStreamWriter"/>; the store itself
        ///     implements it too (one transaction per operation).
        /// </summary>
        /// <remarks>
        ///     <list type="bullet">
        ///     <item>The writer never commits, rolls back or disposes the transaction; the caller does.
        ///     Nothing is visible to readers or subscribers until the caller commits.</item>
        ///     <item>Every operation runs inside a savepoint. When an operation throws (for example a
        ///     <see cref="WrongExpectedVersionException"/>), the writer rolls back to that savepoint, so the
        ///     caller's transaction stays usable (e.g. to mark the inbox message as failed and commit).
        ///     PostgreSQL slows down for everybody once a single transaction holds more than 64
        ///     savepoints that wrote data, so commit in batches when you write a lot.</item>
        ///     <item>Deadlocks are not retried (PostgreSQL aborts the whole transaction); retry the
        ///     complete unit of work instead.</item>
        ///     <item>The connection must come from an <see cref="NpgsqlDataSource"/> built with
        ///     <see cref="NpgsqlDataSourceBuilderExtensions.AddPostgresStreamStoreTypes(NpgsqlDataSourceBuilder)"/>;
        ///     the simplest way is to share the data source you passed to
        ///     <see cref="PostgresStreamStoreSettings"/>.</item>
        ///     <item>Max-count scavenging after an append runs in the caller's transaction when
        ///     <see cref="PostgresStreamStoreSettings.ScavengeAsynchronously"/> is <c>false</c>. Otherwise
        ///     it is skipped; call <see cref="ScavengeStream"/> after commit if the stream has a max
        ///     count. Setting stream metadata always scavenges in the caller's transaction.</item>
        ///     <item>The writer is as thread-safe as the transaction it wraps: one operation at a time.</item>
        ///     <item>Keep these transactions short. Messages get their position when they are inserted
        ///     but only become visible on commit, so a long running transaction holds back
        ///     <c>ReadAllForwards</c>/all-stream subscribers. Configure <see cref="GapHandlingSettings"/>
        ///     so readers wait for in-flight transactions instead of skipping over them.</item>
        ///     </list>
        /// </remarks>
        /// <param name="transaction">An open transaction owned by the caller.</param>
        /// <returns>A writer bound to <paramref name="transaction"/>. It is cheap to create and needs no disposal.</returns>
        public IStreamWriter Enlist(NpgsqlTransaction transaction)
        {
            GuardAgainstDisposed();
            Ensure.That(transaction, nameof(transaction)).IsNotNull();

            return new EnlistedStreamWriter(this, transaction);
        }

        private sealed class EnlistedStreamWriter : IStreamWriter
        {
            private const string SavepointName = "sqlstreamstore_writer";

            private readonly PostgresStreamStore _store;
            private readonly NpgsqlTransaction _transaction;

            public EnlistedStreamWriter(PostgresStreamStore store, NpgsqlTransaction transaction)
            {
                _store = store;
                _transaction = transaction;
            }

            public async Task<AppendResult> AppendToStream(
                StreamId streamId,
                int expectedVersion,
                NewStreamMessage[] messages,
                CancellationToken cancellationToken = default)
            {
                GuardAppendToStream(streamId, messages);
                GuardUsable();

                _store.Logger.LogDebug(
                    "AppendToStream (enlisted) {streamId} with expected version {expectedVersion} and {messageCount} messages.",
                    streamId,
                    expectedVersion,
                    messages.Length);

                if(messages.Length == 0 && expectedVersion >= 0)
                {
                    // Same as the store: with an expected version and no messages there is nothing to do.
                    // The position is the head as the caller's transaction sees it, so it includes what
                    // that transaction appended itself.
                    var position = await InSavepoint(
                        () => _store.ReadHeadPositionInTransaction(_transaction, cancellationToken),
                        cancellationToken).ConfigureAwait(false);
                    return new AppendResult(expectedVersion, position);
                }

                var streamIdInfo = new StreamIdInfo(streamId);

                return await InSavepoint(
                    async () =>
                    {
                        var result = await _store
                            .ExecuteAppend(_transaction, streamIdInfo, expectedVersion, messages, cancellationToken)
                            .ConfigureAwait(false);

                        if(!_store._settings.ScavengeAsynchronously && messages.Length > 0)
                        {
                            await _store
                                .ScavengeInTransaction(streamIdInfo, _transaction, cancellationToken)
                                .ConfigureAwait(false);
                        }

                        return result;
                    },
                    cancellationToken).ConfigureAwait(false);
            }

            public Task DeleteStream(
                StreamId streamId,
                int expectedVersion = ExpectedVersion.Any,
                CancellationToken cancellationToken = default)
            {
                GuardDeleteStream(streamId);
                GuardUsable();

                _store.Logger.LogDebug(
                    "DeleteStream (enlisted) {streamId} with expected version {expectedVersion}.",
                    streamId,
                    expectedVersion);

                var streamIdInfo = new StreamIdInfo(streamId);

                return InSavepoint(
                    async () =>
                    {
                        await _store
                            .DeleteStreamInTransaction(streamIdInfo, expectedVersion, _transaction, cancellationToken)
                            .ConfigureAwait(false);
                        return true;
                    },
                    cancellationToken);
            }

            public Task DeleteMessage(
                StreamId streamId,
                Guid messageId,
                CancellationToken cancellationToken = default)
            {
                GuardDeleteMessage(streamId);
                GuardUsable();

                _store.Logger.LogDebug("DeleteMessage (enlisted) {streamId} with messageId {messageId}", streamId, messageId);

                var streamIdInfo = new StreamIdInfo(streamId);

                return InSavepoint(
                    async () =>
                    {
                        await _store
                            .DeleteEventsInternal(streamIdInfo, new[] { messageId }, _transaction, cancellationToken)
                            .ConfigureAwait(false);
                        return true;
                    },
                    cancellationToken);
            }

            public Task SetStreamMetadata(
                StreamId streamId,
                int expectedStreamMetadataVersion = ExpectedVersion.Any,
                int? maxAge = null,
                int? maxCount = null,
                string? metadataJson = null,
                CancellationToken cancellationToken = default)
            {
                GuardSetStreamMetadata(streamId, expectedStreamMetadataVersion);
                GuardUsable();

                _store.Logger.LogDebug(
                    "SetStreamMetadata (enlisted) {streamId} with expected metadata version {expectedStreamMetadataVersion}, max age {maxAge} and max count {maxCount}.",
                    streamId,
                    expectedStreamMetadataVersion,
                    maxAge,
                    maxCount);

                var streamIdInfo = new StreamIdInfo(streamId);

                return InSavepoint(
                    async () =>
                    {
                        await _store.SetStreamMetadataInTransaction(
                            streamIdInfo,
                            expectedStreamMetadataVersion,
                            maxAge,
                            maxCount,
                            metadataJson,
                            _transaction,
                            cancellationToken).ConfigureAwait(false);

                        // A lower max count applies immediately, like it does on the store.
                        await _store
                            .ScavengeInTransaction(streamIdInfo, _transaction, cancellationToken)
                            .ConfigureAwait(false);
                        return true;
                    },
                    cancellationToken);
            }

            private void GuardUsable()
            {
                _store.GuardAgainstDisposed();

                if(_transaction.Connection == null)
                {
                    throw new InvalidOperationException(
                        "The transaction this writer is enlisted in has already been committed or rolled back.");
                }
            }

            /// <summary>
            ///     Runs the operation in a savepoint so that a failure leaves the caller's transaction
            ///     exactly as it was before the call, and still usable.
            /// </summary>
            private async Task<T> InSavepoint<T>(Func<Task<T>> operation, CancellationToken cancellationToken)
            {
                await _transaction.SaveAsync(SavepointName, cancellationToken).ConfigureAwait(false);

                T result;
                try
                {
                    result = await operation().ConfigureAwait(false);
                }
                catch(Exception ex)
                {
                    try
                    {
                        // Not cancellable: the caller needs the transaction back in a usable state.
                        await _transaction.RollbackAsync(SavepointName, CancellationToken.None).ConfigureAwait(false);
                        await _transaction.ReleaseAsync(SavepointName, CancellationToken.None).ConfigureAwait(false);
                    }
                    catch(Exception rollbackException)
                    {
                        // Don't hide the original error; the caller's transaction is unusable anyway.
                        _store.Logger.LogWarning(
                            rollbackException,
                            "Rolling back to savepoint {savepoint} failed.",
                            SavepointName);
                    }

                    if(ex is InvalidCastException)
                    {
                        throw new InvalidOperationException(
                            "Could not write stream messages. The connection of the transaction passed to Enlist must " +
                            "come from an NpgsqlDataSource built with AddPostgresStreamStoreTypes().",
                            ex);
                    }

                    throw;
                }

                await _transaction.ReleaseAsync(SavepointName, cancellationToken).ConfigureAwait(false);

                return result;
            }
        }
    }
}
