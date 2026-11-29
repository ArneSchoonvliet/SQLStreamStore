namespace SqlStreamStore.Streams
{
    /// <summary>
    ///     Stream expected version constants.
    /// </summary>
    public static class ExpectedVersion
    {
        /// <summary>
        ///     Nothing should have been appended to the stream yet. If something has,
        ///     then will be considered a concurrency problem.
        /// </summary>
        /// <remarks>
        ///     <para>
        ///     When appending, the stream does not have to exist: a stream that does not exist is created,
        ///     as if it existed and was empty. Applications save a new stream this way, so it is part of the
        ///     contract. Appending the same messages a second time is idempotent, and not a concurrency
        ///     problem. Appending them again together with new messages is one: the new messages are not
        ///     appended.
        ///     </para>
        ///     <para>
        ///     When deleting, the stream has to exist.
        ///     </para>
        /// </remarks>
        public const int EmptyStream = -1;

        /// <summary>
        ///     Any version.
        /// </summary>
        public const int Any = -2;

        /// <summary>
        ///     Stream should not exist. If stream exists, then will be considered
        ///     a concurrency problem.
        /// </summary>
        public const int NoStream = -3;
    }
}
