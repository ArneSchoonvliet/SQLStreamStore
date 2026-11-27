namespace SqlStreamStore
{
    /// <summary>
    ///     Represents a readable and writable stream store. Each write operation runs in its own transaction.
    /// </summary>
    public interface IStreamStore : IReadonlyStreamStore, IStreamWriter
    { }
}
