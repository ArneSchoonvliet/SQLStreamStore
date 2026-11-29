namespace SqlStreamStore.TestUtils
{
    using System;
    using System.Threading.Tasks;

    public static class TaskExtensions
    {
        /// <summary>
        ///     Awaits the task, but no longer than <paramref name="timeout"/> milliseconds. A failure of the
        ///     task is thrown as is.
        /// </summary>
        /// <exception cref="TimeoutException">The task did not complete in time.</exception>
        public static Task<T> WithTimeout<T>(this Task<T> task, int timeout = 10000)
            => task.WaitAsync(TimeSpan.FromMilliseconds(timeout));

        /// <inheritdoc cref="WithTimeout{T}"/>
        public static Task WithTimeout(this Task task, int timeout = 10000)
            => task.WaitAsync(TimeSpan.FromMilliseconds(timeout));
    }
}