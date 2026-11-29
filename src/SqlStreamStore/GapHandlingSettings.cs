namespace SqlStreamStore
{
    using System;

    /// <summary>
    ///     Configures how reading all streams deals with gaps in the positions, which appear while
    ///     transactions that already took a position have not been committed yet.
    /// </summary>
    public class GapHandlingSettings
    {
        /// <summary>
        ///     Initializes a new instance of <see cref="GapHandlingSettings"/>.
        /// </summary>
        /// <param name="minimumWarnTime">See <see cref="MinimumWarnTime"/>.</param>
        /// <param name="skipTime">See <see cref="SkipTime"/>.</param>
        /// <param name="safetyGap">See <see cref="SafetyGap"/>.</param>
        /// <param name="initialPollingDelay">See <see cref="InitialPollingDelay"/>.</param>
        /// <param name="pollingBackoffIncrement">See <see cref="PollingBackoffIncrement"/>.</param>
        /// <param name="pollingBackoffIntervalCount">See <see cref="PollingBackoffIntervalCount"/>.</param>
        /// <exception cref="ArgumentOutOfRangeException">
        ///     A time, delay or increment is negative, or <paramref name="pollingBackoffIntervalCount"/> is not positive.
        /// </exception>
        /// <exception cref="ArgumentException">
        ///     <paramref name="minimumWarnTime"/> is not less than <paramref name="skipTime"/>.
        /// </exception>
        public GapHandlingSettings(
            long minimumWarnTime,
            long skipTime,
            uint safetyGap = 1000,
            int initialPollingDelay = 100,
            int pollingBackoffIncrement = 25,
            int pollingBackoffIntervalCount = 5)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(minimumWarnTime);
            ArgumentOutOfRangeException.ThrowIfNegative(initialPollingDelay);
            ArgumentOutOfRangeException.ThrowIfNegative(pollingBackoffIncrement);
            // The polling loop divides by it.
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pollingBackoffIntervalCount);

            if(minimumWarnTime >= skipTime)
                throw new ArgumentException("'MinimumWarnTime' must be less than 'SkipTime'.", nameof(minimumWarnTime));

            MinimumWarnTime = minimumWarnTime;
            SkipTime = skipTime;
            SafetyGap = safetyGap;
            InitialPollingDelay = initialPollingDelay;
            PollingBackoffIncrement = pollingBackoffIncrement;
            PollingBackoffIntervalCount = pollingBackoffIntervalCount;
        }

        /// <summary>
        /// The time in milliseconds that needs to pass before we start logging warnings that transactions
        /// are taking longer than expected. Used to detect potential deadlocks or slow transactions.
        /// Must be less than <see cref="SkipTime"/>.
        /// </summary>
        public long MinimumWarnTime { get; }

        /// <summary>
        /// The maximum time in milliseconds to wait for gap-filling transactions to complete.
        /// After this timeout, the system will proceed despite potential gaps, logging an error
        /// about a possible skipped event. This prevents indefinite blocking on stuck transactions.
        /// </summary>
        public long SkipTime { get; }

        /// <summary>
        /// The safety buffer added to transaction IDs when checking against PostgreSQL's Xmin
        /// (oldest visible transaction). A gap is considered permanent (from a rolled-back transaction)
        /// only if: MaximumTransactionId + SafetyGap is lower than Xmin. 
        /// Default: 1000. Higher values are more conservative but may cause unnecessary polling.
        /// Should at least be equal to the maximum number of transactions that can be in progress at the same time
        /// </summary>
        public uint SafetyGap { get; }

        /// <summary>
        /// The initial delay in milliseconds between polling attempts when waiting for transactions
        /// to complete. This delay increases over time via exponential backoff.
        /// Default: 100ms.
        /// </summary>
        public int InitialPollingDelay { get; }

        /// <summary>
        /// The amount in milliseconds to increase the polling delay each time the backoff interval
        /// is reached. For example, with a 25ms increment, delays progress: 100ms → 125ms → 150ms.
        /// Default: 25ms.
        /// </summary>
        public int PollingBackoffIncrement { get; }

        /// <summary>
        /// The number of polling iterations before increasing the delay. For example, with an interval
        /// of 5, the delay increases after every 5th poll attempt (after iterations 5, 10, 15, etc.).
        /// Default: 5.
        /// </summary>
        public int PollingBackoffIntervalCount { get; }
    }
}