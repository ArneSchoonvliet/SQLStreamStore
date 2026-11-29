namespace SqlStreamStore.Streams
{
    using System;

    /// <summary>
    ///     Which stream ids <see cref="IReadonlyStreamStore.ListStreams(Pattern, int, string, System.Threading.CancellationToken)"/>
    ///     returns.
    /// </summary>
    /// <remarks>
    ///     The text of a pattern is a SQL <c>LIKE</c> pattern, not literal text: anywhere in it <c>%</c>
    ///     matches any number of characters (also none) and <c>_</c> matches exactly one character.
    ///     Applications rely on this, so it is part of the contract.
    /// </remarks>
    public abstract class Pattern
    {
        /// <summary>
        ///     Matches the stream ids that start with <paramref name="pattern"/>.
        /// </summary>
        /// <param name="pattern">
        ///     The start of the stream id, in which <c>%</c> and <c>_</c> are wildcards:
        ///     <c>StartsWith("order/%/123")</c> matches <c>order/eu/123</c> and <c>order/us/1234</c>, and
        ///     <c>StartsWith("order_")</c> matches <c>order_1</c> as well as <c>orders</c>. To match
        ///     <c>%</c>, <c>_</c> or <c>\</c> itself, put a backslash before it:
        ///     <c>StartsWith(@"order\_")</c> matches <c>order_1</c> but not <c>orders</c>.
        /// </param>
        public static Pattern StartsWith(string pattern) => new StartingWith(pattern);

        /// <summary>
        ///     Matches the stream ids that end with <paramref name="pattern"/>.
        /// </summary>
        /// <param name="pattern">
        ///     The end of the stream id, in which <c>%</c> and <c>_</c> are wildcards:
        ///     <c>EndsWith("_done")</c> matches <c>1_done</c> as well as <c>1-done</c>. To match <c>%</c>,
        ///     <c>_</c> or <c>\</c> itself, put a backslash after it, not before it:
        ///     <c>EndsWith(@"_\done")</c> matches <c>1_done</c> but not <c>1-done</c>. (The store compares
        ///     the reversed id with the reversed pattern.)
        /// </param>
        public static Pattern EndsWith(string pattern) => new EndingWith(pattern);

        /// <summary>
        ///     Matches every stream id.
        /// </summary>
        public static Pattern Anything() => new Any();

        public static ArgumentException Unrecognized(string paramName)
            => new ArgumentException("Unrecognized pattern.", paramName);

        public string? Value { get; }

        protected Pattern(string? value)
        {
            Value = value;
        }

        public class StartingWith : Pattern
        {
            protected internal StartingWith(string value) : base(value)
            { }
        }

        public class EndingWith : Pattern
        {
            protected internal EndingWith(string value) : base(value)
            { }
        }

        public class Any : Pattern
        {
            protected internal Any() : base(null)
            { }
        }
    }
}