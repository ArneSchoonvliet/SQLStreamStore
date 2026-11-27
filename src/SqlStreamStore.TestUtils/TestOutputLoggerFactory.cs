namespace SqlStreamStore.TestUtils
{
    using System;
    using Microsoft.Extensions.Logging;
    using Xunit;

    /// <summary>
    ///     Sends everything the store logs to the output of the running test.
    /// </summary>
    public sealed class TestOutputLoggerFactory : ILoggerFactory
    {
        private readonly ITestOutputHelper _output;

        public TestOutputLoggerFactory(ITestOutputHelper output)
        {
            _output = output ?? throw new ArgumentNullException(nameof(output));
        }

        public ILogger CreateLogger(string categoryName) => new TestOutputLogger(_output, categoryName);

        public void AddProvider(ILoggerProvider provider)
            => throw new NotSupportedException("This factory only writes to the test output.");

        public void Dispose()
        { }

        private sealed class TestOutputLogger : ILogger
        {
            private readonly ITestOutputHelper _output;
            private readonly string _category;

            public TestOutputLogger(ITestOutputHelper output, string category)
            {
                _output = output;
                _category = category;
            }

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                if(!IsEnabled(logLevel))
                {
                    return;
                }

                var line = $"{DateTimeOffset.Now:yyyy-MM-dd HH:mm:ss.fff zzz} [{logLevel}] {_category}: {formatter(state, exception)}";
                if(exception != null)
                {
                    line += Environment.NewLine + exception;
                }

                try
                {
                    _output.WriteLine(line);
                }
                catch(InvalidOperationException)
                {
                    // Background work (subscriptions, polling, scavenging) can outlive the test that
                    // started it. xUnit refuses output once a test has finished; there is nobody to tell.
                }
            }
        }
    }
}
