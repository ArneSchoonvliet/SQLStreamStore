namespace SqlStreamStore
{
    using System;
    using System.Collections.Concurrent;
    using System.Diagnostics;
    using System.Linq;
    using System.Threading;
    using System.Threading.Tasks;
    using Shouldly;
    using SqlStreamStore.Streams;
    using SqlStreamStore.Subscriptions;
    using SqlStreamStore.TestUtils;
    using Xunit;
#if BASELINE
    using System.Runtime.CompilerServices;
    using SqlStreamStore.Logging;
#else
    using Microsoft.Extensions.Logging;
#endif

    /// <summary>
    ///     The names the library logs under. Applications set log levels by these names, for example
    ///     "SqlStreamStore": "Warning", so another name silently changes what they log. All of them start
    ///     with "SqlStreamStore.", so that one level covers the whole library.
    /// </summary>
    public class PostgresStreamStoreLoggingTests : IClassFixture<PostgresStreamStoreFixturePool>
    {
        // The schema of the pool's default fixture, which has the tables.
        private const string Schema = "dbo";

        private readonly PostgresStreamStoreFixturePool _fixturePool;
        private readonly ITestOutputHelper _output;

        public PostgresStreamStoreLoggingTests(PostgresStreamStoreFixturePool fixturePool, ITestOutputHelper output)
        {
            _fixturePool = fixturePool;
            _output = output;
        }

        [Fact]
        public async Task Logs_under_the_names_that_applications_set_log_levels_for()
        {
            using var fixture = await _fixturePool.Get(_output);
            using var logs = new CapturedLogs();
            var settings = new PostgresStreamStoreSettings(fixture.ConnectionString) { Schema = Schema };

#if BASELINE
            using (var store = new PostgresStreamStore(settings))
#else
            using (var store = new PostgresStreamStore(settings, logs))
#endif
            {
                await store.AppendToStream(
                    "stream-1",
                    ExpectedVersion.NoStream,
                    new[] { new NewStreamMessage(Guid.NewGuid(), "type", "{}") });
                await store.ReadAllForwards(Position.Start, 10);

                using (var all = store.SubscribeToAll(Position.None, (_, __, ___) => Task.CompletedTask))
                using (var one = store.SubscribeToStream("stream-1", StreamVersion.None, (_, __, ___) => Task.CompletedTask))
                {
                    await all.Started.WithTimeout();
                    await one.Started.WithTimeout();
                }
            }

            // The notifier only logs above trace level when it cannot read the head of the store.
            Func<CancellationToken, Task<long>> noStore = _ => throw new InvalidOperationException("There is no store.");
#if BASELINE
            using (new PollingStreamStoreNotifier(noStore, 10))
#else
            using (new PollingStreamStoreNotifier(noStore, 10, logs))
#endif
            {
                await logs.WaitFor("SqlStreamStore.Subscriptions.PollingStreamStoreNotifier");
            }

            logs.Names.ShouldBe(new[]
            {
                "SqlStreamStore.PostgresStreamStore",
                "SqlStreamStore.Subscriptions.AllStreamSubscription",
                "SqlStreamStore.Subscriptions.PollingStreamStoreNotifier",
                "SqlStreamStore.Subscriptions.StreamSubscription"
            });
        }

        /// <summary>The names under which something was logged, at any level.</summary>
        private sealed class CapturedLogs : IDisposable
#if !BASELINE
            , ILoggerFactory
#endif
        {
            private readonly ConcurrentDictionary<string, bool> _names = new ConcurrentDictionary<string, bool>();

            public CapturedLogs()
            {
#if BASELINE
                LibLogCapture.Record = Add;
#endif
            }

            public string[] Names => _names.Keys.OrderBy(name => name, StringComparer.Ordinal).ToArray();

            public async Task WaitFor(string name)
            {
                var waited = Stopwatch.StartNew();
                while (!_names.ContainsKey(name))
                {
                    if (waited.Elapsed > TimeSpan.FromSeconds(30))
                    {
                        throw new TimeoutException($"Nothing was logged under '{name}'. Logged under: {string.Join(", ", Names)}");
                    }

                    await Task.Delay(20);
                }
            }

            public void Dispose()
            {
#if BASELINE
                LibLogCapture.Record = null;
#endif
            }

            private void Add(string name) => _names.TryAdd(name, true);

#if !BASELINE
            public ILogger CreateLogger(string categoryName) => new Recorder(this, categoryName);

            public void AddProvider(ILoggerProvider provider)
            { }

            private sealed class Recorder : ILogger
            {
                private readonly CapturedLogs _logs;
                private readonly string _name;

                public Recorder(CapturedLogs logs, string name)
                {
                    _logs = logs;
                    _name = name;
                }

                public IDisposable BeginScope<TState>(TState state) => null;

                public bool IsEnabled(LogLevel logLevel) => true;

                public void Log<TState>(
                    LogLevel logLevel,
                    EventId eventId,
                    TState state,
                    Exception exception,
                    Func<TState, Exception, string> formatter)
                    => _logs.Add(_name);
            }
#endif
        }
    }

#if BASELINE
    /// <summary>
    ///     Package 6.0.0 logs through LibLog, which hands out loggers of the provider that is current at
    ///     that moment; the subscriptions and the notifier ask once, when they are first used. So this
    ///     provider is in place before any test runs. It logs nothing unless a test is capturing.
    /// </summary>
    internal sealed class LibLogCapture : ILogProvider
    {
        internal static volatile Action<string> Record;

        [ModuleInitializer]
        internal static void Install() => LogProvider.SetCurrentLogProvider(new LibLogCapture());

        public Logger GetLogger(string name) => (logLevel, messageFunc, exception, formatParameters) =>
        {
            var record = Record;
            if (record == null)
            {
                return false;
            }

            // Without a message, the library only asks whether the level is enabled.
            if (messageFunc != null)
            {
                record(name);
            }

            return true;
        };

        public IDisposable OpenNestedContext(string message) => null;

        public IDisposable OpenMappedContext(string key, object value, bool destructure = false) => null;
    }
#endif
}
