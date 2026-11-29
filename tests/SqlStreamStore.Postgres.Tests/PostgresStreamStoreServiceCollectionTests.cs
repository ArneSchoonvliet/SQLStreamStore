#if !BASELINE
namespace SqlStreamStore
{
    using System;
    using System.Collections.Concurrent;
    using System.Collections.Generic;
    using System.Diagnostics;
    using System.Linq;
    using System.Threading.Tasks;
    using Microsoft.Extensions.DependencyInjection;
    using Microsoft.Extensions.Logging;
    using Shouldly;
    using SqlStreamStore.Streams;
    using SqlStreamStore.TestUtils;
    using Xunit;

    /// <summary>
    ///     AddPostgresStreamStore: an application registers the store in its container, and the store logs
    ///     through the logging of that application without the application handing it a logger factory.
    /// </summary>
    public class PostgresStreamStoreServiceCollectionTests : IClassFixture<PostgresStreamStoreFixturePool>
    {
        // The schema of the pool's default fixture, which has the tables.
        private const string Schema = "dbo";

        private static readonly string[] s_namesOfStoreSubscriptionAndNotifier =
        {
            "SqlStreamStore.PostgresStreamStore",
            "SqlStreamStore.Subscriptions.AllStreamSubscription",
            "SqlStreamStore.Subscriptions.PollingStreamStoreNotifier"
        };

        private readonly PostgresStreamStoreFixturePool _fixturePool;
        private readonly ITestOutputHelper _output;

        public PostgresStreamStoreServiceCollectionTests(PostgresStreamStoreFixturePool fixturePool, ITestOutputHelper output)
        {
            _fixturePool = fixturePool;
            _output = output;
        }

        [Fact]
        public async Task Store_logs_to_the_logger_factory_of_the_container()
        {
            using var fixture = await _fixturePool.Get(_output);
            var containerLogs = new RecordedLogs();
            var services = new ServiceCollection()
                .AddSingleton<ILoggerFactory>(containerLogs)
                .AddPostgresStreamStore(_ => new PostgresStreamStoreSettings(fixture.ConnectionString) { Schema = Schema });

            using (var provider = services.BuildServiceProvider())
            {
                await UseStoreSubscriptionAndNotifier(provider.GetRequiredService<IStreamStore>(), containerLogs);
            }

            containerLogs.Names.ShouldBe(s_namesOfStoreSubscriptionAndNotifier);
        }

        [Fact]
        public async Task Store_works_in_a_container_without_logging()
        {
            using var fixture = await _fixturePool.Get(_output);
            var services = new ServiceCollection()
                .AddPostgresStreamStore(_ => new PostgresStreamStoreSettings(fixture.ConnectionString) { Schema = Schema });

            using var provider = services.BuildServiceProvider();
            var store = provider.GetRequiredService<IStreamStore>();

            using (var subscription = store.SubscribeToAll(Position.None, (_, __, ___) => Task.CompletedTask))
            {
                await subscription.Started.WithTimeout();
            }
        }

        [Fact]
        public void Registers_one_store_and_not_as_a_stream_writer()
        {
            using var provider = new ServiceCollection()
                .AddPostgresStreamStore(_ => new PostgresStreamStoreSettings("Host=localhost"))
                .BuildServiceProvider();

            var store = provider.GetRequiredService<PostgresStreamStore>();

            provider.GetRequiredService<IStreamStore>().ShouldBeSameAs(store);
            provider.GetRequiredService<IReadonlyStreamStore>().ShouldBeSameAs(store);
            // Code that asks for a writer has to get the one of its transaction (Enlist), never the store.
            provider.GetService<IStreamWriter>().ShouldBeNull();
        }

        [Fact]
        public void Creates_the_settings_once_and_only_when_the_store_is_asked_for()
        {
            var created = 0;
            using var provider = new ServiceCollection()
                .AddPostgresStreamStore(_ =>
                {
                    created++;
                    return new PostgresStreamStoreSettings("Host=localhost");
                })
                .BuildServiceProvider();

            created.ShouldBe(0);

            provider.GetRequiredService<IStreamStore>();
            provider.GetRequiredService<IReadonlyStreamStore>();
            provider.GetRequiredService<PostgresStreamStore>();

            created.ShouldBe(1);
        }

        [Fact]
        public void Adding_a_store_again_replaces_the_one_added_before()
        {
            var created = new List<string>();
            using var provider = new ServiceCollection()
                .AddPostgresStreamStore(_ =>
                {
                    created.Add("first");
                    return new PostgresStreamStoreSettings("Host=localhost");
                })
                .AddPostgresStreamStore(_ =>
                {
                    created.Add("second");
                    return new PostgresStreamStoreSettings("Host=localhost");
                })
                .BuildServiceProvider();

            var store = provider.GetRequiredService<PostgresStreamStore>();

            provider.GetRequiredService<IStreamStore>().ShouldBeSameAs(store);
            provider.GetRequiredService<IReadonlyStreamStore>().ShouldBeSameAs(store);
            created.ShouldBe(new[] { "second" });
        }

        [Fact]
        public async Task Container_disposes_the_store_once()
        {
            var provider = new ServiceCollection()
                .AddPostgresStreamStore(_ => new PostgresStreamStoreSettings("Host=localhost"))
                .BuildServiceProvider();
            var store = provider.GetRequiredService<PostgresStreamStore>();
            // Asked for under every type, so the container knows the store three times.
            provider.GetRequiredService<IStreamStore>();
            provider.GetRequiredService<IReadonlyStreamStore>();
            var disposed = 0;
            store.OnDispose += () => disposed++;

            provider.Dispose();

            disposed.ShouldBe(1);
            await Should.ThrowAsync<ObjectDisposedException>(() => store.ReadHeadPosition());
        }

        [Fact]
        public void Rejects_missing_arguments()
        {
            IServiceCollection noServices = null;

            Should.Throw<ArgumentNullException>(
                () => noServices.AddPostgresStreamStore(_ => new PostgresStreamStoreSettings("Host=localhost")))
                .ParamName.ShouldBe("services");
            Should.Throw<ArgumentNullException>(() => new ServiceCollection().AddPostgresStreamStore(null))
                .ParamName.ShouldBe("createSettings");
        }

        [Fact]
        public void Reports_a_function_that_returns_no_settings()
        {
            using var provider = new ServiceCollection()
                .AddPostgresStreamStore(_ => null)
                .BuildServiceProvider();

            var exception = Should.Throw<InvalidOperationException>(() => provider.GetRequiredService<IStreamStore>());

            exception.Message.ShouldBe("The function given to AddPostgresStreamStore returned no settings.");
        }

        /// <summary>
        ///     Makes the three parts that log do so: the store, a subscription, and the default notifier that
        ///     the store creates for its first subscription.
        /// </summary>
        private static async Task UseStoreSubscriptionAndNotifier(IStreamStore store, RecordedLogs expectedIn)
        {
            await store.ReadAllForwards(Position.Start, 1);

            using (var subscription = store.SubscribeToAll(Position.None, (_, __, ___) => Task.CompletedTask))
            {
                await subscription.Started.WithTimeout();
                // The notifier logs every time it has polled the store.
                await expectedIn.WaitFor("SqlStreamStore.Subscriptions.PollingStreamStoreNotifier");
            }
        }

        /// <summary>A logger factory that remembers the names under which something was logged, at any level.</summary>
        private sealed class RecordedLogs : ILoggerFactory
        {
            private readonly ConcurrentDictionary<string, bool> _names = new ConcurrentDictionary<string, bool>();

            public string[] Names => _names.Keys.OrderBy(name => name, StringComparer.Ordinal).ToArray();

            public async Task WaitFor(string name)
            {
                var waited = Stopwatch.StartNew();
                while (!_names.ContainsKey(name))
                {
                    if (waited.Elapsed > TimeSpan.FromSeconds(30))
                    {
                        throw new TimeoutException(
                            $"Nothing was logged under '{name}'. Logged under: [{string.Join(", ", Names)}]");
                    }

                    await Task.Delay(20);
                }
            }

            public ILogger CreateLogger(string categoryName) => new Recorder(_names, categoryName);

            public void AddProvider(ILoggerProvider provider)
            { }

            public void Dispose()
            { }

            private sealed class Recorder : ILogger
            {
                private readonly ConcurrentDictionary<string, bool> _names;
                private readonly string _name;

                public Recorder(ConcurrentDictionary<string, bool> names, string name)
                {
                    _names = names;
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
                    => _names.TryAdd(_name, true);
            }
        }
    }
}
#endif
