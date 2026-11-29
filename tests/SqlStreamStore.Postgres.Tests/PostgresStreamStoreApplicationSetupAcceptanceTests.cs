namespace SqlStreamStore
{
    using System.Threading.Tasks;
    using Xunit;

    /// <summary>
    ///     The acceptance tests once more, with the store set up the way applications set it up, which is
    ///     not how <see cref="PostgresStreamStoreAcceptanceTests"/> does it: a data source of their own (to
    ///     which they added the stream store types), gap handling switched on, and the default schema.
    /// </summary>
    public partial class PostgresStreamStoreApplicationSetupAcceptanceTests
        : AcceptanceTests, IClassFixture<PostgresStreamStoreFixturePool>
    {
        private const string DefaultSchema = "public";

        // The values an application in production runs with.
        private static readonly GapHandlingSettings s_gapHandlingSettings = new GapHandlingSettings(
            minimumWarnTime: 100_000,
            skipTime: 150_000,
            safetyGap: 1000,
            initialPollingDelay: 100,
            pollingBackoffIncrement: 50,
            pollingBackoffIntervalCount: 1);

        private readonly PostgresStreamStoreFixturePool _fixturePool;

        public PostgresStreamStoreApplicationSetupAcceptanceTests(
            PostgresStreamStoreFixturePool fixturePool,
            ITestOutputHelper testOutputHelper)
            : base(testOutputHelper)
        {
            _fixturePool = fixturePool;
        }

        protected override async Task<IStreamStoreFixture> CreateFixture()
            => await _fixturePool.Get(TestOutputHelper, DefaultSchema, s_gapHandlingSettings, ownDataSource: true);
    }
}
