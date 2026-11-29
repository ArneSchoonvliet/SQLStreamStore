namespace SqlStreamStore
{
    using System.Threading;
    using System.Threading.Tasks;
    using Shouldly;
    using SqlStreamStore.PgSqlScripts;
    using Xunit;

    public class PostgresStreamStoreAcceptanceTests : AcceptanceTests, IClassFixture<PostgresStreamStoreFixturePool>
    {
        private readonly PostgresStreamStoreFixturePool _fixturePool;

        public PostgresStreamStoreAcceptanceTests(
            PostgresStreamStoreFixturePool fixturePool,
            ITestOutputHelper testOutputHelper)
            : base(testOutputHelper)
        {
            _fixturePool = fixturePool;
        }

        protected override async Task<IStreamStoreFixture> CreateFixture()
            => await _fixturePool.Get(TestOutputHelper);

        [Fact]
        public async Task Can_check_schema()
        {
            using(var fixture = await _fixturePool.Get(TestOutputHelper))
            {
                var result = await fixture.PostgresStreamStore.CheckSchema();

                result.ShouldBe(new CheckSchemaResult(
                    PostgresStreamStore.CurrentVersion,
                    PostgresStreamStore.CurrentVersion));
                result.IsMatch.ShouldBeTrue();
            }
        }

        [Fact]
        public async Task Can_export_database_migration_script()
        {
            var schema = "custom_schema";
            using(var fixture = await _fixturePool.Get(TestOutputHelper, schema))
            {
                var sqlScript = fixture.PostgresStreamStore.GetMigrationScript();
                sqlScript.ShouldBe(new Scripts(schema).Migration);
            }
        }

        [Fact]
        public async Task Can_create_the_schema_repeatedly()
        {
            // The fixture has created it already.
            using(var fixture = await _fixturePool.Get(TestOutputHelper))
            {
                await fixture.PostgresStreamStore.CreateSchemaIfNotExists();
                await fixture.PostgresStreamStore.CreateSchemaIfNotExists();

                (await fixture.PostgresStreamStore.CheckSchema()).IsMatch.ShouldBeTrue();
            }
        }

        [Fact]
        public void Can_export_database_creation_script()
        {
            const string schema = "custom_schema";
            using(var store = new PostgresStreamStore(
                      new PostgresStreamStoreSettings("Host=localhost;Database=sss") { Schema = schema }))
            {
                var sqlScript = store.GetSchemaCreationScript();

                sqlScript.ShouldBe(new Scripts(schema).CreateSchema);
            }
        }

#if !BASELINE // ScavengeStream is new as a public method.
        [Fact]
        public async Task When_scavenging_fails_then_should_return_negative_one()
        {
            using(var fixture = await _fixturePool.Get(TestOutputHelper))
            using(var cts = new CancellationTokenSource())
            {
                cts.Cancel();

                var result = await fixture.PostgresStreamStore.ScavengeStream("stream-1", cts.Token);

                result.ShouldBe(-1);
            }
        }
#endif
    }
}
