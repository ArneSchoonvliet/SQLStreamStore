namespace SqlStreamStore
{
    using System;
    using System.Collections.Generic;
    using System.IO;
    using System.Linq;
    using System.Threading;
    using System.Threading.Tasks;
    using Npgsql;
    using Shouldly;
    using SqlStreamStore.Streams;
    using Xunit;

    /// <summary>
    ///     Upgrading and dropping the database objects of a store.
    /// </summary>
    public class PostgresSchemaTests : IClassFixture<PostgresStreamStoreFixturePool>
    {
        private static readonly CheckSchemaResult s_upToDate = new CheckSchemaResult(
            PostgresStreamStore.CurrentVersion,
            PostgresStreamStore.CurrentVersion);

        private readonly PostgresStreamStoreFixturePool _fixturePool;
        private readonly ITestOutputHelper _output;

        public PostgresSchemaTests(PostgresStreamStoreFixturePool fixturePool, ITestOutputHelper output)
        {
            _fixturePool = fixturePool;
            _output = output;
        }

        // Each case has its own schema, and so its own pooled database: a case that fails half way
        // leaves an old schema behind, which must not break the other one.
        [Theory]
        [InlineData("package-5.0.0", "legacy_5")] // also the schema of package 4.0.1
        [InlineData("package-6.0.0", "legacy_6")]
        public async Task Migration_script_upgrades_the_database_of_a_released_package(string package, string schema)
        {
            using var fixture = await _fixturePool.Get(_output, schema);
            var store = fixture.PostgresStreamStore;
            var newInstallation = await ReadFunctionsOfNewInstallation(store, schema);

            // The database as the old package left it, with data written by its functions.
            await store.DropAll();
            await Execute(store, LegacySchema(package, schema));
            await store.AppendToStream("stream-1", ExpectedVersion.NoStream, Messages(1, 2, 3));

            // Every released package stamped a new database with version 3.
            (await store.CheckSchema()).ShouldBe(new CheckSchemaResult(3, PostgresStreamStore.CurrentVersion));

            await Execute(store, store.GetMigrationScript());

            (await store.CheckSchema()).ShouldBe(s_upToDate);
            ShouldBeTheSameFunctions(await ReadFunctions(store, schema), newInstallation);

            // The data is still there...
            (await store.ReadStreamForwards("stream-1", StreamVersion.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(1), Id(2), Id(3) });
            (await store.ReadAllForwards(Position.Start, 10)).Messages
                .Select(m => m.MessageId).ShouldBe(new[] { Id(1), Id(2), Id(3) });

            // ...and it is handled by the new functions: before version 6 this append succeeded, by
            // filling the hole the deleted message left.
            await store.DeleteMessage("stream-1", Id(1));
            var exception = await Record.ExceptionAsync(
                () => store.AppendToStream("stream-1", ExpectedVersion.EmptyStream, Messages(4)));
            exception.ShouldBeOfType<WrongExpectedVersionException>();
            (await store.ReadStreamHeadVersion("stream-1")).ShouldBe(2);

            // Neither running the script again nor creating the schema again (which applications do
            // when they are deployed) changes anything.
            await Execute(store, store.GetMigrationScript());
            await store.CreateSchemaIfNotExists();

            (await store.CheckSchema()).ShouldBe(s_upToDate);
            ShouldBeTheSameFunctions(await ReadFunctions(store, schema), newInstallation);
        }

        [Fact]
        public async Task Creating_the_schema_again_upgrades_the_database_of_package_6()
        {
            // The functions of package 6.0.0 can all be replaced in place, so for its databases the
            // migration script is not needed. (Older ones have a read_all that cannot be replaced.)
            const string schema = "legacy_6";
            using var fixture = await _fixturePool.Get(_output, schema);
            var store = fixture.PostgresStreamStore;
            var newInstallation = await ReadFunctionsOfNewInstallation(store, schema);

            await store.DropAll();
            await Execute(store, LegacySchema("package-6.0.0", schema));
            await store.SetStreamMetadata("stream-1", maxCount: 2);

            await store.CreateSchemaIfNotExists();

            (await store.CheckSchema()).ShouldBe(s_upToDate);
            ShouldBeTheSameFunctions(await ReadFunctions(store, schema), newInstallation);
            await store.SetStreamMetadata("stream-1", maxCount: 3);
            var metadata = await store.GetStreamMetadata("stream-1");
            metadata.MaxCount.ShouldBe(3);
            metadata.MetadataStreamVersion.ShouldBe(1);
        }

        [Fact]
        public async Task Migration_script_keeps_a_new_installation_up_to_date()
        {
            // The script used to stamp another version than a new installation got, so that one of
            // the two always failed CheckSchema.
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            var newInstallation = await ReadFunctionsOfNewInstallation(store, "dbo");

            await Execute(store, store.GetMigrationScript());

            (await store.CheckSchema()).ShouldBe(s_upToDate);
            ShouldBeTheSameFunctions(await ReadFunctions(store, "dbo"), newInstallation);
        }

        [Fact]
        public async Task Check_schema_reports_a_schema_without_a_version_as_version_0()
        {
            using var fixture = await _fixturePool.Get(_output);
            var store = fixture.PostgresStreamStore;
            await Execute(store, "COMMENT ON SCHEMA dbo IS NULL");

            var result = await store.CheckSchema();

            result.ShouldBe(new CheckSchemaResult(0, PostgresStreamStore.CurrentVersion));
            result.IsMatch.ShouldBeFalse();
        }

        // PostgreSQL folds the schema name to lower case; DropAll also uses it as a string.
        [Theory]
        [InlineData("drop_all")]
        [InlineData("Drop_All_Mixed_Case")]
        public async Task Drop_all_leaves_nothing_behind(string schema)
        {
            using var fixture = await _fixturePool.Get(_output, schema);
            var store = fixture.PostgresStreamStore;

            // An overload with other parameters, as an upgrade from an older version can leave behind.
            await Execute(store, $"CREATE FUNCTION {schema}.scavenge(_unused INT) RETURNS INT AS 'SELECT 1' LANGUAGE sql");

            var before = await ReadSchemaObjects(store, schema);
            before.ShouldContain("table messages");
            before.ShouldContain("sequence messages_seq");
            before.ShouldContain("type new_stream_message");
            before.Count(o => o == "function scavenge").ShouldBe(2);

            await store.DropAll();

            (await ReadSchemaObjects(store, schema)).ShouldBeEmpty();

            // With nothing left to drop it still succeeds.
            await store.DropAll();
        }

        [Fact]
        public async Task Drop_all_does_not_need_the_schema_to_exist()
        {
            using var fixture = await _fixturePool.Get(_output);
            using var store = new PostgresStreamStore(
                new PostgresStreamStoreSettings(fixture.ConnectionString) { Schema = "schema_that_does_not_exist" });

            await store.DropAll();
        }

        private static string LegacySchema(string package, string schema)
        {
            var name = $"LegacySchemas.{package}.sql";
            using var stream = typeof(PostgresSchemaTests).Assembly.GetManifestResourceStream(name)
                               ?? throw new InvalidOperationException($"Embedded resource {name} not found.");
            using var reader = new StreamReader(stream);

            return reader.ReadToEnd().Replace("__schema__", schema);
        }

        private static async Task Execute(PostgresStreamStore store, string sql)
        {
            await using var connection = await store.OpenConnection(CancellationToken.None);

            await using(var transaction = await connection.BeginTransactionAsync())
            await using(var command = new NpgsqlCommand(sql, connection, transaction))
            {
                await command.ExecuteNonQueryAsync();
                await transaction.CommitAsync();
            }

            // The script may have replaced the new_stream_message type, which Npgsql caches.
            await connection.ReloadTypesAsync();
        }

        /// <summary>
        ///     The functions of a database that has only ever seen the current version. The fixture's database
        ///     is not one: it is reused, and an earlier test may have upgraded it from an older version.
        /// </summary>
        private static async Task<Dictionary<string, string>> ReadFunctionsOfNewInstallation(
            PostgresStreamStore store,
            string schema)
        {
            await store.DropAll();
            await store.CreateSchemaIfNotExists();

            return await ReadFunctions(store, schema);
        }

        /// <summary>Every function in the schema, by signature, with its body.</summary>
        private static async Task<Dictionary<string, string>> ReadFunctions(PostgresStreamStore store, string schema)
        {
            const string sql = @"
SELECT p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ') RETURNS ' || pg_get_function_result(p.oid),
       p.prosrc
FROM pg_proc p
     JOIN pg_namespace n ON n.oid = p.pronamespace
WHERE n.nspname = @schema";

            var functions = new Dictionary<string, string>();

            await using var connection = await store.OpenConnection(CancellationToken.None);
            await using var command = new NpgsqlCommand(sql, connection);
            command.Parameters.AddWithValue("schema", schema.ToLowerInvariant());
            await using var reader = await command.ExecuteReaderAsync();
            while(await reader.ReadAsync())
            {
                functions.Add(reader.GetString(0), reader.GetString(1));
            }

            functions.ShouldNotBeEmpty();

            return functions;
        }

        private static void ShouldBeTheSameFunctions(Dictionary<string, string> actual, Dictionary<string, string> expected)
        {
            actual.Keys.OrderBy(k => k).ShouldBe(expected.Keys.OrderBy(k => k));

            foreach(var function in expected)
            {
                actual[function.Key].ShouldBe(function.Value, function.Key);
            }
        }

        /// <summary>Everything in the schema that <c>CreateSchemaIfNotExists</c> could have created.</summary>
        private static async Task<List<string>> ReadSchemaObjects(PostgresStreamStore store, string schema)
        {
            const string sql = @"
SELECT 'function ' || routine_name FROM information_schema.routines WHERE routine_schema = @schema
UNION ALL
SELECT 'table ' || table_name FROM information_schema.tables WHERE table_schema = @schema
UNION ALL
SELECT 'sequence ' || sequence_name FROM information_schema.sequences WHERE sequence_schema = @schema
UNION ALL
SELECT 'type ' || user_defined_type_name FROM information_schema.user_defined_types WHERE user_defined_type_schema = @schema
ORDER BY 1";

            var objects = new List<string>();

            await using var connection = await store.OpenConnection(CancellationToken.None);
            await using var command = new NpgsqlCommand(sql, connection);
            command.Parameters.AddWithValue("schema", schema.ToLowerInvariant());
            await using var reader = await command.ExecuteReaderAsync();
            while(await reader.ReadAsync())
            {
                objects.Add(reader.GetString(0));
            }

            return objects;
        }

        private static Guid Id(int i) => Guid.Parse($"00000000-0000-0000-0000-{i:D12}");

        private static NewStreamMessage[] Messages(params int[] ids)
            => ids.Select(i => new NewStreamMessage(Id(i), "type", "{\"n\":" + i + "}")).ToArray();
    }
}
