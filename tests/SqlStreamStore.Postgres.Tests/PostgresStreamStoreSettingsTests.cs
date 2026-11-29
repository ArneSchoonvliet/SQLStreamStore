namespace SqlStreamStore
{
    using System;
    using Shouldly;
    using Xunit;

    public class PostgresStreamStoreSettingsTests
    {
        private const string ConnectionString = "Host=localhost";

        [Theory]
        [InlineData("public")]
        [InlineData("dbo")]
        [InlineData("my_schema")]
        [InlineData("Schema1")]
        [InlineData("_private")]
        [InlineData("with$dollar")]
        public void Schema_accepts_plain_identifiers(string schema)
        {
            var settings = new PostgresStreamStoreSettings(ConnectionString) { Schema = schema };

            settings.Schema.ShouldBe(schema);
        }

        // The schema name is placed in SQL statements as is, so anything that is not a plain
        // identifier could change the meaning of those statements.
        [Theory]
        [InlineData("")]
        [InlineData(" ")]
        [InlineData("my schema")]
        [InlineData("my-schema")]
        [InlineData("my.schema")]
        [InlineData("1schema")]
        [InlineData("\"quoted\"")]
        [InlineData("public; DROP SCHEMA public CASCADE; --")]
        [InlineData("public'; SELECT 1; --")]
        [InlineData("sch\u00e9ma")]
        [InlineData("schema\n")]
        public void Schema_rejects_anything_else(string schema)
        {
            var settings = new PostgresStreamStoreSettings(ConnectionString);

            Should.Throw<ArgumentException>(() => settings.Schema = schema);
            settings.Schema.ShouldBe("public");
        }

        [Fact]
        public void Schema_rejects_null()
        {
            var settings = new PostgresStreamStoreSettings(ConnectionString);

            Should.Throw<ArgumentException>(() => settings.Schema = null);
        }

        [Fact]
        public void Schema_is_limited_to_the_length_postgres_keeps()
        {
            var settings = new PostgresStreamStoreSettings(ConnectionString);

            settings.Schema = new string('a', 63);
            Should.Throw<ArgumentException>(() => settings.Schema = new string('a', 64));
        }
    }
}
