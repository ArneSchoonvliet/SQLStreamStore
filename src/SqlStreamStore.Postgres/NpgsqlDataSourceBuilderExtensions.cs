namespace SqlStreamStore
{
    using System;
    using Npgsql;

    public static class NpgsqlDataSourceBuilderExtensions
    {
        /// <summary>
        ///     Adds the required composite types to make PostgresStreamStore work. Call it once per data
        ///     source; it covers every store schema in the database.
        /// </summary>
        /// <param name="builder">The data source builder.</param>
        /// <returns>The same builder, for chaining.</returns>
        public static NpgsqlDataSourceBuilder AddPostgresStreamStoreTypes(this NpgsqlDataSourceBuilder builder)
        {
            if(builder == null)
                throw new ArgumentNullException(nameof(builder));
            
            // Mapped without a schema on purpose: it then matches the type in any schema. The store names
            // its own schema on every parameter (see Schema.NewStreamMessageTypeName), which is what lets
            // several stores in different schemas share one database, and even one data source.
            builder.MapComposite<PostgresNewStreamMessage>(PostgresNewStreamMessage.DataTypeName);
            return builder;
        }
    }
}