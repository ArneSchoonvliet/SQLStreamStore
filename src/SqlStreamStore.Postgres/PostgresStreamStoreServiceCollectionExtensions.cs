namespace SqlStreamStore
{
    using System;
    using Microsoft.Extensions.DependencyInjection;
    using Microsoft.Extensions.Logging;

    /// <summary>
    ///     Registers <see cref="PostgresStreamStore"/> in the dependency injection container of an application.
    /// </summary>
    public static class PostgresStreamStoreServiceCollectionExtensions
    {
        /// <summary>
        ///     Adds one <see cref="PostgresStreamStore"/> for the lifetime of the container. It can be asked
        ///     for as <see cref="PostgresStreamStore"/>, <see cref="IStreamStore"/> or
        ///     <see cref="IReadonlyStreamStore"/>.
        /// </summary>
        /// <remarks>
        ///     <para>
        ///     The store logs to the <see cref="ILoggerFactory"/> of the container, so through the logging of
        ///     the application, without being told to. Everything it logs has a name that starts with
        ///     <c>SqlStreamStore.</c>, so a log level for <c>SqlStreamStore</c> covers all of it. In a
        ///     container without logging, the store logs nothing.
        ///     </para>
        ///     <para>
        ///     The container disposes the store. A data source that you gave to the settings stays yours.
        ///     </para>
        ///     <para>
        ///     Adding a store again replaces the one added before, as registering a service again does.
        ///     </para>
        /// </remarks>
        /// <param name="services">The services of the application.</param>
        /// <param name="createSettings">
        ///     Creates the settings of the store. Called once, when the store is first asked for.
        /// </param>
        /// <returns>The same services, for chaining.</returns>
        public static IServiceCollection AddPostgresStreamStore(
            this IServiceCollection services,
            Func<IServiceProvider, PostgresStreamStoreSettings> createSettings)
        {
            ArgumentNullException.ThrowIfNull(services);
            ArgumentNullException.ThrowIfNull(createSettings);

            services.AddSingleton(provider =>
            {
                var settings = createSettings(provider)
                    ?? throw new InvalidOperationException(
                        $"The function given to {nameof(AddPostgresStreamStore)} returned no settings.");

                return new PostgresStreamStore(settings, provider.GetService<ILoggerFactory>());
            });
            services.AddSingleton<IStreamStore>(provider => provider.GetRequiredService<PostgresStreamStore>());
            services.AddSingleton<IReadonlyStreamStore>(provider => provider.GetRequiredService<PostgresStreamStore>());

            // Not as IStreamWriter. Code that asks for a writer is meant to get the one of its transaction
            // (PostgresStreamStore.Enlist); getting the store instead would write outside that transaction
            // without anyone noticing.
            return services;
        }
    }
}
