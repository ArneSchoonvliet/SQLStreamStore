namespace LoadTests
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using SqlStreamStore;

    public abstract class LoadTest
    {
        public abstract Task Run(CancellationToken cancellationToken);

        protected async Task<(IStreamStore, Action)> GetStore(CancellationToken cancellationToken, string schema = "public")
        {
            IStreamStore? streamStore = null;
            IDisposable? disposable = null;

            Output.WriteLine(ConsoleColor.Yellow, "Store type:");
            await new Menu()
                .Add("Postgres (Docker)",
                    async ct =>
                    {
                        var fixture = new PostgresStreamStoreDb(schema);
                        
                        var newGapHandlingEnabled = Input.ReadEnum<YesNo>("Use new gap handling: ") == YesNo.Yes;
                        
                        streamStore = await fixture.GetPostgresStreamStore(newGapHandlingEnabled ? new GapHandlingSettings(5000, 20000) : null);
                        Console.WriteLine(fixture.ConnectionString);
                        disposable = fixture;
                    })
                .Add("Postgres (Server)",
                    async ct =>
                    {
                        Console.Write("Enter the connection string: ");
                        var connectionString = Console.ReadLine()
                            ?? throw new InvalidOperationException("No connection string was entered.");
                        var postgresStreamStoreDb = new PostgresStreamStoreDb(schema, connectionString);
                        Console.WriteLine(postgresStreamStoreDb.ConnectionString);
                        
                        var newGapHandlingEnabled = Input.ReadEnum<YesNo>("Use new gap handling: ") == YesNo.Yes;
                        
                        streamStore = await postgresStreamStoreDb.GetPostgresStreamStore(newGapHandlingEnabled ? new GapHandlingSettings(5000, 20000) : null);
                        disposable = postgresStreamStoreDb;
                    })
                .Display(cancellationToken);

            var store = streamStore ?? throw new InvalidOperationException("No store type was selected.");

            return (
                store,
                () =>
                {
                    store.Dispose();
                    disposable?.Dispose();
                });
        }
        
        internal enum YesNo
        {
            Yes,
            No
        }
    }
}