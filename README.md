# SQL Stream Store ![CI](https://github.com/ArneSchoonvliet/SQLStreamStore/actions/workflows/ci.yaml/badge.svg) [![tag](https://img.shields.io/github/v/tag/ArneSchoonvliet/SQLStreamStore.svg)](https://github.com/ArneSchoonvliet/SQLStreamStore/tags) [![license](https://img.shields.io/github/license/ArneSchoonvliet/SQLStreamStore.svg)](LICENSE) [<img src="https://img.shields.io/badge/slack-DDD--CQRS--ES%20%23sql--stream--store-yellow.svg?logo=slack">](https://t.co/MRxpx0rLH2)

A stream store library for .NET that specifically targets SQL based implementations. Primarily used to implement Event Sourced applications.

This is a fork of the archived [SQLStreamStore/SQLStreamStore](https://github.com/SQLStreamStore/SQLStreamStore). It ships the PostgreSQL implementation only and targets .NET 10.

| Package | Version |
| --- | --- |
| SqlStreamStore (core interfaces and abstractions) | ![Feedz](https://img.shields.io/feedz/v/gritti/sqlstreamstore/SqlStreamStore.svg) |
| SqlStreamStore.Postgres (PostgreSQL / AWS Aurora) | ![Feedz](https://img.shields.io/feedz/v/gritti/sqlstreamstore/SqlStreamStore.Postgres.svg) |
| SqlStreamStore.SchemaCreationScriptTool | ![Feedz](https://img.shields.io/feedz/v/gritti/sqlstreamstore/SqlStreamStore.SchemaCreationScriptTool.svg) |

The packages are published to a Feedz feed, not to nuget.org (the packages with these names on nuget.org are the upstream project's):

```
dotnet add package SqlStreamStore.Postgres --source https://f.feedz.io/gritti/sqlstreamstore/nuget/index.json
```

# Design considerations:

 - Designed to only ever support RDMBS/SQL implementations.
 - Subscriptions are eventually consistent.
 - API is influenced by (but not compatible with) [EventStore](https://eventstore.org/).
 - Async only.
 - JSON only event and metadata payloads (usually just a `string` / `varchar` / etc).
 - No support for `System.Transaction`, enforcing the concept of the stream as the consistency and transaction boundary.
   The Postgres store can however write inside a transaction you own (see below).

# Getting started (Postgres)

```csharp
var dataSource = new NpgsqlDataSourceBuilder(connectionString)
    .AddPostgresStreamStoreTypes()   // required on every data source the store writes through
    .Build();

services.AddPostgresStreamStore(_ =>
    new PostgresStreamStoreSettings(dataSource, new GapHandlingSettings(minimumWarnTime: 5_000, skipTime: 20_000))
    {
        Schema = "orders",   // defaults to "public"
    });
```

That registers one store for the application. Ask for it as `IStreamStore`, `IReadonlyStreamStore` or
`PostgresStreamStore`. It logs through the logging of your application (the `ILoggerFactory` of the container),
without you giving it one. Everything it logs has a name that starts with `SqlStreamStore.`, so a log level for
`SqlStreamStore` sets it for the whole library.

Creating the database objects is part of your deployment, not of every application start:

```csharp
await serviceProvider.GetRequiredService<PostgresStreamStore>().CreateSchemaIfNotExists();
```

Without a container, create the store yourself. It then logs nothing, unless you give it a logger factory:

```csharp
var store = new PostgresStreamStore(new PostgresStreamStoreSettings(dataSource), loggerFactory);
```

 - `Schema` must be a plain PostgreSQL identifier (letters, digits, `_`, `$`); anything else is rejected.
 - Several stores, each with its own schema, can share one database and one data source.
 - After upgrading the package, `CheckSchema()` tells you whether the database is behind. If it is, run the script
   from `GetMigrationScript()` (in a transaction). It upgrades any database created by package 4.0.1 or later.
 - Coming from package 6.0.0, the order does not matter: the new package works on the database functions of
   6.0.0, and 6.0.0 works on the new ones. [tests/changes-since-6.0.0.txt](tests/changes-since-6.0.0.txt) lists
   what behaves differently, and whether it changes with the package or with the script.
 - The package asks for Npgsql 9.0.4 or later, so that your application decides which Npgsql it uses.
 - **Logging: register the store with `AddPostgresStreamStore`.** Up to package 6.0.0 the store found Serilog,
   NLog or log4net by itself. Now it logs through Microsoft.Extensions.Logging, to the `ILoggerFactory` of the
   container it is registered in. A store that you create with `new PostgresStreamStore(settings)` and then
   register yourself does not know the container, and logs nothing: no errors of subscriptions, and no warnings
   about gaps that take long.
 - **The store logs under another name:** `SqlStreamStore.PostgresStreamStore`, where it was
   `PostgresStreamStore`. A log level that you set for `PostgresStreamStore` no longer does anything, and one
   that you set for `SqlStreamStore` now also applies to the store. Subscriptions and the notifier keep their
   names (`SqlStreamStore.Subscriptions.*`).

# Writing in your own transaction (Postgres, inbox/outbox)

`PostgresStreamStore.Enlist(transaction)` returns an `IStreamWriter` whose writes are part of a transaction that
you own, so they commit or roll back together with your other work. `IStreamWriter` is the write half of
`IStreamStore` (`AppendToStream`, `SetStreamMetadata`, `DeleteStream`, `DeleteMessage`) with the same signatures,
so only your infrastructure code has to know about the transaction:

```csharp
// Infrastructure: the only place that knows about the transaction.
public async Task ProcessNext(CancellationToken ct)
{
    await using var connection = await dataSource.OpenConnectionAsync(ct);
    await using var tx = await connection.BeginTransactionAsync(ct);

    var message = await ClaimNextInboxMessage(tx, ct);       // SELECT ... FOR UPDATE SKIP LOCKED
    try
    {
        await handler.Handle(message, store.Enlist(tx), ct);
        await MarkProcessed(tx, message.Id, ct);
    }
    catch (WrongExpectedVersionException)
    {
        await MarkFailed(tx, message.Id, ct);                // the transaction is still usable
    }

    await tx.CommitAsync(ct);
}

// Application code: a plain AppendToStream, no transaction in sight.
public Task Handle(InboxMessage message, IStreamWriter streams, CancellationToken ct)
    => streams.AppendToStream(message.StreamId, message.ExpectedVersion, message.Events, ct);
```

Notes:
 - The writer never commits, rolls back or disposes your transaction. Readers and subscribers see the writes only
   after you commit.
 - The connection must come from a data source built with `AddPostgresStreamStoreTypes()`; the simplest is to share
   the one you gave the store.
 - Every operation runs in its own savepoint, so a failed operation (for example a `WrongExpectedVersionException`)
   leaves your transaction usable. The savepoint covers that one operation: writes that succeeded earlier in the same
   transaction are still there, so roll back if you want all or nothing.
 - Deadlocks are not retried, because PostgreSQL aborts the whole transaction. Retry your unit of work.
 - With `ScavengeAsynchronously = false` max-count scavenging happens in your transaction. Otherwise it is skipped;
   call `store.ScavengeStream(streamId)` after commit for streams with a max count.
 - Keep these transactions short and configure `GapHandlingSettings`: positions are assigned on insert but become
   visible on commit, so long transactions hold back all-stream readers.

# Building

Needs the .NET SDK named in `global.json` and Docker. The Postgres tests start their own PostgreSQL container
through [Testcontainers](https://dotnet.testcontainers.org/).

```
dotnet run --project build -- test-all        # build, unit tests and Postgres tests
dotnet run --project build -- test-unit
dotnet run --project build -- test-postgres
dotnet run --project build -- test-baseline   # the same tests against the released package, see tests/README.md
dotnet run --project build -- pack            # packages end up in ./artifacts
```

To run a part of the tests (the test projects use xUnit v3 on Microsoft.Testing.Platform):

```
dotnet test --project tests/SqlStreamStore.Postgres.Tests --filter-class "SqlStreamStore.EnlistedStreamWriterTests"
```

`.\build.cmd` (Windows) and `./build.sh` (Linux) run the same targets inside a container, for when you only have
Docker. Note: this does not work via WSL.

# Help & Support

Ask questions in the `#sql-stream-store` channel in the [ddd-cqrs-es slack](https://ddd-cqrs-es.slack.com) workspace. ([Join here](https://j.mp/ddd-es-cqrs)).

# Licences

Licenced under [MIT](LICENSE).
