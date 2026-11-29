# Tests

| Project | Tests | Needs |
| --- | --- | --- |
| `SqlStreamStore.Tests` | The core package, without a database. | |
| `SqlStreamStore.Postgres.Tests` | The Postgres store, on a PostgreSQL container it starts itself. | Docker |

`SqlStreamStore.AcceptanceTests` is not a project: it holds the tests every store must pass. The Postgres test
project compiles them in and runs them twice, with the store set up in two ways:

- `PostgresStreamStoreAcceptanceTests`: from a connection string, without gap handling, in schema `dbo`.
- `PostgresStreamStoreApplicationSetupAcceptanceTests`: the way applications do it, with a data source they
  built themselves, gap handling switched on, and the default schema.

## Npgsql versions

The packages are built against the lowest Npgsql they work with (see `Directory.Packages.props`), because an
application cannot use an older Npgsql than the package asks for. The tests run them with a newer one, as
applications do. To run them with another version:

```
dotnet test --project tests/SqlStreamStore.Postgres.Tests -c Release -p:TestNpgsqlVersion=10.0.3 --artifacts-path artifacts/npgsql-10.0.3
```
