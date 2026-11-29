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

## Did the behaviour change since the last release?

All tests pass on the current code, so they cannot tell you that you changed something applications rely on.
For that, the same tests run against the released package:

```
dotnet run --project build -- test-baseline
```

This takes about six minutes and does three runs:

1. **The released library on the database it creates.** Every test that fails here expects behaviour the
   release does not have. That is fine when the change is meant, and then it is written down, with the reason,
   in [changes-since-6.0.0.txt](changes-since-6.0.0.txt). The target fails when a test fails without being in
   that file, and when an entry of that file does not fail.
2. **The current library on the database functions of the release**, and
3. **the released library on the current database functions.** The functions are upgraded with a script,
   separately from the applications, so both combinations exist for a while in production. The target fails when
   a test passes against the release but not in one of these two runs.

So when you fix a bug, the test for it fails against the release and you add it to the file. When you want
to make sure behaviour stays as it is, write the test so that it passes against the release as well: if it
does not, either the behaviour had already changed, or the test expects more than the release ever did.

### Running a part of it by hand

```
dotnet test --project tests/SqlStreamStore.Postgres.Tests -c Release -p:Baseline=6.0.0 --artifacts-path artifacts/baseline --filter-method "*expected_version_empty_stream*"
```

- `-p:Baseline=6.0.0` compiles the tests against that package, taken from the Feedz feed, instead of the
  projects in `src`. It also defines `BASELINE`: the few tests of API that the release does not have are
  inside `#if !BASELINE`.
- `--artifacts-path` keeps this build apart from the normal one.
- The environment variable `SQLSTREAMSTORE_TEST_SCHEMA_SCRIPT` is the path of a script that creates the
  database objects (with `__schema__` for the schema name), to use instead of the script of the library under
  test. `SqlStreamStore.Postgres.Tests/LegacySchemas/package-6.0.0.sql` is the one of the release; the schema
  creation tool writes the current one when given `--schema __schema__`.

### After a release

Change `BaselineVersion` in `build/Program.cs`, add the schema of the new release to `LegacySchemas`, start an
empty `changes-since-<version>.txt`, and remove what is inside `#if BASELINE`.

## Npgsql versions

The packages are built against the lowest Npgsql they work with (see `Directory.Packages.props`), because an
application cannot use an older Npgsql than the package asks for. The tests run them with a newer one, as
applications do. To run them with another version:

```
dotnet test --project tests/SqlStreamStore.Postgres.Tests -c Release -p:TestNpgsqlVersion=10.0.3 --artifacts-path artifacts/npgsql-10.0.3
```
