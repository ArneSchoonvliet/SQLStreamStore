using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using static SimpleExec.Command;

namespace build
{
    /// <summary>
    ///     Finds behaviour that changed since a released package, by running the tests of this repository
    ///     against that package. See tests/README.md.
    /// </summary>
    internal static class Baseline
    {
        // Read by the fixture of the Postgres tests: a script that creates the database objects, to use
        // instead of the one of the store under test.
        private const string SchemaScriptVariable = "SQLSTREAMSTORE_TEST_SCHEMA_SCRIPT";

        // The acceptance tests in the setup of an application. Used for the runs with a library and database
        // functions of different versions, because it has no tests that create or upgrade the schema themselves.
        private const string AcceptanceTests = "SqlStreamStore.PostgresStreamStoreApplicationSetupAcceptanceTests";

        private const string UnitTests = "SqlStreamStore.Tests";
        private const string PostgresTests = "SqlStreamStore.Postgres.Tests";

        /// <param name="version">The version of the released package to compare with.</param>
        /// <param name="artifactsDir">Where the build puts its output.</param>
        public static void Check(string version, string artifactsDir)
        {
            var directory = $"{artifactsDir}/baseline";
            var changesFile = $"tests/changes-since-{version}.txt";
            var current = "--configuration Release";
            var released = $"--configuration Release -p:Baseline={version} --artifacts-path {directory}";

            // The tests, compiled against the released package instead of the projects in src.
            foreach(var project in new[] { UnitTests, PostgresTests })
            {
                Run("dotnet", $"build tests/{project}/{project}.csproj {released}");
            }

            var againstRelease = Test(UnitTests, released, $"{directory}/results/released")
                .Concat(Test(PostgresTests, released, $"{directory}/results/released"))
                .ToDictionary(test => test.Key, test => test.Value);

            // The database functions are upgraded separately from the applications, so for some time a new
            // library runs on the released functions, or the released library on new functions.
            var releasedSchema = Path.GetFullPath($"tests/{PostgresTests}/LegacySchemas/package-{version}.sql");
            var currentSchema = Path.GetFullPath($"{directory}/current-schema.sql");
            Run("dotnet",
                "run --project src/SqlStreamStore.SchemaCreationScriptTool --configuration Release --no-build --" +
                $" postgres --schema __schema__ --output \"{currentSchema}\"");

            var newLibrary = Test(
                PostgresTests, current, $"{directory}/results/new-library", AcceptanceTests, releasedSchema);
            var newFunctions = Test(
                PostgresTests, released, $"{directory}/results/new-functions", AcceptanceTests, currentSchema);

            var problems = new List<string>();
            var changes = File.ReadLines(changesFile)
                .Select(line => line.Trim())
                .Where(line => line.Length > 0 && !line.StartsWith('#'))
                .ToArray();
            var failed = againstRelease.Where(test => !test.Value).Select(test => test.Key).ToArray();

            problems.AddRange(failed
                .Where(test => !changes.Any(change => Matches(change, test)))
                .Select(test => $"Fails against {version} and is not in {changesFile}: {test}"));
            problems.AddRange(changes
                .Where(change => !failed.Any(test => Matches(change, test)))
                .Select(change => $"Is in {changesFile} but does not fail against {version}: {change}"));
            problems.AddRange(FailsOnlyWithMixedVersions(newLibrary, $"the new library on the functions of {version}"));
            problems.AddRange(FailsOnlyWithMixedVersions(newFunctions, $"the library of {version} on the new functions"));

            Console.WriteLine();
            Console.WriteLine(
                $"Against {version}: {againstRelease.Count} tests, of which {againstRelease.Count - failed.Length}" +
                $" behave as they do now and {failed.Length} fail ({changes.Length} entries in {changesFile}).");
            Console.WriteLine(
                $"New library on the functions of {version}: {newLibrary.Count} tests, {newLibrary.Count(test => !test.Value)} fail.");
            Console.WriteLine(
                $"Library of {version} on the new functions: {newFunctions.Count} tests, {newFunctions.Count(test => !test.Value)} fail.");

            if(problems.Count > 0)
            {
                throw new Exception(
                    $"Behaviour changed since {version} without being written down, or the other way around:" +
                    Environment.NewLine + string.Join(Environment.NewLine, problems.Select(problem => "  " + problem)));
            }

            Console.WriteLine($"Every difference is one that {changesFile} describes.");

            IEnumerable<string> FailsOnlyWithMixedVersions(Dictionary<string, bool> results, string description)
                => results
                    .Where(test => !test.Value && againstRelease.TryGetValue(test.Key, out var passed) && passed)
                    .Select(test => $"Passes against {version}, but fails with {description}: {test.Key}");
        }

        /// <returns>Every test that ran, and whether it passed.</returns>
        private static Dictionary<string, bool> Test(
            string project,
            string buildArguments,
            string resultsDirectory,
            string testClass = null,
            string schemaScript = null)
        {
            var report = Path.Combine(resultsDirectory, $"{project}.trx");
            Directory.CreateDirectory(resultsDirectory);
            File.Delete(report);

            // Tests are expected to fail here, so the exit code says nothing: the report is what counts.
            Run("dotnet",
                $"test --project tests/{project}/{project}.csproj {buildArguments} --no-build" +
                $" --report-xunit-trx --report-xunit-trx-filename {project}.trx --results-directory {resultsDirectory}" +
                (testClass == null ? "" : $" --filter-class {testClass}"),
                configureEnvironment: environment =>
                {
                    if(schemaScript != null)
                    {
                        environment[SchemaScriptVariable] = schemaScript;
                    }
                },
                handleExitCode: _ => true);

            if(!File.Exists(report))
            {
                throw new Exception($"The tests of {project} did not run: there is no {report}.");
            }

            var results = XDocument.Load(report)
                .Descendants()
                .Where(element => element.Name.LocalName == "UnitTestResult")
                .ToDictionary(
                    element => (string) element.Attribute("testName"),
                    element => (string) element.Attribute("outcome") == "Passed");

            return results.Count > 0
                ? results
                : throw new Exception($"The tests of {project} did not run: {report} has no results.");
        }

        /// <summary>
        ///     Whether an entry of the changes file is about a test. An entry without arguments covers every
        ///     case of a theory, and <c>*</c> in it stands for anything.
        /// </summary>
        private static bool Matches(string change, string test)
        {
            var pattern = "^" + Regex.Escape(change).Replace(@"\*", ".*") + "$";
            var method = test.Split('(')[0];

            return Regex.IsMatch(method, pattern) || Regex.IsMatch(test, pattern, RegexOptions.Singleline);
        }
    }
}
