namespace SqlStreamStore
{
    using System;

    /// <summary>
    ///     The result of <see cref="PostgresStreamStore.CheckSchema"/>.
    /// </summary>
    public readonly struct CheckSchemaResult : IEquatable<CheckSchemaResult>
    {
        /// <summary>
        ///     The version of the schema in the database. 0 when the schema has no version.
        /// </summary>
        public int CurrentVersion { get; }

        /// <summary>
        ///     The version this package needs: <see cref="PostgresStreamStore.CurrentVersion"/>.
        /// </summary>
        public int ExpectedVersion { get; }

        /// <summary>
        ///     Whether the schema in the database is the one this package needs.
        /// </summary>
        public bool IsMatch => CurrentVersion == ExpectedVersion;

        public CheckSchemaResult(int currentVersion, int expectedVersion)
        {
            CurrentVersion = currentVersion;
            ExpectedVersion = expectedVersion;
        }

        public bool Equals(CheckSchemaResult other) 
            => CurrentVersion == other.CurrentVersion && ExpectedVersion == other.ExpectedVersion;
        public override bool Equals(object? obj) 
            => obj is CheckSchemaResult other && Equals(other);
        public static bool operator ==(CheckSchemaResult left, CheckSchemaResult right) 
            => left.Equals(right);
        public static bool operator !=(CheckSchemaResult left, CheckSchemaResult right) 
            => !left.Equals(right);

        public override int GetHashCode() => HashCode.Combine(CurrentVersion, ExpectedVersion);

        public override string ToString() => $"Schema version {CurrentVersion}, expected {ExpectedVersion}";
    }
}