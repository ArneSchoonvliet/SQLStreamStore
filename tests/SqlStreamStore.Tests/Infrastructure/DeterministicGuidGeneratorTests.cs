namespace SqlStreamStore.Infrastructure
{
    using System;
    using Shouldly;
    using SqlStreamStore.Streams;
    using Xunit;

    public class DeterministicGuidGeneratorTests
    {
        [Fact]
        public void Given_same_input_should_generate_same_Guid()
        {
            var generator = new DeterministicGuidGenerator(Guid.NewGuid());
            var guid1 = generator.Create("stream-1", ExpectedVersion.Any, "some-data");
            var guid2 = generator.Create("stream-1", ExpectedVersion.Any, "some-data");

            guid2.ShouldBe(guid1);
        }

        [Fact]
        public void Given_different_input_should_generate_different_Guid()
        {
            var generator = new DeterministicGuidGenerator(Guid.NewGuid());
            var guid1 = generator.Create("stream-1", ExpectedVersion.Any, "some-data");
            var guid2 = generator.Create("stream-1", 1, "some-data");
            guid2.ShouldNotBe(guid1);
        }

        // The ids must never change: applications derive message ids from them, and a retry after an
        // upgrade is only recognised as a repeat (and ignored) if it has the id of the first attempt.
        // These are the ids package 6.0.0 generates.
        [Theory]
        [InlineData("stream-1", ExpectedVersion.EmptyStream, "{\"name\":\"value\"}", "2016b0b8-6290-5b6c-9ac5-32595aebd951")]
        [InlineData("stream-1", 0, "{\"name\":\"value\"}", "bb2e5e19-9698-5d87-9e64-b08519523847")]
        [InlineData("stream-2", 0, "{\"name\":\"value\"}", "ff828790-e108-5375-88bd-fc89c2f7bfea")]
        [InlineData("stream-1", 0, "{\"name\":\"v\u00e4lue \u2713\"}", "8ef314c3-a66a-5831-9fc4-de27b5c12dc4")]
        [InlineData("stream-1", ExpectedVersion.Any, "", "adebabfa-f8f7-580f-9474-67ee1cf031a2")]
        public void Given_known_input_should_generate_the_Guid_it_always_generated(
            string streamId,
            int expectedVersion,
            string message,
            string expectedGuid)
        {
            // Any namespace will do. This is the one RFC 4122 defines for DNS names.
            var generator = new DeterministicGuidGenerator(Guid.Parse("6ba7b810-9dad-11d1-80b4-00c04fd430c8"));

            generator.Create(streamId, expectedVersion, message).ShouldBe(Guid.Parse(expectedGuid));
        }
    }
}