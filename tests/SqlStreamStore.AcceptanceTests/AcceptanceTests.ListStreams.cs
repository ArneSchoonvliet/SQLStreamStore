namespace SqlStreamStore
{
    using System;
    using System.Collections.Generic;
    using System.Linq;
    using System.Threading.Tasks;
    using Shouldly;
    using SqlStreamStore.Streams;
    using Xunit;

    public partial class AcceptanceTests
    {
        [Theory]
        [InlineData("stream")]
        [InlineData("stream/1")]
        [InlineData("stream%1")]
        public async Task Can_list_streams(string streamIdPrefix)
        {

            for(var i = 0; i < 30; i++)
            {
                await Store.AppendToStream(
                    $"{streamIdPrefix}-{i}",
                    ExpectedVersion.NoStream,
                    Array.Empty<NewStreamMessage>());
            }

            var page = await Store.ListStreams(10);
            page.StreamIds.ShouldBe(Enumerable.Range(0, 10).Select(i => $"{streamIdPrefix}-{i}"));

            page = await page.Next();
            page.StreamIds.ShouldBe(Enumerable.Range(10, 10).Select(i => $"{streamIdPrefix}-{i}"));

            page = await page.Next();
            page.StreamIds.ShouldBe(Enumerable.Range(20, 10).Select(i => $"{streamIdPrefix}-{i}"));

            page = await page.Next();

            page.StreamIds.Length.ShouldBe(0);
        }

        [Theory]
        [InlineData("stream")]
        [InlineData("stream/1")]
        [InlineData("stream%1")]
        public async Task Can_list_streams_starting_with(string streamIdPrefix)
        {
            for(var i = 0; i < 30; i++)
            {
                await Store.AppendToStream(
                    $"{streamIdPrefix}-{i}",
                    ExpectedVersion.NoStream,
                    Array.Empty<NewStreamMessage>());

                await Store.AppendToStream(
                    $"not-stream-{i}",
                    ExpectedVersion.NoStream,
                    Array.Empty<NewStreamMessage>());
            }

            var page = await Store.ListStreams(Pattern.StartsWith(streamIdPrefix), 10);
            page.StreamIds.ShouldBe(Enumerable.Range(0, 10).Select(i => $"{streamIdPrefix}-{i}"));

            page = await page.Next();
            page.StreamIds.ShouldBe(Enumerable.Range(10, 10).Select(i => $"{streamIdPrefix}-{i}"));

            page = await page.Next();
            page.StreamIds.ShouldBe(Enumerable.Range(20, 10).Select(i => $"{streamIdPrefix}-{i}"));

            page = await page.Next();

            page.StreamIds.Length.ShouldBe(0);
        }

        [Theory]
        [InlineData("stream")]
        [InlineData("stream/1")]
        [InlineData("stream%1")]
        public async Task Can_list_streams_ending_with(string streamIdPostfix)
        {
            for(var i = 0; i < 30; i++)
            {
                await Store.AppendToStream(
                    $"{i}-{streamIdPostfix}",
                    ExpectedVersion.NoStream,
                    Array.Empty<NewStreamMessage>());

                await Store.AppendToStream(
                    $"{i}-stream-not",
                    ExpectedVersion.NoStream,
                    Array.Empty<NewStreamMessage>());
            }

            var page = await Store.ListStreams(Pattern.EndsWith(streamIdPostfix), 10);
            page.StreamIds.ShouldBe(Enumerable.Range(0, 10).Select(i => $"{i}-{streamIdPostfix}"));

            page = await page.Next();
            page.StreamIds.ShouldBe(Enumerable.Range(10, 10).Select(i => $"{i}-{streamIdPostfix}"));

            page = await page.Next();
            page.StreamIds.ShouldBe(Enumerable.Range(20, 10).Select(i => $"{i}-{streamIdPostfix}"));

            page = await page.Next();

            page.StreamIds.Length.ShouldBe(0);
        }

        [Fact]
        public async Task When_list_streams_after_deletion_empty_results_should_not_be_returned()
        {
            await Store.AppendToStream("stream-1", ExpectedVersion.Any, CreateNewStreamMessages(1));
            await Store.AppendToStream("stream-2", ExpectedVersion.Any, CreateNewStreamMessages(2));

            await Store.DeleteStream("stream-1");

            var page = await Store.ListStreams(Pattern.Anything());

            page.StreamIds.ShouldNotContain((string) default);
            page.StreamIds.ShouldNotContain("stream-1");
        }

        [Fact]
        public async Task When_list_streams_starting_with_then_percent_and_underscore_in_the_pattern_are_wildcards()
        {
            // Not an accident to tidy up: applications use it to find a stream by a later part of its id,
            // e.g. Pattern.StartsWith("order/%/ITEM"). The pattern is a LIKE pattern, in which '%' is
            // anything and '_' is any single character.
            var streamIds = new[]
            {
                "order/customer-1/item-1",
                "order/customer-2/item-1",
                "order/customer-1/item-2",
                "other/customer-1/item-1"
            };
            foreach(var streamId in streamIds)
            {
                await Store.AppendToStream(streamId, ExpectedVersion.NoStream, Array.Empty<NewStreamMessage>());
            }

            var anything = await Store.ListStreams(Pattern.StartsWith("order/%/item-1"));
            var anyCharacter = await Store.ListStreams(Pattern.StartsWith("order/customer-_/item-2"));

            anything.StreamIds.ShouldBe(new[] { "order/customer-1/item-1", "order/customer-2/item-1" });
            anyCharacter.StreamIds.ShouldBe(new[] { "order/customer-1/item-2" });
        }

        [Fact]
        public async Task When_list_streams_ending_with_then_percent_and_underscore_in_the_pattern_are_wildcards()
        {
            var streamIds = new[]
            {
                "item-1/customer-1/order",
                "item-1/customer-2/order",
                "item-2/customer-1/order",
                "item-1/customer-1/other"
            };
            foreach(var streamId in streamIds)
            {
                await Store.AppendToStream(streamId, ExpectedVersion.NoStream, Array.Empty<NewStreamMessage>());
            }

            var anything = await Store.ListStreams(Pattern.EndsWith("item-1/%/order"));
            var anyCharacter = await Store.ListStreams(Pattern.EndsWith("item-2/customer-_/order"));

            anything.StreamIds.ShouldBe(new[] { "item-1/customer-1/order", "item-1/customer-2/order" });
            anyCharacter.StreamIds.ShouldBe(new[] { "item-2/customer-1/order" });
        }

        // A backslash makes the character it belongs to literal: the one after it when matching the start...
        [Theory]
        [InlineData(@"stream\_", "stream_1")]
        [InlineData(@"stream\%", "stream%1")]
        [InlineData(@"stream\\", @"stream\1")]
        public async Task When_list_streams_starting_with_then_a_backslash_before_a_wildcard_makes_it_literal(
            string pattern,
            string expectedStreamId)
        {
            foreach(var streamId in new[] { "stream_1", "stream%1", @"stream\1", "streamX1" })
            {
                await Store.AppendToStream(streamId, ExpectedVersion.NoStream, Array.Empty<NewStreamMessage>());
            }

            var page = await Store.ListStreams(Pattern.StartsWith(pattern));

            page.StreamIds.ShouldBe(new[] { expectedStreamId });
        }

        // ...and the one before it when matching the end, because there the id and the pattern are reversed.
        [Theory]
        [InlineData(@"_\stream", "1_stream")]
        [InlineData(@"%\stream", "1%stream")]
        [InlineData(@"\\stream", @"1\stream")]
        public async Task When_list_streams_ending_with_then_a_backslash_after_a_wildcard_makes_it_literal(
            string pattern,
            string expectedStreamId)
        {
            foreach(var streamId in new[] { "1_stream", "1%stream", @"1\stream", "1Xstream" })
            {
                await Store.AppendToStream(streamId, ExpectedVersion.NoStream, Array.Empty<NewStreamMessage>());
            }

            var page = await Store.ListStreams(Pattern.EndsWith(pattern));

            page.StreamIds.ShouldBe(new[] { expectedStreamId });
        }

        // How applications list every stream of a kind: page after page until the continuation token stops changing.
        [Fact]
        public async Task When_list_streams_page_by_page_until_the_continuation_token_stops_changing_then_should_list_every_stream_once()
        {
            for(var i = 0; i < 25; i++)
            {
                await Store.AppendToStream($"stream/{i:D2}", ExpectedVersion.EmptyStream, CreateNewStreamMessages(1));
            }
            for(var i = 0; i < 5; i++)
            {
                await Store.AppendToStream($"other/{i:D2}", ExpectedVersion.EmptyStream, CreateNewStreamMessages(1));
            }

            var streamIds = new List<string>();
            var pages = 1;
            var continuationToken = string.Empty;
            var page = await Store.ListStreams(Pattern.StartsWith("stream/"), 10);
            streamIds.AddRange(page.StreamIds);
            while(continuationToken != page.ContinuationToken)
            {
                (++pages).ShouldBeLessThan(20, "The paging does not end.");
                continuationToken = page.ContinuationToken;
                page = await page.Next();
                streamIds.AddRange(page.StreamIds);
            }

            streamIds.ShouldBe(Enumerable.Range(0, 25).Select(i => $"stream/{i:D2}"), ignoreOrder: true);
        }
    }
}