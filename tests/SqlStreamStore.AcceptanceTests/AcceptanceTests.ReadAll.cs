namespace SqlStreamStore
{
    using System.Collections.Generic;
    using System.Linq;
    using System.Threading.Tasks;
    using Newtonsoft.Json.Linq;
    using Shouldly;
    using SqlStreamStore.Streams;
    using Xunit;

    public partial class AcceptanceTests
    {
        [Fact, Trait("Category", "ReadAll")]
        public async Task Can_read_all_forwards()
        {
            
            await Store.AppendToStream("stream-1", ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.AppendToStream("stream-2", ExpectedVersion.NoStream, CreateNewStreamMessages(4, 5, 6));
            var expectedMessages = new[]
            {
                ExpectedStreamMessage("stream-1", 1, 0, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-1", 2, 1, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-1", 3, 2, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-2", 4, 0, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-2", 5, 1, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-2", 6, 2, Fixture.GetUtcNow())
            };

            var page = await Store.ReadAllForwards(Position.Start, 4);
            List<StreamMessage> messages = new List<StreamMessage>(page.Messages);
            int count = 0;
            while(!page.IsEnd && count <20) //should not take more than 20 iterations.
            {
                page = await page.ReadNext();
                messages.AddRange(page.Messages);
                count++;
            }

            count.ShouldBeLessThan(20);
            page.Direction.ShouldBe(ReadDirection.Forward);
            page.IsEnd.ShouldBeTrue();

            for (int i = 0; i < messages.Count; i++)
            {
                var message = messages[i];
                var expectedMessage = expectedMessages[i];

                message.MessageId.ShouldBe(expectedMessage.MessageId);
                var jsonData = await message.GetJsonData();
                var expectedJsonData = await expectedMessage.GetJsonData();
                JToken.DeepEquals(
                        JObject.Parse(jsonData),
                        JObject.Parse(expectedJsonData))
                    .ShouldBeTrue();
                JToken.DeepEquals(JObject.Parse(message.JsonMetadata), JObject.Parse(expectedMessage.JsonMetadata))
                    .ShouldBeTrue();
                message.StreamId.ShouldBe(expectedMessage.StreamId);
                message.StreamVersion.ShouldBe(expectedMessage.StreamVersion);
                message.Type.ShouldBe(expectedMessage.Type);

                // We don't care about StreamMessage.Position and StreamMessage.Position
                // as they are non-deterministic
            }
        }

        /*[Fact, Trait("Category", "ReadAll")]
        public async Task Can_read_all_forwards_without_prefetch()
        {
            using (var Fixture = GetFixture())
            {
                using (var Store = await Fixture.GetStreamStore())
                {
                    await Store.AppendToStream("stream-1", ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

                    var page = await Store.ReadAllForwards(Position.Start, 4, prefetchJsonData: false);

                    foreach(var streamMessage in page.Messages)
                    {
                        streamMessage.GetJsonData().IsCompleted.ShouldBeFalse();

                        (await streamMessage.GetJsonData()).ShouldNotBeNullOrWhiteSpace();
                    }
                }
            }
        }*/

        [Fact, Trait("Category", "ReadAll")]
        public async Task When_read_without_prefetch_and_stream_is_deleted_then_GetJsonData_should_return_null()
        {
            await Store.AppendToStream("stream-1", ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var page = await Store.ReadAllForwards(Position.Start, 4, prefetchJsonData: false);

            await Store.DeleteStream("stream-1");

            foreach (var streamMessage in page.Messages)
            {
                (await streamMessage.GetJsonData()).ShouldBeNull();
            }
        }

        [Fact, Trait("Category", "ReadAll")]
        public async Task Can_read_all_backwards()
        {
            await Store.AppendToStream("stream-1", ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.AppendToStream("stream-2", ExpectedVersion.NoStream, CreateNewStreamMessages(4, 5, 6));
            var expectedMessages = new[]
            {
                ExpectedStreamMessage("stream-1", 1, 0, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-1", 2, 1, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-1", 3, 2, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-2", 4, 0, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-2", 5, 1, Fixture.GetUtcNow()),
                ExpectedStreamMessage("stream-2", 6, 2, Fixture.GetUtcNow())
            }.Reverse().ToArray();

            var page = await Store.ReadAllBackwards(Position.End, 4);
            List<StreamMessage> messages = new List<StreamMessage>(page.Messages);
            int count = 0;
            while (!page.IsEnd && count < 20) //should not take more than 20 iterations.
            {
                page = await Store.ReadAllBackwards(page.NextPosition, 10);
                messages.AddRange(page.Messages);
                count++;
            }

            count.ShouldBeLessThan(20);
            page.Direction.ShouldBe(ReadDirection.Backward);
            page.IsEnd.ShouldBeTrue();

            messages.Count.ShouldBe(expectedMessages.Length);

            for(int i = 0; i < messages.Count; i++)
            {
                var message = messages[i];
                var expectedMessage = expectedMessages[i];

                message.MessageId.ShouldBe(expectedMessage.MessageId);
                var jsonData = await message.GetJsonData();
                var expectedJsonData = await expectedMessage.GetJsonData();
                JToken.DeepEquals(
                        JObject.Parse(jsonData),
                        JObject.Parse(expectedJsonData))
                    .ShouldBeTrue();
                JToken.DeepEquals(JObject.Parse(message.JsonMetadata), JObject.Parse(expectedMessage.JsonMetadata))
                    .ShouldBeTrue();
                message.StreamId.ShouldBe(expectedMessage.StreamId);
                message.StreamVersion.ShouldBe(expectedMessage.StreamVersion);
                message.Type.ShouldBe(expectedMessage.Type);

                // We don't care about StreamMessage.Position and StreamMessage.Position
                // as they are non-deterministic
            }
        }

        /*[Fact, Trait("Category", "ReadAll")]
        public async Task Can_read_all_backwards_without_prefetch()
        {
            using (var Fixture = GetFixture())
            {
                using (var Store = await Fixture.GetStreamStore())
                {
                    await Store.AppendToStream("stream-1", ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

                    var page = await Store.ReadAllBackwards(Position.End, 4, prefetchJsonData: false);

                    foreach (var streamMessage in page.Messages)
                    {
                        streamMessage.GetJsonData().IsCompleted.ShouldBeFalse();

                        (await streamMessage.GetJsonData()).ShouldNotBeNullOrWhiteSpace();
                    }
                }
            }
        }*/

        [Theory, Trait("Category", "ReadAll")]
        [InlineData(3, 0, 3, 3, 0, 3)]  // Read entire Store
        [InlineData(3, 0, 4, 3, 0, 3)]  // Read entire Store
        [InlineData(3, 0, 2, 2, 0, 2)]
        [InlineData(3, 1, 2, 2, 1, 3)]
        [InlineData(3, 2, 1, 1, 2, 3)]
        [InlineData(3, 3, 1, 0, 3, 3)]
        public async Task When_read_all_forwards(
            int numberOfSeedMessages,
            int fromPosition,
            int maxCount,
            int expectedCount,
            int expectedFromPosition,
            int expectedNextPosition)
        {
            await Store.AppendToStream(
                "stream-1",
                ExpectedVersion.NoStream,
                CreateNewStreamMessageSequence(1, numberOfSeedMessages));

            var page = await Store.ReadAllForwards(fromPosition, maxCount);

            page.Messages.Length.ShouldBe(expectedCount);
            page.FromPosition.ShouldBe(expectedFromPosition);
            page.NextPosition.ShouldBe(expectedNextPosition);
        }

        [Theory, Trait("Category", "ReadAll")]
        [InlineData(3, -1, 1, 1, 2, 1)] // -1 is Position.End
        [InlineData(3, 2, 1, 1, 2, 1)]
        [InlineData(3, 1, 1, 1, 1, 0)]
        [InlineData(3, 0, 1, 1, 0, 0)]
        [InlineData(3, -1, 3, 3, 2, 0)] // Read entire Store
        [InlineData(3, -1, 4, 3, 2, 0)] // Read entire Store
        [InlineData(0, -1, 1, 0, 0, 0)]
        public async Task When_read_all_backwards(
            int numberOfSeedMessages,
            int fromPosition,
            int maxCount,
            int expectedCount,
            int expectedFromPosition,
            int expectedNextPosition)
        {
            if(numberOfSeedMessages > 0)
            {
                await Store.AppendToStream(
                    "stream-1",
                    ExpectedVersion.NoStream,
                    CreateNewStreamMessageSequence(1, numberOfSeedMessages));
            }

            var allMessagesPage = await Store.ReadAllBackwards(fromPosition, maxCount);

            allMessagesPage.Messages.Length.ShouldBe(expectedCount);
            allMessagesPage.FromPosition.ShouldBe(expectedFromPosition);
            allMessagesPage.NextPosition.ShouldBe(expectedNextPosition);
        }

        [Theory, Trait("Category", "ReadAll")]
        [InlineData("stream/1")]
        [InlineData("stream%1")]
        public async Task When_read_all_forwards_with_url_encodable_stream(string streamId)
        {
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1));

            var result = await Store.ReadAllForwards(Position.Start, 1);
            
            Assert.Equal(streamId, result.Messages[0].StreamId);
        }

        [Theory, Trait("Category", "ReadAll")]
        [InlineData("stream/1")]
        [InlineData("stream%1")]
        public async Task When_read_all_backwards_with_url_encodable_stream(string streamId)
        {
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1));

            var result = await Store.ReadAllBackwards(Position.End, 1);
            
            Assert.Equal(streamId, result.Messages[0].StreamId);
        }

        // How a projection is rebuilt: page after page from the position after the last message it got,
        // until a page is empty and the end. Deleted streams leave gaps in the positions.
        [Fact, Trait("Category", "ReadAll")]
        public async Task When_read_all_forwards_page_by_page_from_the_position_after_the_last_message_then_should_read_every_message_once()
        {
            await Store.AppendToStream("stream-1", ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.AppendToStream("stream-2", ExpectedVersion.NoStream, CreateNewStreamMessages(4, 5, 6));
            await Store.AppendToStream("stream-3", ExpectedVersion.NoStream, CreateNewStreamMessages(7, 8, 9));
            await Store.DeleteStream("stream-2");
            await Store.AppendToStream("stream-4", ExpectedVersion.NoStream, CreateNewStreamMessages(10, 11));
            var everything = (await Store.ReadAllForwards(Position.Start, 100)).Messages;

            var read = new List<StreamMessage>();
            var pages = 0;
            long nextPosition = Position.Start;
            while(true)
            {
                var page = await Store.ReadAllForwards(nextPosition, 2);
                (++pages).ShouldBeLessThan(20, "The paging does not end.");
                page.FromPosition.ShouldBe(nextPosition);
                if(page.Messages.Length == 0)
                {
                    // Without streams that have a max age, only the last page is empty.
                    page.IsEnd.ShouldBeTrue();
                    page.NextPosition.ShouldBe(page.FromPosition);
                    break;
                }

                read.AddRange(page.Messages);
                nextPosition = page.Messages.Last().Position + 1;
            }

            // The messages of stream-1, stream-3 and stream-4, and the one that says stream-2 was deleted.
            read.Count.ShouldBe(9);
            read.Select(message => message.Position).ShouldBe(everything.Select(message => message.Position));
            read.Select(message => message.MessageId).ShouldBe(everything.Select(message => message.MessageId));
            read.Select(message => message.Position).ShouldBeInOrder();
            read.Where(message => message.StreamId != Deleted.DeletedStreamId)
                .Select(message => message.MessageId)
                .ShouldBe(CreateNewStreamMessages(1, 2, 3, 7, 8, 9, 10, 11).Select(message => message.MessageId));
        }
    }
}
