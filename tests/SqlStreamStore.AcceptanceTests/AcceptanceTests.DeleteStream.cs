namespace SqlStreamStore
{
    using System;
    using System.Linq;
    using System.Threading.Tasks;
    using Shouldly;
    using SqlStreamStore.Streams;
    using Xunit;
    using static Streams.Deleted;

    public partial class AcceptanceTests
    {
        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_no_expected_version_and_read_then_should_get_StreamNotFound()
        {
            const string streamId = "stream";

            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.DeleteStream(streamId);

            var page =
                await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10);

            page.Status.ShouldBe(PageReadStatus.StreamNotFound);
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_expected_version_any_and_then_read_then_should_stream_deleted_message()
        {
            const string streamId = "stream";

            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.DeleteStream(streamId, 2);

            var page =
                await Store.ReadStreamBackwards(DeletedStreamId, StreamVersion.End, 1);

            page.Status.ShouldBe(PageReadStatus.Success);
            var message = page.Messages.Single();
            message.Type.ShouldBe(StreamDeletedMessageType);
            var streamDeleted = await message.GetJsonDataAs<StreamDeleted>();
            streamDeleted.StreamId.ShouldBe("stream");
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_no_expected_version_and_read_all_then_should_not_see_deleted_stream_messages()
        {
            const string streamId = "stream";

            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.DeleteStream(streamId);

            var page = await Store.ReadAllForwards(Position.Start, 10);

            page.Messages.Any(message => message.StreamId == streamId).ShouldBeFalse();
        }

        [Fact, Trait("Category", "DeleteStream")]
        public void When_delete_stream_that_does_not_exist()
        {
            const string streamId = "notexist";
            Func<Task> act = () => Store.DeleteStream(streamId);

            act.ShouldNotThrow();
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_StreamNotFound()
        {
            const string streamId = "stream";

            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.DeleteStream(streamId, 2);

            var page = await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10);

            page.Status.ShouldBe(PageReadStatus.StreamNotFound);
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_a_matching_expected_version_and_read_then_should_get_stream_deleted_message()
        {
            const string streamId = "stream";

            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.DeleteStream(streamId, 2);

            var page = await Store.ReadStreamBackwards(DeletedStreamId, StreamVersion.End, 1);

            page.Status.ShouldBe(PageReadStatus.Success);
            var message = page.Messages.Single();
            message.Type.ShouldBe(StreamDeletedMessageType);
            var streamDeleted = await message.GetJsonDataAs<StreamDeleted>();
            streamDeleted.StreamId.ShouldBe("stream");
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_a_matching_expected_version_and_read_all_then_should_not_see_deleted_stream_messages()
        {
            const string streamId = "stream";

            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.DeleteStream(streamId);

            var allMessagesPage = await Store.ReadAllForwards(Position.Start, 10);

            allMessagesPage.Messages.Any(message => message.StreamId == streamId).ShouldBeFalse();
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_that_does_not_exist_then_should_not_throw()
        {
            const string streamId = "notexist";

            var exception = await Record.ExceptionAsync(() => Store.DeleteStream(streamId));

            exception.ShouldBeNull();
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_that_does_not_exist_with_expected_version_number_then_should_throw()
        {
            const string streamId = "notexist";
            const int expectedVersion = 1;

            var exception = await Record.ExceptionAsync(() =>
                Store.DeleteStream(streamId, expectedVersion));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.DeleteStreamFailedWrongExpectedVersion(streamId, expectedVersion));
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_a_non_matching_expected_version_then_should_throw()
        {
            const string streamId = "stream";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                Store.DeleteStream(streamId, 100));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                    ErrorMessages.DeleteStreamFailedWrongExpectedVersion(streamId, 100));
        }

        [Theory, Trait("Category", "DeleteStream")]
        [InlineData("stream/id")]
        [InlineData("stream%id")]
        public async Task When_delete_stream_with_url_encodable_characters_then_should_not_throw(string streamId)
        {
            var newStreamMessages = CreateNewStreamMessages(1);
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, newStreamMessages);

            await Store.DeleteStream(streamId);
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_expected_version_no_stream_and_stream_exists_then_should_throw()
        {
            const string streamId = "stream";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                Store.DeleteStream(streamId, ExpectedVersion.NoStream));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.DeleteStreamFailedWrongExpectedVersion(streamId, ExpectedVersion.NoStream));
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10)).Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_expected_version_no_stream_and_stream_does_not_exist_then_should_not_throw()
        {
            var exception = await Record.ExceptionAsync(() =>
                Store.DeleteStream("notexist", ExpectedVersion.NoStream));

            exception.ShouldBeNull();
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_empty_stream_with_expected_version_empty_stream_then_should_delete()
        {
            const string streamId = "stream";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, Array.Empty<NewStreamMessage>());

            await Store.DeleteStream(streamId, ExpectedVersion.EmptyStream);

            (await Store.ListStreams()).StreamIds.ShouldNotContain(streamId);
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_expected_version_empty_stream_and_stream_has_messages_then_should_throw()
        {
            const string streamId = "stream";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                Store.DeleteStream(streamId, ExpectedVersion.EmptyStream));

            exception.ShouldBeOfType<WrongExpectedVersionException>();
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10)).Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_with_expected_version_empty_stream_and_stream_does_not_exist_then_should_throw()
        {
            var exception = await Record.ExceptionAsync(() =>
                Store.DeleteStream("notexist", ExpectedVersion.EmptyStream));

            exception.ShouldBeOfType<WrongExpectedVersionException>();
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_empty_stream_with_expected_version_number_then_should_throw()
        {
            const string streamId = "stream";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, Array.Empty<NewStreamMessage>());

            var exception = await Record.ExceptionAsync(() => Store.DeleteStream(streamId, 0));

            exception.ShouldBeOfType<WrongExpectedVersionException>();
            (await Store.ListStreams()).StreamIds.ShouldContain(streamId);
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_after_its_last_message_was_deleted_then_expected_version_should_be_the_head_version()
        {
            // The version of a stream does not go back when its last message is deleted, and that version is
            // what a reader or writer of the stream knows.
            const string streamId = "stream";
            var messages = CreateNewStreamMessages(1, 2, 3);
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, messages);
            await Store.DeleteMessage(streamId, messages[2].MessageId);
            var headVersion = await Store.ReadStreamHeadVersion(streamId);
            headVersion.ShouldBe(2);

            var exception = await Record.ExceptionAsync(() => Store.DeleteStream(streamId, headVersion - 1));
            exception.ShouldBeOfType<WrongExpectedVersionException>();

            await Store.DeleteStream(streamId, headVersion);

            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10)).Status.ShouldBe(PageReadStatus.StreamNotFound);
        }

        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_that_does_not_exist_then_nothing_should_be_appended()
        {
            await Store.AppendToStream("stream-1", ExpectedVersion.NoStream, CreateNewStreamMessages(1));
            var head = await Store.ReadHeadPosition();

            await Store.DeleteStream("notexist");

            (await Store.ReadHeadPosition()).ShouldBe(head);
            (await Store.ReadStreamForwards(DeletedStreamId, StreamVersion.Start, 10)).Status
                .ShouldBe(PageReadStatus.StreamNotFound);
        }

        // How applications ask whether a stream exists: by the version of the stream on a page of one message.
        [Fact, Trait("Category", "DeleteStream")]
        public async Task When_delete_stream_then_a_read_should_report_the_stream_version_of_no_stream()
        {
            const string streamId = "stream-1";
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 1, false)).LastStreamVersion.ShouldBe(-1);
            await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2));
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 1, false)).LastStreamVersion.ShouldBe(1);

            await Store.DeleteStream(streamId);

            var page = await Store.ReadStreamForwards(streamId, StreamVersion.Start, 1, false);
            page.LastStreamVersion.ShouldBe(-1);
            page.Messages.ShouldBeEmpty();
            page.IsEnd.ShouldBeTrue();
        }
    }
}
