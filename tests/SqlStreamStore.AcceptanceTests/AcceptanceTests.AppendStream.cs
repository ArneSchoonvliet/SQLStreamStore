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
        [Fact, Trait("Category", "AppendStream")]
        public async Task
            When_append_stream_second_time_with_no_stream_expected_and_different_message_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(
                streamId,
                ExpectedVersion.NoStream,
                CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() => Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(2, 3, 4)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, ExpectedVersion.NoStream));
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task
            When_append_stream_second_time_with_no_stream_expected_and_same_messages_then_should_then_should_be_idempotent()
        {
            // Idempotency
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2));

            var exception = await Record.ExceptionAsync(() => Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2)));

            exception.ShouldBeNull();
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_second_time_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result()
        {
            // Idempotency
            const string streamId = "stream-1";
            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2));

            var result2 = await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2));

            result2.CurrentVersion.ShouldBe(1);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_second_time_with_no_stream_expected_and_additional_messages_then_should_throw()
        {
            // Idempotency
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2));

            var exception = await Record.ExceptionAsync(() =>
                Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, ExpectedVersion.NoStream));
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_second_time_with_no_stream_expected_and_same_inital_message_then_should_be_idempotent()
        {
            // Idempotency
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2));

            var exception = await Record.ExceptionAsync(() =>
                Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1)));

            exception.ShouldBeNull();
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_second_time_with_no_stream_expected_and_same_inital_message_then_should_have_expected_result()
        {
            // Idempotency
            const string streamId = "stream-1";
            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2));

            var result2 =
                await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1));

            result2.CurrentVersion.ShouldBe(1);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_second_time_with_no_stream_expected_and_different_inital_messages_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2));

            var exception = await Record.ExceptionAsync(() =>
                    Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(2)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, ExpectedVersion.NoStream));
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_with_wrong_expected_version_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                    Store.AppendToStream(streamId, 1, CreateNewStreamMessages(4, 5, 6)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, 1));
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_append_multiple_messages_to_stream_with_correct_expected_version()
        {
            const string streamId = "stream-1";
            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var result2 =
                await Store.AppendToStream(streamId, result1.CurrentVersion, CreateNewStreamMessages(4, 5, 6));

            result2.CurrentVersion.ShouldBe(5);
            result2.CurrentPosition.ShouldBeGreaterThan(result1.CurrentPosition);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_append_single_message_to_stream_with_correct_expected_version()
        {
            const string streamId = "stream-1";
            var result1 = await Store.AppendToStream(
                streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var result2 = await Store.AppendToStream(
                streamId, result1.CurrentVersion, CreateNewStreamMessages(4)[0]);

            result2.CurrentVersion.ShouldBe(3);
            result2.CurrentPosition.ShouldBeGreaterThan(result1.CurrentPosition);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_correct_expected_version_second_time_with_same_messages_then_should_not_throw()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(
                streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.AppendToStream(
                streamId, 2, CreateNewStreamMessages(4, 5, 6));

            var exception = await Record.ExceptionAsync(() =>
                    Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4, 5, 6)));

            exception.ShouldBeNull();
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_multiple_messages_to_stream_with_correct_expected_version_second_time_with_same_messages_then_should_have_expected_result()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            var result1 = await Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4, 5, 6));

            var result2 = await
                    Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4, 5, 6));

            result2.CurrentVersion.ShouldBe(5);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_single_message_to_stream_with_correct_expected_version_second_time_with_same_messages_then_should_have_expected_result()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            var result1 = await Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4)[0]);

            var result2 = await
                    Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4)[0]);

            result2.CurrentVersion.ShouldBe(3);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_not_throw()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(
                streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.AppendToStream(
                streamId, 2, CreateNewStreamMessages(4, 5, 6));

            var exception = await Record.ExceptionAsync(() =>
                    Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4, 5)));

            exception.ShouldBeNull();
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_multiple_messages_to_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_have_expected_result()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            var result1 = await Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4, 5, 6));

            var result2 = await
                    Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4, 5));

            result2.CurrentVersion.ShouldBe(5);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_single_message_to_stream_with_correct_expected_version_second_time_with_same_initial_messages_then_should_have_expected_result()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            var result1 = await Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4)[0]);

            var result2 = await
                    Store.AppendToStream(streamId, 1, CreateNewStreamMessages(3)[0]);

            result2.CurrentVersion.ShouldBe(3);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_correct_expected_version_second_time_with_additional_messages_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(
                streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));
            await Store.AppendToStream(
                streamId, 2, CreateNewStreamMessages(4, 5, 6));

            var exception = await Record.ExceptionAsync(() =>
                    Store.AppendToStream(streamId, 2, CreateNewStreamMessages(4, 5, 6, 7)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, 2));
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_append_multiple_messages_to_non_existing_stream_with_expected_version_any()
        {
            const string streamId = "stream-1";
            var result =
                await Store.AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            result.CurrentVersion.ShouldBe(2);

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 4);
            page.Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_append_single_message_to_non_existing_stream_with_expected_version_any()
        {
            const string streamId = "stream-1";
            var result =
                await Store.AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1)[0]);

            result.CurrentVersion.ShouldBe(0);
            result.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition);

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 2);
            page.Messages.Length.ShouldBe(1);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_create_empty_stream()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, new NewStreamMessage[0]);

            var page = await Store.ReadStreamForwards(streamId, StreamVersion.Start, 2);

            page.Messages.Length.ShouldBe(0);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_append_to_empty_stream()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, new NewStreamMessage[0]);

            var result = await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));

            result.CurrentVersion.ShouldBe(2);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_second_time_with_expected_version_empty_stream_and_same_messages_then_should_be_idempotent()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, new NewStreamMessage[0]);
            var first = await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));

            var second = await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));

            second.CurrentVersion.ShouldBe(2);
            second.CurrentPosition.ShouldBe(first.CurrentPosition);
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10)).Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_empty_stream_and_stream_has_other_messages_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(4)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, ExpectedVersion.EmptyStream));
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10)).Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_empty_stream_and_additional_messages_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3, 4)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, ExpectedVersion.EmptyStream));
            (await Store.ReadStreamHeadVersion(streamId)).ShouldBe(2);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_empty_stream_and_first_message_was_deleted_then_should_throw()
        {
            // The stream is not empty: it is at version 2 and only has a hole at version 0. Appending must
            // not fill that hole, which would move the stream back to version 0.
            const string streamId = "stream-1";
            var messages = CreateNewStreamMessages(1, 2, 3);
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, messages);
            await Store.DeleteMessage(streamId, messages[0].MessageId);

            var exception = await Record.ExceptionAsync(() =>
                Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(4)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, ExpectedVersion.EmptyStream));
            (await Store.ReadStreamHeadVersion(streamId)).ShouldBe(2);
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10)).Messages
                .Select(message => message.StreamVersion)
                .ShouldBe(new[] { 1, 2 });
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_be_idempotent_first_message()
        {
            const string streamId = "stream-1";

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_any_and_all_messages_committed_then_should_be_idempotent_subsequent_message()
        {
            const string streamId = "stream-1";

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1));

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1));

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(2));

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(2));

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Messages.Length.ShouldBe(2);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_second_time_with_expected_version_any_single_message_and_all_messages_committed_then_should_be_idempotent()
        {
            const string streamId = "stream-1";

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1));

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1));

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Messages.Length.ShouldBe(1);
        }


        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_multiple_messages_to_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_have_expected_result()
        {
            const string streamId = "stream-1";

            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            result1.CurrentVersion.ShouldBe(2);
            result1.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);

            var result2 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            result2.CurrentVersion.ShouldBe(2);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_single_message_to_stream_second_time_with_expected_version_any_and_all_messages_committed_then_should_have_expected_result()
        {
            const string streamId = "stream-1";

            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1)[0]);

            result1.CurrentVersion.ShouldBe(0);
            result1.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition);

            var result2 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1)[0]);

            result2.CurrentVersion.ShouldBe(0);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 3);
            page.Messages.Length.ShouldBe(1);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_be_idempotent()
        {
            const string streamId = "stream-1";

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2));

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_but_out_of_order_then_should_throw()
        {
            const string streamId = "stream-1";

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            Func<Task> act = () => Store.AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(2, 1));

            await act.ShouldThrowAsync<WrongExpectedVersionException>();
        }


        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_multiple_messages_to_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_have_expected_result()
        {
            const string streamId = "stream-1";

            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));
            result1.CurrentVersion.ShouldBe(2);
            result1.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);

            var result2 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2));

            result2.CurrentVersion.ShouldBe(2);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_single_message_to_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_then_should_have_expected_result()
        {
            const string streamId = "stream-1";

            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));
            result1.CurrentVersion.ShouldBe(2);
            result1.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);

            var result2 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1)[0]);

            result2.CurrentVersion.ShouldBe(2);
            result2.CurrentPosition.ShouldBe(result1.CurrentPosition);

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 4);
            page.Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_append_stream_with_expected_version_any_and_none_of_the_messages_previously_committed()
        {
            const string streamId = "stream-1";

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(4, 5, 6));

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Messages.Length.ShouldBe(6);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_append_multiple_messages_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results()
        {
            const string streamId = "stream-1";

            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));
            result1.CurrentVersion.ShouldBe(2);
            result1.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);

            var result2 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(4, 5, 6));
            result2.CurrentVersion.ShouldBe(5);
            result2.CurrentPosition.ShouldBeGreaterThanOrEqualTo(result1.CurrentPosition + 3L);

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Messages.Length.ShouldBe(6);
        }


        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_append_single_message_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results()
        {
            const string streamId = "stream-1";

            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));
            result1.CurrentVersion.ShouldBe(2);
            result1.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);

            var result2 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(4)[0]);
            result2.CurrentVersion.ShouldBe(3);
            result2.CurrentPosition.ShouldBeGreaterThanOrEqualTo(result1.CurrentPosition + 1L);

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 5);
            page.Messages.Length.ShouldBe(4);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task Can_append_message_to_stream_with_expected_version_any_and_none_of_the_messages_previously_committed_should_have_expected_results()
        {
            const string streamId = "stream-1";

            var result1 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));
            result1.CurrentVersion.ShouldBe(2);
            result1.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);

            var result2 = await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(4)[0]);
            result2.CurrentVersion.ShouldBe(3);
            result2.CurrentPosition.ShouldBeGreaterThanOrEqualTo(result1.CurrentPosition + 1L);

            var page = await Store
                .ReadStreamForwards(streamId, StreamVersion.Start, 5);
            page.Messages.Length.ShouldBe(4);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_any_and_some_of_the_messages_previously_committed_and_with_additional_messages_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                    Store.AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(2, 3, 4)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, ExpectedVersion.Any));
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_and_no_messages_then_should_have_expected_result()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var result = await Store.AppendToStream(streamId, 2, new NewStreamMessage[0]);

            result.CurrentVersion.ShouldBe(2);
            result.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_no_stream_and_no_messages_then_should_have_expected_result()
        {
            const string streamId = "stream-1";
            var result = await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, new NewStreamMessage[0]);

            result.CurrentVersion.ShouldBe(-1);
            result.CurrentPosition.ShouldBeLessThan(Fixture.MinPosition);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_expected_version_and_duplicate_message_Id_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                    Store.AppendToStream(streamId, 2, CreateNewStreamMessages(1)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, 2));
        }

        [Theory, Trait("Category", "AppendStream")]
        [InlineData(ExpectedVersion.NoStream)]
        [InlineData(ExpectedVersion.Any)]
        public async Task When_append_to_non_existent_stream_with_empty_collection_of_messages_then_should_create_empty_stream(int expectedVersion)
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(streamId, expectedVersion, new NewStreamMessage[0]);

            var page = await Store.ReadStreamForwards(streamId, StreamVersion.Start, 1);

            page.Status.ShouldBe(PageReadStatus.Success);
            page.FromStreamVersion.ShouldBe(0);
            page.LastStreamVersion.ShouldBe(-1);
            page.LastStreamPosition.ShouldBe(-1);
            page.NextStreamVersion.ShouldBe(0);
            page.IsEnd.ShouldBe(true);
        }

        [Theory, Trait("Category", "AppendStream")]
        [InlineData(ExpectedVersion.Any)]
        [InlineData(ExpectedVersion.NoStream)]
        public async Task When_append_to_many_streams_returns_expected_position(int expectedVersion)
        {
            const string streamId1 = "stream-1";
            const string streamId2 = "stream-2";

            var result1 =
                await Store.AppendToStream(streamId1, expectedVersion, CreateNewStreamMessages(1, 2, 3));

            result1.CurrentVersion.ShouldBe(2);
            result1.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);

            var result2 =
                await Store.AppendToStream(streamId2, expectedVersion, CreateNewStreamMessages(1, 2, 3));

            result2.CurrentVersion.ShouldBe(2);
            result2.CurrentPosition.ShouldBeGreaterThanOrEqualTo(result1.CurrentPosition + 2L);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_with_higher_wrong_expected_version_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store
                .AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                Store.AppendToStream(streamId, 10, CreateNewStreamMessages(4)));

            exception.ShouldBeOfType<WrongExpectedVersionException>(
                ErrorMessages.AppendFailedWrongExpectedVersion(streamId, 10));
        }
        
        [Theory, Trait("Category", "AppendStream")]
        [InlineData("stream/id")]
        [InlineData("stream%id")]
        public async Task When_append_to_stream_with_url_encodable_characters_and_expected_version_no_stream_then_should_have_expected_result(string streamId)
        {
            var result = await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1, 2, 3));

            result.CurrentVersion.ShouldBe(2);
            result.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);
        }
        
        [Theory, Trait("Category", "AppendStream")]
        [InlineData("stream/id")]
        [InlineData("stream%id")]
        public async Task When_append_to_stream_with_url_encodable_characters_and_expected_version_any_then_should_have_expected_result(string streamId)
        {
            var result = await Store.AppendToStream(streamId, ExpectedVersion.Any, CreateNewStreamMessages(1, 2, 3));

            result.CurrentVersion.ShouldBe(2);
            result.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);
        }

        [Theory, Trait("Category", "AppendStream")]
        [InlineData("stream/id")]
        [InlineData("stream%id")]
        public async Task When_append_to_stream_with_url_encodable_characters_and_expected_version_empty_stream_then_should_have_expected_result(string streamId)
        {
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, Array.Empty<NewStreamMessage>());
            var result = await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));

            result.CurrentVersion.ShouldBe(2);
            result.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);
        }
        
        [Theory, Trait("Category", "AppendStream")]
        [InlineData("stream/id")]
        [InlineData("stream%id")]
        public async Task When_append_to_stream_with_url_encodable_characters_and_expected_version_then_should_have_expected_result(string streamId)
        {
            await Store.AppendToStream(streamId, ExpectedVersion.NoStream, CreateNewStreamMessages(1));
            var result = await Store.AppendToStream(streamId, 0, CreateNewStreamMessages(2, 3));

            result.CurrentVersion.ShouldBe(2);
            result.CurrentPosition.ShouldBeGreaterThanOrEqualTo(Fixture.MinPosition + 2L);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_stream_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result()
        {
            // Idempotency
            const string streamId = "stream-1";
            
            var messages = CreateNewStreamMessages(1, 2);
            var tasks = new List<Task<AppendResult>>();
            for(var index = 0; index < 10; index++)
            {
                tasks.Add(Store.AppendToStream(streamId, ExpectedVersion.NoStream, messages));
            }
            
            var results = await Task.WhenAll(tasks);

            Assert.All(results, result => result.CurrentVersion.ShouldBe(1));
            Assert.All(results, result => result.CurrentPosition.ShouldBe(results[0].CurrentPosition));
        }
        
        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_to_different_streams_concurrently_with_no_stream_expected_and_same_messages_then_should_then_should_have_expected_result()
        {
            // Idempotency
            const string streamPrefix = "stream-";
            
            var messages = CreateNewStreamMessages(1, 2);
            var tasks = new List<Task<AppendResult>>();
            for(var index = 0; index < 10; index++)
            {
                tasks.Add(Store.AppendToStream(streamPrefix + index, ExpectedVersion.NoStream, messages));
            }
            
            var results = await Task.WhenAll(tasks);

            Assert.All(results, result => result.CurrentVersion.ShouldBe(1));
        }

        // Applications whose aggregates start at version -1 create a stream by appending with that version,
        // which is ExpectedVersion.EmptyStream, to a stream that does not exist. The tests above always
        // create the stream empty first.

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_with_expected_version_empty_stream_and_stream_does_not_exist_then_should_create_the_stream()
        {
            const string streamId = "stream-1";

            var result = await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));

            result.CurrentVersion.ShouldBe(2);
            var page = await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Status.ShouldBe(PageReadStatus.Success);
            page.Messages.Select(message => message.StreamVersion).ShouldBe(new[] { 0, 1, 2 });
            page.Messages.Select(message => message.MessageId)
                .ShouldBe(CreateNewStreamMessages(1, 2, 3).Select(message => message.MessageId));
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_second_time_with_expected_version_empty_stream_to_the_stream_it_created_and_same_messages_then_should_be_idempotent()
        {
            const string streamId = "stream-1";
            var first = await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));

            var second = await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));

            second.CurrentVersion.ShouldBe(first.CurrentVersion);
            second.CurrentPosition.ShouldBe(first.CurrentPosition);
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10)).Messages.Length.ShouldBe(3);
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_second_time_with_expected_version_empty_stream_to_the_stream_it_created_and_other_messages_then_should_throw()
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));

            var exception = await Record.ExceptionAsync(() =>
                Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(4, 5, 6)));

            exception.ShouldBeOfType<WrongExpectedVersionException>();
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10)).Messages
                .Select(message => message.MessageId)
                .ShouldBe(CreateNewStreamMessages(1, 2, 3).Select(message => message.MessageId));
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_with_the_version_of_a_stream_created_with_expected_version_empty_stream_then_should_append()
        {
            const string streamId = "stream-1";
            var created = await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));

            var result = await Store.AppendToStream(streamId, created.CurrentVersion, CreateNewStreamMessages(4, 5));

            result.CurrentVersion.ShouldBe(4);
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10)).Messages
                .Select(message => message.StreamVersion)
                .ShouldBe(new[] { 0, 1, 2, 3, 4 });
        }

        // A deleted stream is created again later, e.g. by a process that starts over. With message ids
        // derived from the content, the new messages can have the ids of the deleted ones.
        [Theory, Trait("Category", "AppendStream")]
        [InlineData(true)]
        [InlineData(false)]
        public async Task When_append_with_expected_version_empty_stream_after_the_stream_was_deleted_then_should_create_the_stream_again(
            bool sameMessageIds)
        {
            const string streamId = "stream-1";
            await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, CreateNewStreamMessages(1, 2, 3));
            await Store.DeleteStream(streamId);
            var messages = sameMessageIds ? CreateNewStreamMessages(1, 2) : CreateNewStreamMessages(4, 5);

            var result = await Store.AppendToStream(streamId, ExpectedVersion.EmptyStream, messages);

            result.CurrentVersion.ShouldBe(1);
            var page = await Store.ReadStreamForwards(streamId, StreamVersion.Start, 10);
            page.Messages.Select(message => message.StreamVersion).ShouldBe(new[] { 0, 1 });
            page.Messages.Select(message => message.MessageId).ShouldBe(messages.Select(message => message.MessageId));
        }

        [Fact, Trait("Category", "AppendStream")]
        public async Task When_append_concurrently_with_expected_version_empty_stream_to_a_stream_that_does_not_exist_then_only_one_should_create_it()
        {
            const string streamId = "stream-1";
            const int writers = 8;
            var start = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            var appends = Enumerable.Range(0, writers)
                .Select(writer => Task.Run(async () =>
                {
                    await start.Task;
                    return await Record.ExceptionAsync(() => Store.AppendToStream(
                        streamId,
                        ExpectedVersion.EmptyStream,
                        CreateNewStreamMessages(writer * 10 + 1, writer * 10 + 2)));
                }))
                .ToArray();
            start.SetResult(true);
            var exceptions = await Task.WhenAll(appends);

            exceptions.Count(exception => exception == null).ShouldBe(1);
            exceptions.Where(exception => exception != null)
                .ShouldAllBe(exception => exception is WrongExpectedVersionException);
            var winner = Array.IndexOf(exceptions, null);
            (await Store.ReadStreamForwards(streamId, StreamVersion.Start, 100)).Messages
                .Select(message => message.MessageId)
                .ShouldBe(CreateNewStreamMessages(winner * 10 + 1, winner * 10 + 2).Select(message => message.MessageId));
        }
    }
}
