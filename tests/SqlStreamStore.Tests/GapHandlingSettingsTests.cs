namespace SqlStreamStore
{
    using System;
    using Shouldly;
    using Xunit;

    public class GapHandlingSettingsTests
    {
        [Fact]
        public void Keeps_the_values_it_was_given()
        {
            var settings = new GapHandlingSettings(1, 2, 3, 4, 5, 6);

            settings.MinimumWarnTime.ShouldBe(1);
            settings.SkipTime.ShouldBe(2);
            settings.SafetyGap.ShouldBe(3u);
            settings.InitialPollingDelay.ShouldBe(4);
            settings.PollingBackoffIncrement.ShouldBe(5);
            settings.PollingBackoffIntervalCount.ShouldBe(6);
        }

        [Fact]
        public void Allows_polling_without_a_delay_or_backoff()
        {
            var settings = new GapHandlingSettings(0, 1, initialPollingDelay: 0, pollingBackoffIncrement: 0);

            settings.InitialPollingDelay.ShouldBe(0);
            settings.PollingBackoffIncrement.ShouldBe(0);
        }

        [Theory]
        [InlineData(10, 10)]
        [InlineData(11, 10)]
        public void The_warn_time_must_be_less_than_the_skip_time(long minimumWarnTime, long skipTime)
        {
            var exception = Should.Throw<ArgumentException>(() => new GapHandlingSettings(minimumWarnTime, skipTime));

            exception.ParamName.ShouldBe("minimumWarnTime");
        }

        [Fact]
        public void The_warn_time_must_not_be_negative()
        {
            Should.Throw<ArgumentOutOfRangeException>(() => new GapHandlingSettings(-1, 10))
                .ParamName.ShouldBe("minimumWarnTime");
        }

        [Fact]
        public void The_polling_delay_must_not_be_negative()
        {
            Should.Throw<ArgumentOutOfRangeException>(() => new GapHandlingSettings(1, 10, initialPollingDelay: -1))
                .ParamName.ShouldBe("initialPollingDelay");
        }

        [Fact]
        public void The_backoff_increment_must_not_be_negative()
        {
            Should.Throw<ArgumentOutOfRangeException>(() => new GapHandlingSettings(1, 10, pollingBackoffIncrement: -1))
                .ParamName.ShouldBe("pollingBackoffIncrement");
        }

        // The polling loop divides by it.
        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        public void The_backoff_interval_count_must_be_positive(int pollingBackoffIntervalCount)
        {
            Should.Throw<ArgumentOutOfRangeException>(
                    () => new GapHandlingSettings(1, 10, pollingBackoffIntervalCount: pollingBackoffIntervalCount))
                .ParamName.ShouldBe("pollingBackoffIntervalCount");
        }
    }
}
