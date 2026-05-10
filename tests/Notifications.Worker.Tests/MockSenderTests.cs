using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Notifications.Core;
using Notifications.Worker.Sending;

namespace Notifications.Worker.Tests;

public class MockSenderTests
{
    [Theory]
    [InlineData(0.0)]
    [InlineData(0.3)]
    [InlineData(1.0)]
    public async Task SendAsync_RespectsFailureProbability_WithinFivePercent(double probability)
    {
        const int samples = 1000;
        const double tolerance = 0.05;

        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Sender:FailureProbability"] = probability.ToString(System.Globalization.CultureInfo.InvariantCulture),
                ["Sender:MaxDelayMs"]         = "0"   // no artificial latency in tests
            })
            .Build();

        var sender = new MockSender(config, NullLogger<MockSender>.Instance);
        var notification = BuildNotification();

        int failures = 0;
        for (int i = 0; i < samples; i++)
        {
            try { await sender.SendAsync(notification); }
            catch { failures++; }
        }

        double actualRate = (double)failures / samples;
        actualRate.Should().BeApproximately(probability, tolerance,
            "failure probability {0:F1} should be respected within ±{1}", probability, tolerance);
    }

    private static Notification BuildNotification() => new()
    {
        Id        = Guid.NewGuid(),
        UserId    = "u1",
        Type      = NotificationType.Email,
        Message   = "test",
        Status    = NotificationStatus.Sending,
        CreatedAt = DateTimeOffset.UtcNow,
        UpdatedAt = DateTimeOffset.UtcNow
    };
}
