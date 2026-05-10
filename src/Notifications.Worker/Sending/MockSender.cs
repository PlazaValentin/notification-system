using Notifications.Core;

namespace Notifications.Worker.Sending;

internal sealed class MockSender(IConfiguration config, ILogger<MockSender> logger) : ISender
{
    private readonly double _failureProbability =
        config.GetValue<double>("Sender:FailureProbability", 0.3);

    private readonly int _minDelayMs =
        config.GetValue<int>("Sender:MinDelayMs", 50);

    private readonly int _maxDelayMs =
        config.GetValue<int>("Sender:MaxDelayMs", 200);

    public async Task SendAsync(Notification notification, CancellationToken ct = default)
    {
        if (_maxDelayMs > 0)
            await Task.Delay(Random.Shared.Next(_minDelayMs, _maxDelayMs + 1), ct);

        if (Random.Shared.NextDouble() < _failureProbability)
        {
            logger.LogWarning(
                "MockSender: simulated failure for {Id} via {Type}",
                notification.Id, notification.Type);

            throw new InvalidOperationException(
                $"Simulated send failure for notification {notification.Id}");
        }

        logger.LogInformation(
            "MockSender: delivered {Id} to user {UserId} via {Type}",
            notification.Id, notification.UserId, notification.Type);
    }
}
