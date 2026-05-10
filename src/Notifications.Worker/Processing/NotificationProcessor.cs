using Notifications.Core;

namespace Notifications.Worker.Processing;

internal sealed class NotificationProcessor(
    INotificationRepository repository,
    ISender sender,
    IDlqSink dlqSink,
    RetryPolicy retryPolicy,
    ILogger<NotificationProcessor> logger)
{
    public async Task ProcessAsync(Guid id, string originalPayload, CancellationToken ct)
    {
        var notification = await repository.TryAcquireAsync(id, ct);
        if (notification is null)
        {
            logger.LogDebug(
                "NotificationProcessor: {Id} not in retriable state — idempotent ack", id);
            return;
        }

        logger.LogInformation(
            "NotificationProcessor: acquired {Id} (pipeline attempt {Attempt})",
            id, notification.Attempt);

        try
        {
            await retryPolicy.ExecuteAsync(
                innerCt => sender.SendAsync(notification, innerCt),
                onAttemptFailed: (attempt, ex) => logger.LogWarning(
                    ex,
                    "NotificationProcessor: attempt {Attempt}/{Max} failed for {Id}",
                    attempt, retryPolicy.MaxAttempts, id),
                ct);

            await repository.SetStatusAsync(id, NotificationStatus.Sent, lastError: null, ct);
            logger.LogInformation("NotificationProcessor: {Id} → SENT", id);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await dlqSink.PublishAsync(id, originalPayload, ct);
            await repository.SetStatusAsync(id, NotificationStatus.Dlq, ex.Message, ct);
            logger.LogError(
                "NotificationProcessor: {Id} → DLQ after exhausting {Max} attempt(s)",
                id, retryPolicy.MaxAttempts);
        }
    }
}
