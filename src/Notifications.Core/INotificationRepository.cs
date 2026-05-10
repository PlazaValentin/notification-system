namespace Notifications.Core;

public interface INotificationRepository
{
    /// <summary>
    /// Atomically transitions a notification to <see cref="NotificationStatus.Sending"/>
    /// if it is currently in <see cref="NotificationStatus.Pending"/> or
    /// <see cref="NotificationStatus.Failed"/>, and returns the updated row.
    /// Returns <c>null</c> when the row does not exist, or its status is already
    /// <c>SENDING</c>, <c>SENT</c>, or <c>DLQ</c> — in which case a duplicate Kafka
    /// delivery should be acknowledged and discarded as a no-op.
    /// This is the idempotency contract for the entire pipeline: at-least-once
    /// delivery from Kafka becomes effectively-once processing here.
    /// </summary>
    Task<Notification?> TryAcquireAsync(Guid id, CancellationToken ct = default);

    /// <summary>
    /// Unconditionally writes the terminal status (<c>SENT</c>, <c>FAILED</c>, or
    /// <c>DLQ</c>) for a notification, together with an optional error message.
    /// Always called after <see cref="TryAcquireAsync"/> succeeded for the same id.
    /// </summary>
    Task SetStatusAsync(Guid id, NotificationStatus status, string? lastError, CancellationToken ct = default);
}
