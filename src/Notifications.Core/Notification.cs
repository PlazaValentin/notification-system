namespace Notifications.Core;

public enum NotificationType { Email, Sms, Push }

public enum NotificationStatus { Pending, Sending, Sent, Failed, Dlq }

public sealed class Notification
{
    public Guid Id { get; init; }
    public string UserId { get; init; } = string.Empty;
    public NotificationType Type { get; init; }
    public string Message { get; init; } = string.Empty;
    public NotificationStatus Status { get; set; }
    public int Attempt { get; set; }
    public string? LastError { get; set; }
    public DateTimeOffset CreatedAt { get; init; }
    public DateTimeOffset UpdatedAt { get; set; }
}
