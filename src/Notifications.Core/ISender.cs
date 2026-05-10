namespace Notifications.Core;

public interface ISender
{
    Task SendAsync(Notification notification, CancellationToken ct = default);
}
