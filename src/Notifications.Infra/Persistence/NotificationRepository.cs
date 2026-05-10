using Microsoft.EntityFrameworkCore;
using Notifications.Core;

namespace Notifications.Infra.Persistence;

public sealed class NotificationRepository(NotificationDbContext db) : INotificationRepository
{
    /// <summary>
    /// Atomically transitions a notification from PENDING or FAILED → SENDING.
    /// Returns null if the row doesn't exist or is already in a non-retriable state,
    /// making duplicate Kafka deliveries a no-op by construction.
    /// </summary>
    public async Task<Notification?> TryAcquireAsync(Guid id, CancellationToken ct = default)
    {
        // UPDATE … RETURNING is non-composable SQL; EF Core cannot wrap it in LIMIT 1.
        // AsAsyncEnumerable() executes the raw SQL as-is; FirstOrDefault is then applied
        // client-side on the (at most one) returned row.
        var rows = db.Notifications
            .FromSqlInterpolated($"""
                UPDATE notifications
                SET    status     = 'SENDING',
                       attempt    = attempt + 1,
                       updated_at = now()
                WHERE  id     = {id}
                  AND  status IN ('PENDING', 'FAILED')
                RETURNING *
                """)
            .AsNoTracking()
            .AsAsyncEnumerable();

        await foreach (var notification in rows.WithCancellation(ct))
            return notification;

        return null;
    }

    public async Task SetStatusAsync(
        Guid id,
        NotificationStatus status,
        string? lastError,
        CancellationToken ct = default)
    {
        await db.Notifications
            .Where(n => n.Id == id)
            .ExecuteUpdateAsync(s => s
                .SetProperty(n => n.Status, status)
                .SetProperty(n => n.LastError, lastError)
                .SetProperty(n => n.UpdatedAt, DateTimeOffset.UtcNow), ct);
    }
}
