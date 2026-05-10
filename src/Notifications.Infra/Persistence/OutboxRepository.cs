using Microsoft.EntityFrameworkCore;
using Notifications.Core;

namespace Notifications.Infra.Persistence;

public sealed class OutboxRepository(NotificationDbContext db)
{
    public async Task<List<OutboxMessage>> GetUnpublishedAsync(int batchSize, CancellationToken ct = default)
    {
        return await db.OutboxMessages
            .Where(m => m.PublishedAt == null)
            .OrderBy(m => m.CreatedAt)
            .Take(batchSize)
            .ToListAsync(ct);
    }

    public async Task MarkPublishedAsync(IEnumerable<Guid> ids, CancellationToken ct = default)
    {
        var now = DateTimeOffset.UtcNow;
        await db.OutboxMessages
            .Where(m => ids.Contains(m.Id))
            .ExecuteUpdateAsync(s => s.SetProperty(m => m.PublishedAt, now), ct);
    }
}
