using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Notifications.Core;
using Notifications.Infra.Persistence;

namespace Notifications.Worker.Recovery;

internal sealed class StuckNotificationSweeper(
    IServiceScopeFactory scopeFactory,
    IProducer<string, string> producer,
    ILogger<StuckNotificationSweeper> logger) : BackgroundService
{
    private static readonly TimeSpan TickInterval   = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan StuckThreshold = TimeSpan.FromMinutes(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TickInterval, stoppingToken);
                await SweepAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "StuckNotificationSweeper: tick failed, will retry next interval");
            }
        }
    }

    private async Task SweepAsync(CancellationToken ct)
    {
        var cutoff = DateTimeOffset.UtcNow - StuckThreshold;

        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<NotificationDbContext>();

        var stuck = await db.Notifications
            .Where(n => n.Status == NotificationStatus.Sending && n.UpdatedAt < cutoff)
            .AsNoTracking()
            .ToListAsync(ct);

        if (stuck.Count == 0)
            return;

        // Produce first: if this succeeds but the UPDATE below fails, TryAcquireAsync on
        // re-delivery will find the row still SENDING and return null — a safe no-op.
        // If the produce fails we throw and the row stays SENDING for the next tick.
        foreach (var n in stuck)
        {
            await producer.ProduceAsync(
                "notifications.created",
                new Message<string, string>
                {
                    Key   = n.Id.ToString(),
                    Value = JsonSerializer.Serialize(new { id = n.Id })
                },
                ct);
        }

        var ids = stuck.Select(n => n.Id).ToList();

        await db.Notifications
            .Where(n => ids.Contains(n.Id))
            .ExecuteUpdateAsync(s => s
                .SetProperty(n => n.Status,    NotificationStatus.Pending)
                .SetProperty(n => n.LastError, "re-armed by stuck-SENDING sweeper")
                .SetProperty(n => n.UpdatedAt, DateTimeOffset.UtcNow), ct);

        logger.LogWarning(
            "StuckNotificationSweeper: re-armed {Count} stuck notification(s)",
            stuck.Count);
    }
}
