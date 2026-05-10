using Confluent.Kafka;
using Notifications.Infra.Persistence;

namespace Notifications.Api;

internal sealed class OutboxRelay(
    IServiceScopeFactory scopeFactory,
    IProducer<string, string> producer,
    ILogger<OutboxRelay> logger) : BackgroundService
{
    private const int BatchSize = 20;
    private static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(500);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await PublishBatchAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "OutboxRelay: unhandled error in polling loop");
            }

            await Task.Delay(Interval, stoppingToken);
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        try { producer.Flush(TimeSpan.FromSeconds(5)); }
        catch (ObjectDisposedException) { }
    }

    private async Task PublishBatchAsync(CancellationToken ct)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var outboxRepo = scope.ServiceProvider.GetRequiredService<OutboxRepository>();

        var messages = await outboxRepo.GetUnpublishedAsync(BatchSize, ct);
        if (messages.Count == 0)
            return;

        logger.LogInformation("OutboxRelay: picked up {Count} pending message(s)", messages.Count);

        var published = new List<Guid>(messages.Count);

        foreach (var msg in messages)
        {
            try
            {
                await producer.ProduceAsync(
                    msg.Topic,
                    new Message<string, string> { Key = msg.AggregateId.ToString(), Value = msg.Payload },
                    ct);

                published.Add(msg.Id);
                logger.LogDebug("OutboxRelay: produced {AggregateId} → {Topic}", msg.AggregateId, msg.Topic);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "OutboxRelay: failed to produce {AggregateId}, will retry next tick", msg.AggregateId);
            }
        }

        if (published.Count > 0)
        {
            await outboxRepo.MarkPublishedAsync(published, ct);
            logger.LogInformation("OutboxRelay: marked {Count} message(s) as published", published.Count);
        }
    }
}
