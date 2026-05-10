using Confluent.Kafka;
using Notifications.Worker.Processing;

namespace Notifications.Worker;

internal sealed class KafkaConsumerService(
    IServiceScopeFactory scopeFactory,
    IProducer<string, string> producer,
    IConfiguration config,
    ILogger<KafkaConsumerService> logger) : BackgroundService
{
    private const string SourceTopic = "notifications.created";
    private static readonly TimeSpan IoTimeout = TimeSpan.FromSeconds(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = config["Kafka:BootstrapServers"] ?? "localhost:9092",
            GroupId = config["Kafka:ConsumerGroupId"] ?? "notification-workers",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe(SourceTopic);

        logger.LogInformation("KafkaConsumerService started, subscribed to {Topic}", SourceTopic);

        while (!stoppingToken.IsCancellationRequested)
        {
            ConsumeResult<string, string>? result = null;
            try
            {
                result = consumer.Consume(stoppingToken);
                if (result is null) continue;

                if (!Guid.TryParse(result.Message.Key, out var id))
                {
                    logger.LogWarning(
                        "KafkaConsumerService: unparseable key '{Key}', skipping",
                        result.Message.Key);
                    consumer.Commit(result);
                    continue;
                }

                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                timeout.CancelAfter(IoTimeout);

                await using var scope = scopeFactory.CreateAsyncScope();
                var processor = scope.ServiceProvider.GetRequiredService<NotificationProcessor>();
                await processor.ProcessAsync(id, result.Message.Value, timeout.Token);

                consumer.Commit(result);
            }
            catch (OperationCanceledException oce) when (oce.CancellationToken == stoppingToken)
            {
                break;
            }
            catch (OperationCanceledException ex)
            {
                // Internal I/O timeout fired (linked CTS), not a shutdown signal.
                // Do NOT commit — message will be re-delivered; TryAcquireAsync guards against duplicates.
                logger.LogWarning(ex, "KafkaConsumerService: I/O timeout processing message, will be re-delivered");
            }
            catch (ConsumeException ex)
            {
                logger.LogError(ex, "KafkaConsumerService: consume error — {Reason}", ex.Error.Reason);
            }
            catch (Exception ex)
            {
                // Transient failure (e.g. Postgres unavailable, DLQ produce error).
                // Do NOT commit — message will be re-delivered; TryAcquireAsync guards against duplicates.
                logger.LogError(ex, "KafkaConsumerService: unhandled error processing message, will be re-delivered");
            }
        }

        consumer.Close();
        logger.LogInformation("KafkaConsumerService stopped");
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        try { producer.Flush(TimeSpan.FromSeconds(5)); }
        catch (ObjectDisposedException) { }
    }
}
