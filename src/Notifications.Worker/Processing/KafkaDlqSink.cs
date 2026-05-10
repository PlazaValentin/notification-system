using Confluent.Kafka;

namespace Notifications.Worker.Processing;

internal sealed class KafkaDlqSink(IProducer<string, string> producer) : IDlqSink
{
    private const string DlqTopic = "notifications.dlq";

    public async Task PublishAsync(Guid id, string payload, CancellationToken ct) =>
        await producer.ProduceAsync(
            DlqTopic,
            new Message<string, string> { Key = id.ToString(), Value = payload },
            ct);
}
