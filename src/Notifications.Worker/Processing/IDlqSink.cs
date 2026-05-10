namespace Notifications.Worker.Processing;

internal interface IDlqSink
{
    Task PublishAsync(Guid id, string payload, CancellationToken ct);
}
