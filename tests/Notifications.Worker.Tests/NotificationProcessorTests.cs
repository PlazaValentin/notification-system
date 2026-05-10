using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Notifications.Core;
using Notifications.Worker.Processing;

namespace Notifications.Worker.Tests;

public class NotificationProcessorTests
{
    private static readonly RetryPolicy FastRetry = new(maxAttempts: 3, baseDelayMs: 0);

    [Fact]
    public async Task ProcessAsync_WhenTryAcquireReturnsNull_DoesNotCallSender()
    {
        var repo   = new StubRepository();          // empty store → TryAcquireAsync returns null
        var sender = new TrackingSender();
        var dlq    = new CapturingDlqSink();

        var processor = BuildProcessor(repo, sender, dlq);
        await processor.ProcessAsync(Guid.NewGuid(), "{}", CancellationToken.None);

        sender.CallCount.Should().Be(0);
        dlq.Published.Should().BeFalse();
    }

    [Fact]
    public async Task ProcessAsync_WhenSenderAlwaysFails_StatusEndsInDlq()
    {
        var notification = BuildNotification();
        var repo   = new StubRepository(notification);
        var sender = new AlwaysFailingSender();
        var dlq    = new CapturingDlqSink();

        var processor = BuildProcessor(repo, sender, dlq);
        await processor.ProcessAsync(notification.Id, "{}", CancellationToken.None);

        dlq.Published.Should().BeTrue();
        repo.Get(notification.Id)!.Status.Should().Be(NotificationStatus.Dlq);
    }

    [Fact]
    public async Task ProcessAsync_WhenSenderSucceeds_StatusEndsInSent()
    {
        var notification = BuildNotification();
        var repo   = new StubRepository(notification);
        var sender = new TrackingSender();
        var dlq    = new CapturingDlqSink();

        var processor = BuildProcessor(repo, sender, dlq);
        await processor.ProcessAsync(notification.Id, "{}", CancellationToken.None);

        repo.Get(notification.Id)!.Status.Should().Be(NotificationStatus.Sent);
        dlq.Published.Should().BeFalse();
        sender.CallCount.Should().Be(1);
    }

    [Fact]
    public async Task ProcessAsync_WhenSenderFailsThenSucceeds_StatusEndsInSent()
    {
        var notification = BuildNotification();
        var repo   = new StubRepository(notification);
        var sender = new FailOnceThensSucceedSender();
        var dlq    = new CapturingDlqSink();

        var processor = BuildProcessor(repo, sender, dlq);
        await processor.ProcessAsync(notification.Id, "{}", CancellationToken.None);

        repo.Get(notification.Id)!.Status.Should().Be(NotificationStatus.Sent);
        sender.CallCount.Should().Be(2);
        dlq.Published.Should().BeFalse();
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    private static NotificationProcessor BuildProcessor(
        INotificationRepository repo,
        ISender sender,
        IDlqSink dlq) =>
        new(repo, sender, dlq, FastRetry, NullLogger<NotificationProcessor>.Instance);

    private static Notification BuildNotification() => new()
    {
        Id        = Guid.NewGuid(),
        UserId    = "u1",
        Type      = NotificationType.Email,
        Message   = "hello",
        Status    = NotificationStatus.Pending,
        CreatedAt = DateTimeOffset.UtcNow,
        UpdatedAt = DateTimeOffset.UtcNow
    };
}

// ── Stubs (no Moq) ────────────────────────────────────────────────────────

internal sealed class StubRepository(params Notification[] seed) : INotificationRepository
{
    private readonly Dictionary<Guid, Notification> _store =
        seed.ToDictionary(n => n.Id);

    public Task<Notification?> TryAcquireAsync(Guid id, CancellationToken ct = default)
    {
        if (!_store.TryGetValue(id, out var n))
            return Task.FromResult<Notification?>(null);

        if (n.Status is not (NotificationStatus.Pending or NotificationStatus.Failed))
            return Task.FromResult<Notification?>(null);

        n.Status = NotificationStatus.Sending;
        n.Attempt++;
        return Task.FromResult<Notification?>(n);
    }

    public Task SetStatusAsync(Guid id, NotificationStatus status, string? lastError, CancellationToken ct = default)
    {
        if (_store.TryGetValue(id, out var n))
        {
            n.Status    = status;
            n.LastError = lastError;
        }
        return Task.CompletedTask;
    }

    public Notification? Get(Guid id) => _store.GetValueOrDefault(id);
}

internal sealed class TrackingSender : ISender
{
    public int CallCount;

    public Task SendAsync(Notification notification, CancellationToken ct = default)
    {
        CallCount++;
        return Task.CompletedTask;
    }
}

internal sealed class AlwaysFailingSender : ISender
{
    public Task SendAsync(Notification notification, CancellationToken ct = default) =>
        throw new InvalidOperationException("Simulated permanent failure");
}

internal sealed class FailOnceThensSucceedSender : ISender
{
    public int CallCount;

    public Task SendAsync(Notification notification, CancellationToken ct = default)
    {
        CallCount++;
        if (CallCount == 1) throw new InvalidOperationException("Transient failure");
        return Task.CompletedTask;
    }
}

internal sealed class CapturingDlqSink : IDlqSink
{
    public bool Published;

    public Task PublishAsync(Guid id, string payload, CancellationToken ct)
    {
        Published = true;
        return Task.CompletedTask;
    }
}
