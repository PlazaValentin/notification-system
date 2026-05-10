using FluentAssertions;
using Notifications.Core;

namespace Notifications.Core.Tests;

/// <summary>
/// Verifies the state-machine contract of INotificationRepository.
/// Uses an in-memory fake that mirrors the SQL predicate
/// (WHERE status IN ('PENDING','FAILED')) so the business rule
/// is verified without a real database.
/// </summary>
public class NotificationStateMachineTests
{
    [Fact]
    public async Task TryAcquire_WhenPending_TransitionsToSendingAndIncrementsAttempt()
    {
        var n    = Build(NotificationStatus.Pending, attempt: 0);
        var repo = new FakeNotificationRepository(n);

        var result = await repo.TryAcquireAsync(n.Id);

        result.Should().NotBeNull();
        result!.Status.Should().Be(NotificationStatus.Sending);
        result.Attempt.Should().Be(1);
    }

    [Fact]
    public async Task TryAcquire_WhenFailed_IsEligibleForRetry()
    {
        var n    = Build(NotificationStatus.Failed, attempt: 1);
        var repo = new FakeNotificationRepository(n);

        var result = await repo.TryAcquireAsync(n.Id);

        result.Should().NotBeNull();
        result!.Status.Should().Be(NotificationStatus.Sending);
        result.Attempt.Should().Be(2);
    }

    [Theory]
    [InlineData(NotificationStatus.Sent)]
    [InlineData(NotificationStatus.Sending)]
    [InlineData(NotificationStatus.Dlq)]
    public async Task TryAcquire_WhenNotRetriable_ReturnsNull(NotificationStatus status)
    {
        var n    = Build(status);
        var repo = new FakeNotificationRepository(n);

        var result = await repo.TryAcquireAsync(n.Id);

        result.Should().BeNull("status {0} is not retriable", status);
    }

    [Fact]
    public async Task TryAcquire_CalledTwice_SecondCallReturnsNull()
    {
        var n    = Build(NotificationStatus.Pending);
        var repo = new FakeNotificationRepository(n);

        await repo.TryAcquireAsync(n.Id);
        var second = await repo.TryAcquireAsync(n.Id);

        second.Should().BeNull("notification is already SENDING after first acquire");
    }

    // ── helpers ─────────────────────────────────────────────────────────────

    private static Notification Build(NotificationStatus status, int attempt = 0) => new()
    {
        Id        = Guid.NewGuid(),
        UserId    = "u1",
        Type      = NotificationType.Email,
        Message   = "hello",
        Status    = status,
        Attempt   = attempt,
        CreatedAt = DateTimeOffset.UtcNow,
        UpdatedAt = DateTimeOffset.UtcNow
    };
}

// ── Fake mirrors the SQL predicate: status IN ('PENDING','FAILED') ────────
internal sealed class FakeNotificationRepository : INotificationRepository
{
    private readonly Dictionary<Guid, Notification> _store = new();

    public FakeNotificationRepository(params Notification[] seed)
    {
        foreach (var n in seed)
            _store[n.Id] = n;
    }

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
}
