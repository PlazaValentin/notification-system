using FluentAssertions;
using Notifications.Core;

namespace Notifications.Core.Tests;

public class RetryPolicyTests
{
    [Theory]
    [InlineData(1, 1000)]
    [InlineData(2, 2000)]
    [InlineData(3, 4000)]
    public void DelayFor_ReturnsExponentialBackoff(int attempt, int expectedMs)
    {
        var policy = new RetryPolicy(maxAttempts: 3, baseDelayMs: 1000);

        policy.DelayFor(attempt).Should().Be(TimeSpan.FromMilliseconds(expectedMs));
    }

    [Fact]
    public async Task ExecuteAsync_SucceedsOnFirstAttempt_InvokesActionOnce()
    {
        var calls = 0;
        var policy = new RetryPolicy(maxAttempts: 3, baseDelayMs: 0);

        await policy.ExecuteAsync(_ => { calls++; return Task.CompletedTask; });

        calls.Should().Be(1);
    }

    [Fact]
    public async Task ExecuteAsync_SucceedsOnSecondAttempt_InvokesActionTwice()
    {
        var calls = 0;
        var policy = new RetryPolicy(maxAttempts: 3, baseDelayMs: 0);

        await policy.ExecuteAsync(_ =>
        {
            calls++;
            if (calls < 2) throw new InvalidOperationException("transient");
            return Task.CompletedTask;
        });

        calls.Should().Be(2);
    }

    [Fact]
    public async Task ExecuteAsync_ThrowsAfterMaxAttempts_WithLastException()
    {
        var calls = 0;
        var policy = new RetryPolicy(maxAttempts: 3, baseDelayMs: 0);

        var act = () => policy.ExecuteAsync(_ =>
        {
            calls++;
            throw new InvalidOperationException("always fails");
        });

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("always fails");
        calls.Should().Be(3);
    }

    [Fact]
    public async Task ExecuteAsync_InvokesOnAttemptFailed_ForEveryFailedAttempt()
    {
        var failedAttempts = new List<int>();
        var policy = new RetryPolicy(maxAttempts: 3, baseDelayMs: 0);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            policy.ExecuteAsync(
                _ => throw new InvalidOperationException(),
                onAttemptFailed: (attempt, _) => failedAttempts.Add(attempt)));

        failedAttempts.Should().Equal(1, 2, 3);
    }

    [Fact]
    public async Task ExecuteAsync_DoesNotRetry_OnCancellation()
    {
        var calls = 0;
        var policy = new RetryPolicy(maxAttempts: 3, baseDelayMs: 0);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            policy.ExecuteAsync(ct =>
            {
                calls++;
                ct.ThrowIfCancellationRequested();
                return Task.CompletedTask;
            }, ct: cts.Token));

        calls.Should().Be(1);
    }
}
