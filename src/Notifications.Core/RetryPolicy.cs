namespace Notifications.Core;

/// <summary>
/// Executes an async action with exponential-backoff retry.
/// Delay before attempt N = baseDelayMs * 2^(N-1): 1s, 2s, 4s with baseDelayMs=1000.
/// No external dependencies — fully testable in isolation.
/// </summary>
public sealed class RetryPolicy(int maxAttempts, int baseDelayMs)
{
    public int MaxAttempts => maxAttempts;

    public TimeSpan DelayFor(int attempt) =>
        TimeSpan.FromMilliseconds(baseDelayMs * Math.Pow(2, attempt - 1));

    public async Task ExecuteAsync(
        Func<CancellationToken, Task> action,
        Action<int, Exception>? onAttemptFailed = null,
        CancellationToken ct = default)
    {
        Exception? lastException = null;

        for (int attempt = 1; attempt <= maxAttempts; attempt++)
        {
            try
            {
                await action(ct);
                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                lastException = ex;
                onAttemptFailed?.Invoke(attempt, ex);

                if (attempt < maxAttempts)
                    await Task.Delay(DelayFor(attempt), ct);
            }
        }

        throw lastException!;
    }
}
