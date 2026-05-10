using System.Globalization;
using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using FluentAssertions;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Notifications.Api;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Notifications.Core;
using Notifications.Infra.Persistence;
using Notifications.Worker;
using Notifications.Worker.Processing;
using Notifications.Worker.Sending;

namespace Notifications.IntegrationTests;

/// <summary>
/// End-to-end tests: POST → OutboxRelay → Kafka → Worker → DB status change.
/// Containers are shared across both tests via ContainerFixture; each test
/// builds its own worker host with an isolated consumer group so they don't
/// interfere with each other.
/// </summary>
public sealed class NotificationFlowTests(ContainerFixture fixture)
    : IClassFixture<ContainerFixture>
{
    // ── Test 1: happy path ───────────────────────────────────────────────────

    [Fact]
    public async Task PostNotification_WhenSenderSucceeds_StatusEndsInSent()
    {
        await using var factory = BuildApiFactory();
        using var http          = factory.CreateClient();

        var worker = BuildWorkerHost(failureProbability: 0.0);
        await worker.StartAsync();
        await Task.Delay(TimeSpan.FromSeconds(3)); // allow Kafka consumer group join to complete
        try
        {
            var id = await PostNotificationAsync(http);

            var notification = await PollForStatusAsync(id, NotificationStatus.Sent, TimeSpan.FromSeconds(30));

            notification.Should().NotBeNull("notification should reach SENT within the timeout");
            notification!.Status.Should().Be(NotificationStatus.Sent);
            notification.Attempt.Should().Be(1);
        }
        finally
        {
            await worker.StopAsync();
            worker.Dispose();
        }
    }

    // ── Test 2: failure path ─────────────────────────────────────────────────

    [Fact]
    public async Task PostNotification_WhenSenderAlwaysFails_StatusEndsInDlq()
    {
        await using var factory = BuildApiFactory();
        using var http          = factory.CreateClient();

        // failureProbability=1.0 → every send attempt fails → DLQ after 3 retries
        var worker = BuildWorkerHost(failureProbability: 1.0);
        await worker.StartAsync();
        await Task.Delay(TimeSpan.FromSeconds(3)); // allow Kafka consumer group join to complete
        try
        {
            var id = await PostNotificationAsync(http);

            var notification = await PollForStatusAsync(id, NotificationStatus.Dlq, TimeSpan.FromSeconds(30));

            notification.Should().NotBeNull("notification should reach DLQ within the timeout");
            notification!.Status.Should().Be(NotificationStatus.Dlq);
        }
        finally
        {
            await worker.StopAsync();
            worker.Dispose();
        }
    }

    // ── Test 3: idempotency under duplicate delivery ─────────────────────────

    [Fact]
    public async Task PostNotification_WhenSameMessageDeliveredMultipleTimes_ProcessesExactlyOnce()
    {
        await using var factory = BuildApiFactory();
        using var http          = factory.CreateClient();

        var worker = BuildWorkerHost(failureProbability: 0.0);
        await worker.StartAsync();
        await Task.Delay(TimeSpan.FromSeconds(3)); // allow Kafka consumer group join to complete
        try
        {
            var id = await PostNotificationAsync(http);

            var sent = await PollForStatusAsync(id, NotificationStatus.Sent, TimeSpan.FromSeconds(30));
            sent.Should().NotBeNull("notification should reach SENT before duplicate injection");
            sent!.Attempt.Should().Be(1);

            // Inject 5 duplicate Kafka messages simulating producer retries / consumer rebalances
            using var dupeProducer = new ProducerBuilder<string, string>(new ProducerConfig
            {
                BootstrapServers = fixture.KafkaBootstrapServers,
                Acks             = Acks.Leader,
                MessageTimeoutMs = 5000
            }).Build();

            var payload = JsonSerializer.Serialize(new { id });
            for (var i = 0; i < 5; i++)
            {
                await dupeProducer.ProduceAsync(
                    "notifications.created",
                    new Message<string, string> { Key = id.ToString(), Value = payload });
            }

            dupeProducer.Flush(TimeSpan.FromSeconds(5));

            // Give the worker time to consume all duplicates
            await Task.Delay(TimeSpan.FromSeconds(3));

            var opts = new DbContextOptionsBuilder<NotificationDbContext>()
                .UseNpgsql(fixture.PostgresConnectionString)
                .UseQueryTrackingBehavior(QueryTrackingBehavior.NoTracking)
                .Options;

            await using var db = new NotificationDbContext(opts);
            var notification = await db.Notifications.SingleOrDefaultAsync(x => x.Id == id);

            notification!.Status.Should().Be(NotificationStatus.Sent);
            notification.Attempt.Should().Be(1,
                "duplicate Kafka deliveries must not re-acquire a SENT notification");
        }
        finally
        {
            await worker.StopAsync();
            worker.Dispose();
        }
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    private WebApplicationFactory<ApiMarker> BuildApiFactory() =>
        new WebApplicationFactory<ApiMarker>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Postgres", fixture.PostgresConnectionString);
            b.UseSetting("Kafka:BootstrapServers", fixture.KafkaBootstrapServers);
        });

    private IHost BuildWorkerHost(double failureProbability)
    {
        var bootstrapServers = fixture.KafkaBootstrapServers;

        var builder = Host.CreateApplicationBuilder();

        // Override configuration — unique consumer group so tests don't share offsets
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:Postgres"] = fixture.PostgresConnectionString,
            ["Kafka:BootstrapServers"]     = bootstrapServers,
            ["Kafka:ConsumerGroupId"]      = $"test-{Guid.NewGuid():N}",
            ["Sender:FailureProbability"]  = failureProbability.ToString(CultureInfo.InvariantCulture),
            ["Sender:MaxDelayMs"]          = "0"   // instant sends, no artificial latency
        });

        // Reduce log noise in test output
        builder.Logging.SetMinimumLevel(LogLevel.Warning);

        builder.Services.AddInfrastructure(builder.Configuration);
        builder.Services.AddScoped<ISender, MockSender>();

        builder.Services.AddSingleton<IProducer<string, string>>(_ =>
            new ProducerBuilder<string, string>(new ProducerConfig
            {
                BootstrapServers = bootstrapServers,
                Acks             = Acks.Leader,
                MessageTimeoutMs = 5000
            }).Build());

        builder.Services.AddSingleton<IDlqSink, KafkaDlqSink>();
        builder.Services.AddSingleton(new RetryPolicy(maxAttempts: 3, baseDelayMs: 0));
        builder.Services.AddScoped<NotificationProcessor>();
        builder.Services.AddHostedService<KafkaConsumerService>();

        return builder.Build();
    }

    private static async Task<Guid> PostNotificationAsync(HttpClient http)
    {
        var response = await http.PostAsJsonAsync("/notifications", new
        {
            userId  = "integration-test-user",
            type    = "email",
            message = "Hello from integration test"
        });

        response.IsSuccessStatusCode.Should().BeTrue(
            "POST /notifications should return 2xx, got {0}", (int)response.StatusCode);

        var body = await response.Content.ReadFromJsonAsync<JsonElement>();
        return Guid.Parse(body.GetProperty("id").GetString()!);
    }

    private async Task<Notification?> PollForStatusAsync(
        Guid id, NotificationStatus expected, TimeSpan timeout)
    {
        var opts = new DbContextOptionsBuilder<NotificationDbContext>()
            .UseNpgsql(fixture.PostgresConnectionString)
            .UseQueryTrackingBehavior(QueryTrackingBehavior.NoTracking)
            .Options;

        var deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            await Task.Delay(500);
            await using var db = new NotificationDbContext(opts);
            var n = await db.Notifications.SingleOrDefaultAsync(x => x.Id == id);
            if (n?.Status == expected)
                return n;
        }

        // Return whatever is in DB so the assertion can show the actual status
        await using var finalDb = new NotificationDbContext(opts);
        return await finalDb.Notifications.SingleOrDefaultAsync(x => x.Id == id);
    }
}
