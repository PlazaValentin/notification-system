using Microsoft.EntityFrameworkCore;
using Notifications.Infra.Persistence;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;

namespace Notifications.IntegrationTests;

/// <summary>
/// Starts Postgres + Kafka containers once per test class and runs EF migrations.
/// Shared via IClassFixture so containers are not restarted between tests.
/// </summary>
public sealed class ContainerFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:16-alpine")
        .WithImage("postgres:16-alpine")
        .WithDatabase("notifications")
        .WithUsername("postgres")
        .WithPassword("postgres")
        .Build();

    private readonly KafkaContainer _kafka = new KafkaBuilder("confluentinc/cp-kafka:7.6.1").Build();

    public string PostgresConnectionString { get; private set; } = default!;
    public string KafkaBootstrapServers { get; private set; } = default!;

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _kafka.StartAsync());

        PostgresConnectionString = _postgres.GetConnectionString();
        KafkaBootstrapServers = _kafka.GetBootstrapAddress();

        var opts = new DbContextOptionsBuilder<NotificationDbContext>()
            .UseNpgsql(PostgresConnectionString)
            .Options;

        await using var db = new NotificationDbContext(opts);
        await db.Database.MigrateAsync();
    }

    public async Task DisposeAsync()
    {
        await _postgres.DisposeAsync();
        await _kafka.DisposeAsync();
    }
}
