using System.Text.Json;
using Confluent.Kafka;
using Microsoft.AspNetCore.Http.Timeouts;
using Microsoft.EntityFrameworkCore;
using Notifications.Api;
using Notifications.Core;
using Notifications.Infra.Persistence;
using Serilog;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .CreateBootstrapLogger();

try
{
    var builder = WebApplication.CreateBuilder(args);

    builder.Host.UseSerilog((ctx, cfg) => cfg
        .ReadFrom.Configuration(ctx.Configuration)
        .Enrich.FromLogContext());

    builder.Services.AddInfrastructure(builder.Configuration);

    builder.Services.AddSingleton<IProducer<string, string>>(_ =>
        new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092",
            Acks = Acks.Leader,
            MessageTimeoutMs = 5000
        }).Build());

    builder.Services.AddHostedService<OutboxRelay>();

    builder.Services.AddRequestTimeouts(options =>
        options.DefaultPolicy = new RequestTimeoutPolicy { Timeout = TimeSpan.FromSeconds(30) });

    builder.Services.AddOpenApi();

    var app = builder.Build();

    await using (var scope = app.Services.CreateAsyncScope())
    {
        var db = scope.ServiceProvider.GetRequiredService<NotificationDbContext>();
        await db.Database.MigrateAsync();
    }

    if (app.Environment.IsDevelopment())
        app.MapOpenApi();

    app.UseRequestTimeouts();

    app.MapGet("/health", () => Results.Ok(new { status = "healthy" }));

    app.MapPost("/notifications", async (
        CreateNotificationRequest req,
        NotificationDbContext db,
        CancellationToken ct) =>
    {
        if (string.IsNullOrWhiteSpace(req.UserId) ||
            string.IsNullOrWhiteSpace(req.Message) ||
            !Enum.TryParse<NotificationType>(req.Type, ignoreCase: true, out var notifType))
        {
            return Results.BadRequest(new { error = "userId, type (email|sms|push), and message are required." });
        }

        var id  = Guid.NewGuid();
        var now = DateTimeOffset.UtcNow;

        db.Notifications.Add(new Notification
        {
            Id        = id,
            UserId    = req.UserId,
            Type      = notifType,
            Message   = req.Message,
            Status    = NotificationStatus.Pending,
            CreatedAt = now,
            UpdatedAt = now
        });

        db.OutboxMessages.Add(new OutboxMessage
        {
            Id          = Guid.NewGuid(),
            AggregateId = id,
            Topic       = "notifications.created",
            Payload     = JsonSerializer.Serialize(new { id }),
            CreatedAt   = now
        });

        await db.SaveChangesAsync(ct);

        return Results.Accepted($"/notifications/{id}", new { id });
    });

    app.Run();
}
catch (Exception ex)
{
    Log.Fatal(ex, "Host terminated unexpectedly");
}
finally
{
    Log.CloseAndFlush();
}

record CreateNotificationRequest(string? UserId, string? Type, string? Message);
