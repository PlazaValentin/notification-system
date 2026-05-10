using Confluent.Kafka;
using Notifications.Core;
using Notifications.Infra.Persistence;
using Notifications.Worker;
using Notifications.Worker.Processing;
using Notifications.Worker.Recovery;
using Notifications.Worker.Sending;
using Serilog;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .CreateBootstrapLogger();

try
{
    var builder = Host.CreateApplicationBuilder(args);

    builder.Services.AddSerilog((_, cfg) => cfg
        .ReadFrom.Configuration(builder.Configuration)
        .Enrich.FromLogContext());

    builder.Services.AddInfrastructure(builder.Configuration);
    builder.Services.AddScoped<ISender, MockSender>();

    builder.Services.AddSingleton<IProducer<string, string>>(_ =>
        new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = builder.Configuration["Kafka:BootstrapServers"] ?? "localhost:9092",
            Acks = Acks.Leader,
            MessageTimeoutMs = 5000
        }).Build());

    builder.Services.AddSingleton<IDlqSink, KafkaDlqSink>();
    builder.Services.AddSingleton(new RetryPolicy(maxAttempts: 3, baseDelayMs: 1000));
    builder.Services.AddScoped<NotificationProcessor>();

    builder.Services.AddHostedService<KafkaConsumerService>();
    builder.Services.AddHostedService<StuckNotificationSweeper>();

    var host = builder.Build();
    host.Run();
}
catch (Exception ex)
{
    Log.Fatal(ex, "Worker host terminated unexpectedly");
}
finally
{
    Log.CloseAndFlush();
}
