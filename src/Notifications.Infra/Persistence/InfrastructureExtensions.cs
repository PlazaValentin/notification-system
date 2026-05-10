using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Notifications.Core;

namespace Notifications.Infra.Persistence;

public static class InfrastructureExtensions
{
    public static IServiceCollection AddInfrastructure(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        services.AddDbContext<NotificationDbContext>(opts =>
            opts.UseNpgsql(
                configuration.GetConnectionString("Postgres"),
                b => b.CommandTimeout(10)));

        services.AddScoped<NotificationRepository>();
        services.AddScoped<INotificationRepository>(sp => sp.GetRequiredService<NotificationRepository>());
        services.AddScoped<OutboxRepository>();

        return services;
    }
}
