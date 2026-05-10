using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Notifications.Infra.Persistence;

internal sealed class NotificationDbContextFactory : IDesignTimeDbContextFactory<NotificationDbContext>
{
    public NotificationDbContext CreateDbContext(string[] args)
    {
        var options = new DbContextOptionsBuilder<NotificationDbContext>()
            .UseNpgsql(
                "Host=localhost;Port=5432;Database=notifications;Username=postgres;Password=postgres",
                b => b.MigrationsAssembly(typeof(NotificationDbContext).Assembly.GetName().Name))
            .Options;

        return new NotificationDbContext(options);
    }
}
