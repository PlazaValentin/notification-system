using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Notifications.Core;

namespace Notifications.Infra.Persistence;

public sealed class NotificationDbContext(DbContextOptions<NotificationDbContext> options) : DbContext(options)
{
    public DbSet<Notification> Notifications => Set<Notification>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ApplyConfiguration(new NotificationConfiguration());
        modelBuilder.ApplyConfiguration(new OutboxMessageConfiguration());
    }
}

internal sealed class NotificationConfiguration : IEntityTypeConfiguration<Notification>
{
    public void Configure(EntityTypeBuilder<Notification> builder)
    {
        builder.ToTable("notifications");
        builder.HasKey(n => n.Id);

        builder.Property(n => n.Id).HasColumnName("id").ValueGeneratedNever();
        builder.Property(n => n.UserId).HasColumnName("user_id").IsRequired();
        builder.Property(n => n.Message).HasColumnName("message").IsRequired();

        builder.Property(n => n.Type)
            .HasColumnName("type")
            .HasConversion(
                t => t.ToString().ToLowerInvariant(),
                s => Enum.Parse<NotificationType>(s, ignoreCase: true))
            .IsRequired();

        builder.Property(n => n.Status)
            .HasColumnName("status")
            .HasConversion(
                s => s.ToString().ToUpperInvariant(),
                s => Enum.Parse<NotificationStatus>(s, ignoreCase: true))
            .IsRequired();

        builder.Property(n => n.Attempt).HasColumnName("attempt").HasDefaultValue(0);
        builder.Property(n => n.LastError).HasColumnName("last_error");
        builder.Property(n => n.CreatedAt).HasColumnName("created_at");
        builder.Property(n => n.UpdatedAt).HasColumnName("updated_at");

        // Partial index — only non-terminal states need fast lookup
        builder.HasIndex(n => n.Status)
            .HasDatabaseName("ix_notifications_status")
            .HasFilter("status IN ('PENDING', 'SENDING', 'FAILED')");
    }
}

internal sealed class OutboxMessageConfiguration : IEntityTypeConfiguration<OutboxMessage>
{
    public void Configure(EntityTypeBuilder<OutboxMessage> builder)
    {
        builder.ToTable("outbox");
        builder.HasKey(m => m.Id);

        builder.Property(m => m.Id).HasColumnName("id").ValueGeneratedNever();
        builder.Property(m => m.AggregateId).HasColumnName("aggregate_id");
        builder.Property(m => m.Topic).HasColumnName("topic").IsRequired();
        builder.Property(m => m.Payload).HasColumnName("payload").HasColumnType("jsonb").IsRequired();
        builder.Property(m => m.CreatedAt).HasColumnName("created_at");
        builder.Property(m => m.PublishedAt).HasColumnName("published_at");

        // Partial index — only unpublished rows queried by the relay
        builder.HasIndex(m => m.CreatedAt)
            .HasDatabaseName("ix_outbox_unpublished")
            .HasFilter("published_at IS NULL");
    }
}
