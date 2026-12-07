using FluentMigrator.Runner;
using Microsoft.Extensions.DependencyInjection;

namespace SellerRevenueService.Infrastructure.Migrations;

public static class RevenueMigrations
{
    public static IServiceCollection AddRevenueMigrations(this IServiceCollection services, string connectionString) =>
        services.AddFluentMigratorCore()
            .ConfigureRunner(runner => runner
                .AddPostgres()
                .WithGlobalConnectionString(connectionString)
                .ScanIn(typeof(InitialRevenueSchema).Assembly).For.Migrations());

    public static void Migrate(IServiceProvider services)
    {
        using var scope = services.CreateScope();
        scope.ServiceProvider.GetRequiredService<IMigrationRunner>().MigrateUp();
    }
}
