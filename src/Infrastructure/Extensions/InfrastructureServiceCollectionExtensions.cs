using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using SellerRevenueService.Application.Abstractions;
using SellerRevenueService.Application.Abstractions.Repositories;
using SellerRevenueService.Application.Abstractions.Services;
using SellerRevenueService.Infrastructure.Kafka.Configuration;
using SellerRevenueService.Infrastructure.Kafka.Consumer;
using SellerRevenueService.Infrastructure.Kafka.Producer;
using SellerRevenueService.Infrastructure.Migrations;
using SellerRevenueService.Infrastructure.Repositories;
using SellerRevenueService.Infrastructure.Services;

namespace SellerRevenueService.Infrastructure.Extensions;

public static class InfrastructureServiceCollectionExtensions
{
    public static IServiceCollection AddInfrastructure(this IServiceCollection services, IConfiguration configuration)
    {
        var postgres = new NpgsqlConnectionStringBuilder(
            configuration.GetConnectionString("Postgres")
            ?? throw new InvalidOperationException("ConnectionStrings:Postgres is required."))
        {
            Timeout = 10,
            CommandTimeout = 5,
            CancellationTimeout = 1000,
        }.ConnectionString;

        var redis = configuration.GetConnectionString("Redis")
            ?? throw new InvalidOperationException("ConnectionStrings:Redis is required.");

        services.AddSingleton(_ => NpgsqlDataSource.Create(postgres));
        services.AddRevenueMigrations(postgres);
        services.AddSingleton<PostgresRevenueRepository>();
        services.AddSingleton<IRevenueBatchRepository>(provider => provider.GetRequiredService<PostgresRevenueRepository>());
        services.AddSingleton<IRevenueReportRepository>(provider => provider.GetRequiredService<PostgresRevenueRepository>());
        services.AddSingleton<IRevenueCache>(_ => new RedisRevenueCache(redis));

        services.AddOptions<KafkaOptions>()
            .BindConfiguration(KafkaOptions.SectionName)
            .Validate(options => !string.IsNullOrWhiteSpace(options.BootstrapServers)
                && !string.IsNullOrWhiteSpace(options.GroupId)
                && !string.IsNullOrWhiteSpace(options.Topic)
                && options.BatchSize is >= 1 and <= 1000
                && options.BatchWaitMs is >= 1 and <= 10_000
                && options.RetryDelayMs is >= 1 and <= 60_000
                && options.MaxPollIntervalMs >= 60_000, "Invalid Kafka consumer settings.")
            .ValidateOnStart();

        services.AddSingleton(TimeProvider.System);
        services.AddSingleton<IProducer<string, byte[]>>(provider =>
        {
            var options = provider.GetRequiredService<IOptions<KafkaOptions>>().Value;
            var settings = new ProducerConfig
            {
                BootstrapServers = options.BootstrapServers,
                Acks = Acks.All,
                EnableIdempotence = true,
                AllowAutoCreateTopics = false,
                MessageTimeoutMs = 10_000,
            };

            return new ProducerBuilder<string, byte[]>(settings).Build();
        });
        services.AddSingleton<IRevenueEventPublisher, KafkaRevenueEventPublisher>();
        services.AddSingleton<IKafkaConsumerFactory, KafkaConsumerFactory>();
        services.AddHostedService<RevenueConsumer>();
        return services;
    }
}
