namespace SellerRevenueService.Infrastructure.Kafka.Configuration;

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    public string BootstrapServers { get; set; } = "localhost:9092";
    public string Topic { get; set; } = "seller-revenue.events.v1";
    public string GroupId { get; set; } = "seller-revenue-service-v1";
    public int BatchSize { get; set; } = 100;
    public int BatchWaitMs { get; set; } = 1000;
    public int RetryDelayMs { get; set; } = 1000;
    public int MaxPollIntervalMs { get; set; } = 120_000;
}
