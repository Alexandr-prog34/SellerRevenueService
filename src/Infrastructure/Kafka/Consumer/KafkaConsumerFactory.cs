using Confluent.Kafka;
using SellerRevenueService.Infrastructure.Kafka.Configuration;

namespace SellerRevenueService.Infrastructure.Kafka.Consumer;

public sealed class KafkaConsumerFactory : IKafkaConsumerFactory
{
    public IConsumer<string, byte[]> Create(KafkaOptions options, Action assignmentChanged)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers,
            GroupId = options.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AllowAutoCreateTopics = false,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.Range,
            MaxPollIntervalMs = options.MaxPollIntervalMs,
            SocketTimeoutMs = 10_000,
        };

        return new ConsumerBuilder<string, byte[]>(config)
            .SetPartitionsAssignedHandler((_, _) => assignmentChanged())
            .SetPartitionsRevokedHandler((_, _) => assignmentChanged())
            .SetPartitionsLostHandler((_, _) => assignmentChanged())
            .Build();
    }
}
