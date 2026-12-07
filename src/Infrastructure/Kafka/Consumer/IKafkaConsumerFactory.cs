using Confluent.Kafka;
using SellerRevenueService.Infrastructure.Kafka.Configuration;

namespace SellerRevenueService.Infrastructure.Kafka.Consumer;

public interface IKafkaConsumerFactory
{
    IConsumer<string, byte[]> Create(KafkaOptions options, Action assignmentChanged);
}
