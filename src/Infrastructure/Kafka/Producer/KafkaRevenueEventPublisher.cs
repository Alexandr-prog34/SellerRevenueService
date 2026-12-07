using System.Globalization;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using SellerRevenueService.Application.Abstractions.Services;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Domain;
using SellerRevenueService.Infrastructure.Kafka.Configuration;
using SellerRevenueService.Infrastructure.Kafka.Serialization;

namespace SellerRevenueService.Infrastructure.Kafka.Producer;

public sealed class KafkaRevenueEventPublisher(
    IProducer<string, byte[]> producer,
    IOptions<KafkaOptions> options,
    ILogger<KafkaRevenueEventPublisher> logger) : IRevenueEventPublisher
{
    public async Task PublishAsync(RevenueEvent revenueEvent, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var message = new Message<string, byte[]>
        {
            Key = revenueEvent.SellerId.ToString(CultureInfo.InvariantCulture),
            Value = RevenueEventSerializer.Serialize(revenueEvent),
        };

        DeliveryResult<string, byte[]> delivery;
        try
        {
            delivery = await producer.ProduceAsync(options.Value.Topic, message, cancellationToken);
        }
        catch (KafkaException exception)
        {
            logger.LogWarning(exception, "Kafka publication failed for event {EventId}", revenueEvent.EventId);
            throw new RevenueEventPublicationException(exception);
        }

        if (delivery.Status != PersistenceStatus.Persisted)
        {
            logger.LogWarning("Kafka publication of event {EventId} returned status {Status}",
                revenueEvent.EventId, delivery.Status);
            throw new RevenueEventPublicationException();
        }

        logger.LogInformation("Published event {EventId} for seller {SellerId} at {TopicPartitionOffset}",
            revenueEvent.EventId, revenueEvent.SellerId, delivery.TopicPartitionOffset);
    }
}
