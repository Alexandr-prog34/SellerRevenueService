using System.Globalization;
using System.Text.Json;
using SellerRevenueService.Domain;

namespace SellerRevenueService.Infrastructure.Kafka.Serialization;

internal static class RevenueEventSerializer
{
    public static byte[] Serialize(RevenueEvent revenueEvent) => JsonSerializer.SerializeToUtf8Bytes(new
    {
        revenueEvent.EventId,
        EventType = revenueEvent.EventType.ToString(),
        revenueEvent.SellerId,
        revenueEvent.OrderId,
        revenueEvent.AmountMinor,
        revenueEvent.Currency,
        OccurredAt = revenueEvent.OccurredAt.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
    }, JsonSerializerOptions.Web);
}
