using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using SellerRevenueService.Domain;
using SellerRevenueService.Presentation.Dto;

namespace SellerRevenueService.Presentation.Mapping;

internal static class RevenueEventRequestMapping
{
    public static bool TryToDomain(this RevenueEventRequestDto request,
        [NotNullWhen(true)] out RevenueEvent? revenueEvent, out string error)
    {
        revenueEvent = null;
        if (request.EventId?.Length != 36 || !Guid.TryParseExact(request.EventId, "D", out var eventId)
            || eventId == Guid.Empty)
        {
            error = "eventId must be a nonempty UUID in D format.";
            return false;
        }

        var eventType = request.EventType switch
        {
            nameof(RevenueEventType.PurchaseCompleted) => RevenueEventType.PurchaseCompleted,
            nameof(RevenueEventType.RefundCompleted) => RevenueEventType.RefundCompleted,
            _ => (RevenueEventType?)null,
        };

        if (eventType is null)
        {
            error = "eventType must be PurchaseCompleted or RefundCompleted.";
            return false;
        }

        if (request.Currency != RevenueEvent.SupportedCurrency)
        {
            error = "currency must be RUB.";
            return false;
        }

        if (!DateTimeOffset.TryParseExact(request.OccurredAt, "yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var occurredAt))
        {
            error = "occurredAt must be a valid UTC timestamp in yyyy-MM-ddTHH:mm:ssZ format.";
            return false;
        }

        revenueEvent = new RevenueEvent(eventId, eventType.Value, request.SellerId, request.OrderId,
            request.AmountMinor, request.Currency, occurredAt);
        error = string.Empty;
        return true;
    }
}
