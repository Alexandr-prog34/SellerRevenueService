namespace SellerRevenueService.Domain;

public sealed record RevenueEvent(
    Guid EventId,
    RevenueEventType EventType,
    long SellerId,
    long OrderId,
    long AmountMinor,
    string Currency,
    DateTimeOffset OccurredAt)
{
    public const string SupportedCurrency = "RUB";

    public RevenueDay Day => new(SellerId, DateOnly.FromDateTime(OccurredAt.UtcDateTime));
}
