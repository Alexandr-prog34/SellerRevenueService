using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;

namespace SellerRevenueService.Presentation.Dto;

public sealed class RevenueEventRequestDto
{
    [Required]
    public required string EventId { get; init; }
    [Required]
    public required string EventType { get; init; }

    [Range(typeof(long), "1", "9223372036854775807")]
    [JsonNumberHandling(JsonNumberHandling.Strict)]
    public required long SellerId { get; init; }

    [Range(typeof(long), "1", "9223372036854775807")]
    [JsonNumberHandling(JsonNumberHandling.Strict)]
    public required long OrderId { get; init; }

    [Range(typeof(long), "1", "9223372036854775807")]
    [JsonNumberHandling(JsonNumberHandling.Strict)]
    public required long AmountMinor { get; init; }

    [Required]
    public required string Currency { get; init; }
    [Required]
    public required string OccurredAt { get; init; }
}
