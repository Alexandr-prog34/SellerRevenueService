using System.Text;
using SellerRevenueService.Application.Contracts;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Domain;
using SellerRevenueService.Infrastructure.Kafka.Serialization;

namespace SellerRevenueService.UnitTests;

public sealed class RevenueRulesTests
{
    internal const string RefundJson = """
        {"eventId":"c70d101a-9c52-44e1-bd95-f99d4561ec12","eventType":"RefundCompleted",
         "sellerId":100,"orderId":500,"amountMinor":150000,"currency":"RUB",
         "occurredAt":"2026-12-01T23:59:59Z","futureField":true}
        """;

    [Fact]
    public void PeriodAllowsOneThroughThirtyOneDaysWithAnExclusiveEnd()
    {
        var singleDay = RevenueQuery.Parse(long.MaxValue, "2026-12-01", "2026-12-02");
        var wholeMonth = RevenueQuery.Parse(100, "2026-12-01", "2027-01-01");

        Assert.True(singleDay.IsSingleDay);
        Assert.Equal(new DateOnly(2026, 12, 1), singleDay.FirstDay.Date);
        Assert.Equal(new DateOnly(2027, 1, 1), wholeMonth.To);
        Assert.False(wholeMonth.IsSingleDay);
    }

    [Theory]
    [InlineData(0, "2026-12-01", "2026-12-02")]
    [InlineData(-1, "2026-12-01", "2026-12-02")]
    [InlineData(100, null, "2026-12-02")]
    [InlineData(100, "2026-12-1", "2026-12-02")]
    [InlineData(100, "2026-02-29", "2026-03-01")]
    [InlineData(100, "2026-12-02", "2026-12-01")]
    [InlineData(100, "2026-12-01", "2026-12-01")]
    [InlineData(100, "2026-12-01", "2027-01-02")]
    public void InvalidQueriesAreRejected(long sellerId, string? from, string? to) =>
        Assert.Throws<InvalidRevenueQueryException>(() => RevenueQuery.Parse(sellerId, from, to));

    [Fact]
    public void RefundIsAssignedToTheUtcDayOfTheRefundAndCanProduceNegativeNet()
    {
        Assert.True(RevenueEventParser.TryParse("100", Encoding.UTF8.GetBytes(RefundJson),
            out var refund, out _, out _));
        Assert.NotNull(refund);
        Assert.Equal(RevenueEventType.RefundCompleted, refund.EventType);
        Assert.Equal(new RevenueDay(100, new DateOnly(2026, 12, 1)), refund.Day);
        Assert.Equal(-150000, new RevenueAmounts(0, refund.AmountMinor).NetMinor);

        var nextDay = refund with { OccurredAt = refund.OccurredAt.AddSeconds(1) };
        Assert.Equal(new DateOnly(2026, 12, 2), nextDay.Day.Date);
    }

    [Theory]
    [InlineData("RefundCompleted", "Unknown")]
    [InlineData("150000", "-1")]
    [InlineData("150000", "1.5")]
    [InlineData("150000", "\"150000\"")]
    [InlineData("150000", "9223372036854775808")]
    [InlineData("500", "0")]
    [InlineData("RUB", "USD")]
    [InlineData("23:59:59Z", "23:59:59+00:00")]
    [InlineData("23:59:59Z", "23:59:59.001Z")]
    [InlineData("2026-12-01", "2026-13-01")]
    [InlineData("\"currency\":\"RUB\",", "")]
    [InlineData("\"RUB\"", "\"\\uD800\"")]
    public void ParserRejectsInvalidFieldsAndRetainsParsedEventId(string oldValue, string newValue)
    {
        var payload = Encoding.UTF8.GetBytes(RefundJson.Replace(oldValue, newValue, StringComparison.Ordinal));
        Assert.False(RevenueEventParser.TryParse("100", payload, out _, out var eventId, out var reason));
        Assert.Equal(Guid.Parse("c70d101a-9c52-44e1-bd95-f99d4561ec12"), eventId);
        Assert.NotEmpty(reason);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("+100")]
    [InlineData("0100")]
    [InlineData("100 ")]
    [InlineData("101")]
    public void ParserRequiresTheCanonicalKafkaKey(string? key) =>
        Assert.False(RevenueEventParser.TryParse(key, Encoding.UTF8.GetBytes(RefundJson), out _, out _, out _));

    [Theory]
    [InlineData(" c70d101a-9c52-44e1-bd95-f99d4561ec12")]
    [InlineData("00000000-0000-0000-0000-000000000000")]
    [InlineData("c70d101a9c5244e1bd95f99d4561ec12")]
    public void ParserRequiresNonemptyUuidInTheExactFormat(string id)
    {
        var payload = Encoding.UTF8.GetBytes(RefundJson.Replace("c70d101a-9c52-44e1-bd95-f99d4561ec12", id));
        Assert.False(RevenueEventParser.TryParse("100", payload, out _, out _, out _));
    }

    [Fact]
    public void ParserRejectsMalformedJsonAndInvalidUtf8()
    {
        Assert.False(RevenueEventParser.TryParse("100", "{"u8.ToArray(), out _, out _, out _));
        Assert.False(RevenueEventParser.TryParse("100", [0xff], out _, out _, out _));
    }
}
