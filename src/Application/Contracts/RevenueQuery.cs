using System.Globalization;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Domain;

namespace SellerRevenueService.Application.Contracts;

public sealed record RevenueQuery
{
    private RevenueQuery(long sellerId, DateOnly from, DateOnly to) =>
        (SellerId, From, To) = (sellerId, from, to);

    public long SellerId { get; }
    public DateOnly From { get; }
    public DateOnly To { get; }
    public bool IsSingleDay => To.DayNumber - From.DayNumber == 1;
    public RevenueDay FirstDay => new(SellerId, From);

    public static RevenueQuery Parse(long sellerId, string? from, string? to)
    {
        if (sellerId <= 0)
            throw new InvalidRevenueQueryException("sellerId must be a positive int64.");

        if (!TryParseDate(from, out var fromDate) || !TryParseDate(to, out var toDate))
            throw new InvalidRevenueQueryException("from and to must use the yyyy-MM-dd date format.");

        if (toDate.DayNumber - fromDate.DayNumber is < 1 or > 31)
            throw new InvalidRevenueQueryException("The [from, to) period must contain 1 to 31 UTC days.");

        return new RevenueQuery(sellerId, fromDate, toDate);
    }

    private static bool TryParseDate(string? value, out DateOnly date) =>
        DateOnly.TryParseExact(value, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out date);
}
