using SellerRevenueService.Domain;
using SellerRevenueService.Infrastructure.DbModels;

namespace SellerRevenueService.Infrastructure.Mapping;

internal static class PostgresRevenueMapping
{
    public static RevenueDay ToRevenueDay(this ChangedRevenueDay row) =>
        new(row.SellerId, DateOnly.FromDateTime(row.RevenueDate));
}
