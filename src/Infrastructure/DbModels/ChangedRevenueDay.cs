namespace SellerRevenueService.Infrastructure.DbModels;

internal sealed record ChangedRevenueDay(long SellerId, DateTime RevenueDate, int InsertedCount);
