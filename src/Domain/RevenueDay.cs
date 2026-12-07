namespace SellerRevenueService.Domain;

public readonly record struct RevenueDay(long SellerId, DateOnly Date);
