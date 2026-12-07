using SellerRevenueService.Domain;

namespace SellerRevenueService.Application.Contracts;

public sealed record BatchWriteResult(int InsertedCount, IReadOnlyList<RevenueDay> ChangedDays);
