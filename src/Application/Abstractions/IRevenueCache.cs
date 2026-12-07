using SellerRevenueService.Domain;

namespace SellerRevenueService.Application.Abstractions;

public interface IRevenueCache
{
    Task<RevenueAmounts?> ReadAsync(RevenueDay day, CancellationToken cancellationToken);
    Task WriteAsync(RevenueDay day, RevenueAmounts amounts, CancellationToken cancellationToken);
    Task DeleteAsync(IReadOnlyList<RevenueDay> days, CancellationToken cancellationToken);
}
