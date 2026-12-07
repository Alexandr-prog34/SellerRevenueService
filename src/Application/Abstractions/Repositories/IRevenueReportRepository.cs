using SellerRevenueService.Application.Contracts;
using SellerRevenueService.Domain;

namespace SellerRevenueService.Application.Abstractions.Repositories;

public interface IRevenueReportRepository
{
    Task<RevenueAmounts> ReadAsync(RevenueQuery query, CancellationToken cancellationToken);
}
