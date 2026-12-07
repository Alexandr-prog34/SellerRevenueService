using SellerRevenueService.Application.Contracts;
using SellerRevenueService.Domain;

namespace SellerRevenueService.Application.Abstractions.Repositories;

public interface IRevenueBatchRepository
{

    Task<BatchWriteResult> ApplyAsync(IReadOnlyList<RevenueEvent> events, CancellationToken cancellationToken);
}
