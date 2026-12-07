using SellerRevenueService.Domain;

namespace SellerRevenueService.Application.Abstractions.Services;

public interface IRevenueBatchService
{
    Task ApplyAsync(IReadOnlyList<RevenueEvent> events, CancellationToken cancellationToken);
}
