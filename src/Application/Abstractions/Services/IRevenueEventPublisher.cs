using SellerRevenueService.Domain;

namespace SellerRevenueService.Application.Abstractions.Services;

public interface IRevenueEventPublisher
{
    Task PublishAsync(RevenueEvent revenueEvent, CancellationToken cancellationToken);
}
