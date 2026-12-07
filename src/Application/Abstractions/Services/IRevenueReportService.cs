using SellerRevenueService.Application.Dto;

namespace SellerRevenueService.Application.Abstractions.Services;

public interface IRevenueReportService
{
    Task<RevenueReportDto> GetAsync(RevenueReportRequestDto request, CancellationToken cancellationToken);
}
