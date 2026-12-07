using Microsoft.Extensions.DependencyInjection;
using SellerRevenueService.Application.Abstractions.Services;
using SellerRevenueService.Application.Services;

namespace SellerRevenueService.Application.Extensions;

public static class ApplicationServiceCollectionExtensions
{
    public static IServiceCollection AddApplication(this IServiceCollection services)
    {
        services.AddSingleton<IRevenueBatchService, RevenueBatchService>();
        services.AddSingleton<IRevenueReportService, RevenueReportService>();
        return services;
    }
}
