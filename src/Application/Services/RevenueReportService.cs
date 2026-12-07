using Microsoft.Extensions.Logging;
using SellerRevenueService.Application.Abstractions;
using SellerRevenueService.Application.Abstractions.Repositories;
using SellerRevenueService.Application.Abstractions.Services;
using SellerRevenueService.Application.Contracts;
using SellerRevenueService.Application.Dto;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Application.Mapping;

namespace SellerRevenueService.Application.Services;

public sealed class RevenueReportService(
    IRevenueReportRepository repository, IRevenueCache cache, ILogger<RevenueReportService> logger)
    : IRevenueReportService
{
    public async Task<RevenueReportDto> GetAsync(RevenueReportRequestDto request, CancellationToken cancellationToken)
    {
        var query = RevenueQuery.Parse(request.SellerId, request.From, request.To);
        if (!query.IsSingleDay)
            return query.ToReportDto(await repository.ReadAsync(query, cancellationToken));

        var day = query.FirstDay;
        try
        {
            var cached = await cache.ReadAsync(day, cancellationToken);
            if (cached is not null)
            {
                logger.LogDebug("Cache hit for seller {SellerId} on {RevenueDate}", day.SellerId, day.Date);
                return query.ToReportDto(cached);
            }

            logger.LogDebug("Cache miss for seller {SellerId} on {RevenueDate}", day.SellerId, day.Date);
        }
        catch (RevenueCacheException exception)
        {
            logger.LogWarning(exception, "Cache read failed for {RevenueDay}", day);
        }

        var amounts = await repository.ReadAsync(query, cancellationToken);
        try
        {
            await cache.WriteAsync(day, amounts, cancellationToken);
        }
        catch (RevenueCacheException exception)
        {
            logger.LogWarning(exception, "Cache write failed for {RevenueDay}", day);
        }

        return query.ToReportDto(amounts);
    }
}
