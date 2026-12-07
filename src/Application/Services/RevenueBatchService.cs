using Microsoft.Extensions.Logging;
using SellerRevenueService.Application.Abstractions;
using SellerRevenueService.Application.Abstractions.Repositories;
using SellerRevenueService.Application.Abstractions.Services;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Domain;

namespace SellerRevenueService.Application.Services;

public sealed class RevenueBatchService(
    IRevenueBatchRepository repository, IRevenueCache cache, ILogger<RevenueBatchService> logger)
    : IRevenueBatchService
{
    public async Task ApplyAsync(IReadOnlyList<RevenueEvent> events, CancellationToken cancellationToken)
    {
        if (events.Count == 0)
            return;

        var result = await repository.ApplyAsync(events, cancellationToken);
        logger.LogInformation(
            "PostgreSQL commit completed for {ValidCount} events with {InsertedCount} inserts and {DuplicateCount} duplicates",
            events.Count, result.InsertedCount, events.Count - result.InsertedCount);

        if (result.ChangedDays.Count == 0)
            return;

        try
        {
            await cache.DeleteAsync(result.ChangedDays, cancellationToken);
            logger.LogDebug("Cache invalidated for {ChangedDays}", result.ChangedDays);
        }
        catch (RevenueCacheException exception)
        {
            logger.LogWarning(exception, "Cache invalidation failed for {ChangedDays}", result.ChangedDays);
        }
    }
}
