using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using SellerRevenueService.Application.Abstractions;
using SellerRevenueService.Application.Abstractions.Repositories;
using SellerRevenueService.Application.Contracts;
using SellerRevenueService.Application.Dto;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Application.Services;
using SellerRevenueService.Domain;

namespace SellerRevenueService.UnitTests;

public sealed class CacheAsideTests
{
    private static readonly RevenueDay Day = new(100, new DateOnly(2026, 12, 1));
    private static readonly RevenueAmounts Amounts = new(450000, 100000);
    private readonly IRevenueReportRepository _repository = Substitute.For<IRevenueReportRepository>();
    private readonly IRevenueCache _cache = Substitute.For<IRevenueCache>();

    [Fact]
    public async Task SingleDayHitSkipsPostgres()
    {
        _cache.ReadAsync(Day, Arg.Any<CancellationToken>()).Returns(Amounts);

        Assert.Equal(ExpectedReport(new DateOnly(2026, 12, 2)), await ReadAsync());
        await _repository.DidNotReceive().ReadAsync(Arg.Any<RevenueQuery>(), Arg.Any<CancellationToken>());
        await _cache.DidNotReceive().WriteAsync(Day, Arg.Any<RevenueAmounts>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task SingleDayMissReadsPostgresAndFillsCache()
    {
        _repository.ReadAsync(Arg.Any<RevenueQuery>(), Arg.Any<CancellationToken>()).Returns(Amounts);

        Assert.Equal(ExpectedReport(new DateOnly(2026, 12, 2)), await ReadAsync());
        await _cache.Received(1).WriteAsync(Day, Amounts, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RedisReadAndWriteFailuresStillReturnPostgresResult()
    {
        var failure = new RevenueCacheException(new TimeoutException());
        _cache.ReadAsync(Day, Arg.Any<CancellationToken>()).Returns(Task.FromException<RevenueAmounts?>(failure));
        _cache.WriteAsync(Day, Amounts, Arg.Any<CancellationToken>()).Returns(Task.FromException(failure));
        _repository.ReadAsync(Arg.Any<RevenueQuery>(), Arg.Any<CancellationToken>()).Returns(Amounts);

        Assert.Equal(ExpectedReport(new DateOnly(2026, 12, 2)), await ReadAsync());
        await _cache.Received(1).WriteAsync(Day, Amounts, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task MultiDayQueryReadsPostgresWithoutUsingCache()
    {
        _repository.ReadAsync(Arg.Any<RevenueQuery>(), Arg.Any<CancellationToken>()).Returns(Amounts);

        Assert.Equal(ExpectedReport(new DateOnly(2026, 12, 3)), await ReadAsync("2026-12-03"));
        Assert.Empty(_cache.ReceivedCalls());
    }

    [Fact]
    public async Task DuplicateOnlyBatchSkipsCacheInvalidationAfterTransaction()
    {
        var item = new RevenueEvent(Guid.NewGuid(), RevenueEventType.RefundCompleted, 100, 500, 100,
            RevenueEvent.SupportedCurrency, new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero));
        var repository = Substitute.For<IRevenueBatchRepository>();
        repository.ApplyAsync(Arg.Any<IReadOnlyList<RevenueEvent>>(), Arg.Any<CancellationToken>())
            .Returns(new BatchWriteResult(0, []));

        var service = new RevenueBatchService(repository, _cache, NullLogger<RevenueBatchService>.Instance);
        await service.ApplyAsync([item], CancellationToken.None);

        await repository.Received(1).ApplyAsync(Arg.Any<IReadOnlyList<RevenueEvent>>(), Arg.Any<CancellationToken>());
        Assert.Empty(_cache.ReceivedCalls());
    }

    private Task<RevenueReportDto> ReadAsync(string to = "2026-12-02") =>
        new RevenueReportService(_repository, _cache, NullLogger<RevenueReportService>.Instance)
            .GetAsync(new RevenueReportRequestDto(Day.SellerId, "2026-12-01", to), CancellationToken.None);

    private static RevenueReportDto ExpectedReport(DateOnly to) =>
        new(Day.SellerId, Day.Date, to, "RUB", 450000, 100000, 350000);
}
