using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using SellerRevenueService.Application.Contracts;
using SellerRevenueService.Domain;
using SellerRevenueService.Infrastructure.Migrations;
using SellerRevenueService.Infrastructure.Repositories;
using Testcontainers.PostgreSql;

namespace SellerRevenueService.IntegrationTests;

public sealed class PostgresFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container =
        new PostgreSqlBuilder("postgres:17.8-alpine").Build();

    public NpgsqlDataSource DataSource { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await _container.StartAsync(deadline.Token);

        var connectionString = new NpgsqlConnectionStringBuilder(_container.GetConnectionString())
        {
            Timezone = "America/Los_Angeles",
            Timeout = 3,
            CommandTimeout = 5,
        }.ConnectionString;

        var services = new ServiceCollection().AddLogging().AddRevenueMigrations(connectionString);
        using var provider = services.BuildServiceProvider();
        RevenueMigrations.Migrate(provider);

        DataSource = NpgsqlDataSource.Create(connectionString);
    }

    public async Task DisposeAsync()
    {
        if (DataSource is not null)
            await DataSource.DisposeAsync();

        await _container.DisposeAsync();
    }
}

public sealed class PostgresRevenueRepositoryTests(PostgresFixture database) : IClassFixture<PostgresFixture>
{
    private readonly PostgresRevenueRepository _repository = new(database.DataSource);

    [Fact]
    public async Task FirstEventWinsWithinTheBatchAndAcrossCommits()
    {
        var purchase = Event(100, 150000, 1);
        var secondPurchase = Event(100, 300000, 1);
        var duplicate = purchase with { SellerId = 101, OrderId = 999, AmountMinor = 1 };

        var firstWrite = await ApplyAsync(purchase, duplicate, secondPurchase);
        var replay = await ApplyAsync(duplicate, purchase, secondPurchase);

        Assert.Equal(2, firstWrite.InsertedCount);
        Assert.Equal(purchase.Day, Assert.Single(firstWrite.ChangedDays));
        Assert.Equal(0, replay.InsertedCount);
        Assert.Empty(replay.ChangedDays);
        Assert.Equal(new RevenueAmounts(450000, 0), await ReadAsync(100, "2026-12-01", "2026-12-02"));
        Assert.Equal(new RevenueAmounts(0, 0), await ReadAsync(101, "2026-12-01", "2026-12-02"));
        Assert.Equal(2, await CountEventIdsAsync(purchase, secondPurchase));
    }

    [Fact]
    public async Task AggregateOverflowRollsBackAllEventIdsAndDailyUpdatesFromTheBatch()
    {
        var original = Event(200, long.MaxValue - 1, 1);
        await ApplyAsync(original);

        var otherDay = Event(200, 1, 2);
        var overflowing = Event(200, 2, 1);
        var failure = await Assert.ThrowsAsync<PostgresException>(() => ApplyAsync(otherDay, overflowing));

        Assert.Equal(PostgresErrorCodes.NumericValueOutOfRange, failure.SqlState);
        Assert.Equal(0, await CountEventIdsAsync(otherDay, overflowing));
        Assert.Equal(new RevenueAmounts(long.MaxValue - 1, 0), await ReadAsync(200, "2026-12-01", "2026-12-02"));
        Assert.Equal(new RevenueAmounts(0, 0), await ReadAsync(200, "2026-12-02", "2026-12-03"));

        Assert.Equal(2, (await ApplyAsync(otherDay, overflowing with { AmountMinor = 1 })).InsertedCount);
        Assert.Equal(new RevenueAmounts(long.MaxValue, 0), await ReadAsync(200, "2026-12-01", "2026-12-02"));
    }

    [Fact]
    public async Task LatePartialRefundsUpdateOnlyTheirUtcDayAndReportsExcludeTheEndDate()
    {
        var purchase = Event(300, 150000, 1);
        var laterPurchase = Event(300, 300000, 3);
        await ApplyAsync(purchase, laterPurchase, Event(301, 500000, 2));

        var refund = Event(300, 75000, 2) with
        {
            EventType = RevenueEventType.RefundCompleted,
            OrderId = purchase.OrderId,
        };
        var secondRefund = refund with { EventId = Guid.NewGuid(), AmountMinor = 25000 };
        var write = await ApplyAsync(refund, secondRefund);

        Assert.Equal(refund.Day, Assert.Single(write.ChangedDays));
        Assert.Equal(new RevenueAmounts(150000, 0), await ReadAsync(300, "2026-12-01", "2026-12-02"));
        Assert.Equal(-100000, (await ReadAsync(300, "2026-12-02", "2026-12-03")).NetMinor);
        Assert.Equal(new RevenueAmounts(150000, 100000), await ReadAsync(300, "2026-12-01", "2026-12-03"));
        Assert.Equal(new RevenueAmounts(300000, 0), await ReadAsync(300, "2026-12-03", "2026-12-04"));
        Assert.Equal(new RevenueAmounts(0, 0), await ReadAsync(300, "2026-12-04", "2026-12-05"));
    }

    [Fact]
    public async Task OverflowOfPeriodTotalRaisesADatabaseError()
    {
        await ApplyAsync(Event(400, long.MaxValue, 1), Event(400, 1, 2));

        var failure = await Assert.ThrowsAsync<PostgresException>(() => ReadAsync(400, "2026-12-01", "2026-12-03"));

        Assert.Equal(PostgresErrorCodes.NumericValueOutOfRange, failure.SqlState);
    }

    [Fact]
    public async Task EarliestUtcTimestampRemainsFiniteAndSharesItsDayWithLaterEvents()
    {
        var first = Event(500, 7, 1) with { OccurredAt = DateTimeOffset.MinValue };
        var second = Event(500, 11, 1) with { OccurredAt = first.OccurredAt.AddSeconds(1) };

        var write = await ApplyAsync(first, second);

        Assert.Equal(first.Day, Assert.Single(write.ChangedDays));
        Assert.Equal(new RevenueAmounts(18, 0), await ReadAsync(500, "0001-01-01", "0001-01-02"));
        await using var connection = await database.DataSource.OpenConnectionAsync();
        Assert.True(await connection.QuerySingleAsync<bool>(
            "SELECT isfinite(occurred_at) FROM processed_events WHERE event_id = @EventId", new { first.EventId }));
    }

    private Task<BatchWriteResult> ApplyAsync(params RevenueEvent[] events) =>
        _repository.ApplyAsync(events, CancellationToken.None);

    private Task<RevenueAmounts> ReadAsync(long sellerId, string from, string to) =>
        _repository.ReadAsync(RevenueQuery.Parse(sellerId, from, to), CancellationToken.None);

    private async Task<int> CountEventIdsAsync(params RevenueEvent[] events)
    {
        await using var connection = await database.DataSource.OpenConnectionAsync();
        return await connection.QuerySingleAsync<int>(
            "SELECT count(*)::int FROM processed_events WHERE event_id = ANY(@Ids)",
            new { Ids = events.Select(item => item.EventId).ToArray() });
    }

    private static RevenueEvent Event(long sellerId, long amount, int day) =>
        new(Guid.NewGuid(), RevenueEventType.PurchaseCompleted, sellerId, 500, amount, RevenueEvent.SupportedCurrency,
            new DateTimeOffset(2026, 12, day, 0, 0, 0, TimeSpan.Zero));
}
