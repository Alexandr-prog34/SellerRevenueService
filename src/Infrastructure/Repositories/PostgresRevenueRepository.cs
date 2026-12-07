using Dapper;
using Npgsql;
using SellerRevenueService.Application.Abstractions.Repositories;
using SellerRevenueService.Application.Contracts;
using SellerRevenueService.Domain;
using SellerRevenueService.Infrastructure.DbModels;
using SellerRevenueService.Infrastructure.Mapping;

namespace SellerRevenueService.Infrastructure.Repositories;

public sealed class PostgresRevenueRepository(NpgsqlDataSource dataSource)
    : IRevenueBatchRepository, IRevenueReportRepository
{
    private const int CommandTimeoutSeconds = 5;
    private static readonly TimeSpan OperationTimeout = TimeSpan.FromSeconds(15);

    private const string ApplySql = """
        WITH inserted AS (
            INSERT INTO processed_events (
                event_id, event_type, seller_id, order_id, amount_minor, currency, occurred_at
            )
            SELECT event_id, event_type, seller_id, order_id, amount_minor, currency, occurred_at
            FROM unnest(@Ids, @Types, @Sellers, @Orders, @Amounts, @Currencies, @Times)
                AS e(event_id, event_type, seller_id, order_id, amount_minor, currency, occurred_at)
            ORDER BY event_id
            ON CONFLICT (event_id) DO NOTHING
            RETURNING seller_id, event_type, amount_minor, occurred_at
        ), changes AS (
            SELECT seller_id, (occurred_at AT TIME ZONE 'UTC')::date AS revenue_date,
                   COALESCE(SUM(amount_minor) FILTER (WHERE event_type = 'PurchaseCompleted'), 0)::bigint AS gross_minor,
                   COALESCE(SUM(amount_minor) FILTER (WHERE event_type = 'RefundCompleted'), 0)::bigint AS refunds_minor,
                   COUNT(*)::int AS inserted_count
            FROM inserted
            GROUP BY seller_id, (occurred_at AT TIME ZONE 'UTC')::date
        ), updated AS (
            INSERT INTO seller_daily_revenue AS daily (seller_id, revenue_date, gross_minor, refunds_minor)
            SELECT seller_id, revenue_date, gross_minor, refunds_minor
            FROM changes
            ORDER BY seller_id, revenue_date
            ON CONFLICT (seller_id, revenue_date) DO UPDATE
                SET gross_minor = daily.gross_minor + EXCLUDED.gross_minor,
                    refunds_minor = daily.refunds_minor + EXCLUDED.refunds_minor
            RETURNING seller_id, revenue_date
        )
        SELECT updated.seller_id AS SellerId, updated.revenue_date::timestamp AS RevenueDate,
               changes.inserted_count AS InsertedCount
        FROM updated
        JOIN changes USING (seller_id, revenue_date)
        """;

    private const string ReportSql = """
        SELECT COALESCE(SUM(gross_minor), 0)::bigint AS GrossMinor,
               COALESCE(SUM(refunds_minor), 0)::bigint AS RefundsMinor
        FROM seller_daily_revenue
        WHERE seller_id = @SellerId
          AND revenue_date >= CAST(@FromDate AS date)
          AND revenue_date < CAST(@ToDate AS date)
        """;

    public async Task<BatchWriteResult> ApplyAsync(
        IReadOnlyList<RevenueEvent> events, CancellationToken cancellationToken)
    {
        if (events.Count == 0)
            return new BatchWriteResult(0, []);

        var seen = new HashSet<Guid>();
        var firstEvents = events.Where(item => seen.Add(item.EventId)).ToArray();
        var parameters = new
        {
            Ids = firstEvents.Select(item => item.EventId).ToArray(),
            Types = firstEvents.Select(item => item.EventType.ToString()).ToArray(),
            Sellers = firstEvents.Select(item => item.SellerId).ToArray(),
            Orders = firstEvents.Select(item => item.OrderId).ToArray(),
            Amounts = firstEvents.Select(item => item.AmountMinor).ToArray(),
            Currencies = firstEvents.Select(item => item.Currency).ToArray(),
            Times = firstEvents.Select(item => item.OccurredAt.UtcDateTime).ToArray(),
        };

        using var deadline = CreateDeadline(cancellationToken);
        await using var connection = await dataSource.OpenConnectionAsync(deadline.Token);
        await using var transaction = await connection.BeginTransactionAsync(deadline.Token);
        var rows = (await connection.QueryAsync<ChangedRevenueDay>(new CommandDefinition(
            ApplySql, parameters, transaction, CommandTimeoutSeconds, cancellationToken: deadline.Token))).AsList();

        await transaction.CommitAsync(deadline.Token);

        return new BatchWriteResult(
            rows.Sum(row => row.InsertedCount),
            rows.Select(row => row.ToRevenueDay()).ToArray());
    }

    public async Task<RevenueAmounts> ReadAsync(RevenueQuery query, CancellationToken cancellationToken)
    {
        using var deadline = CreateDeadline(cancellationToken);
        await using var connection = await dataSource.OpenConnectionAsync(deadline.Token);
        return await connection.QuerySingleAsync<RevenueAmounts>(new CommandDefinition(
            ReportSql,
            new { query.SellerId, FromDate = query.From.ToDateTime(TimeOnly.MinValue), ToDate = query.To.ToDateTime(TimeOnly.MinValue) },
            commandTimeout: CommandTimeoutSeconds,
            cancellationToken: deadline.Token));
    }

    private static CancellationTokenSource CreateDeadline(CancellationToken cancellationToken)
    {
        var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(OperationTimeout);
        return deadline;
    }
}
