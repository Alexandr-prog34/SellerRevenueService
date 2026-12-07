using FluentMigrator;

namespace SellerRevenueService.Infrastructure.Migrations;

[Migration(1)]
public sealed class InitialRevenueSchema : Migration
{
    public override void Up() => Execute.Sql("""
        CREATE TABLE processed_events (
            event_id uuid PRIMARY KEY,
            event_type text NOT NULL CHECK (event_type IN ('PurchaseCompleted', 'RefundCompleted')),
            seller_id bigint NOT NULL CHECK (seller_id > 0),
            order_id bigint NOT NULL CHECK (order_id > 0),
            amount_minor bigint NOT NULL CHECK (amount_minor > 0),
            currency text NOT NULL CHECK (currency = 'RUB'),
            occurred_at timestamptz NOT NULL
        );

        CREATE TABLE seller_daily_revenue (
            seller_id bigint NOT NULL CHECK (seller_id > 0),
            revenue_date date NOT NULL,
            gross_minor bigint NOT NULL CHECK (gross_minor >= 0),
            refunds_minor bigint NOT NULL CHECK (refunds_minor >= 0),
            PRIMARY KEY (seller_id, revenue_date)
        );
        """);

    public override void Down() => Execute.Sql("""
        DROP TABLE seller_daily_revenue;
        DROP TABLE processed_events;
        """);
}
