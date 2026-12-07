namespace SellerRevenueService.Domain;

public sealed record RevenueAmounts(long GrossMinor, long RefundsMinor)
{
    public long NetMinor => checked(GrossMinor - RefundsMinor);
}
