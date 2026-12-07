namespace SellerRevenueService.Application.Dto;

public sealed record RevenueReportDto(
    long SellerId,
    DateOnly From,
    DateOnly To,
    string Currency,
    long GrossMinor,
    long RefundsMinor,
    long NetMinor);
