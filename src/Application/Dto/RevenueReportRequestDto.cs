namespace SellerRevenueService.Application.Dto;

public sealed record RevenueReportRequestDto(long SellerId, string? From, string? To);
