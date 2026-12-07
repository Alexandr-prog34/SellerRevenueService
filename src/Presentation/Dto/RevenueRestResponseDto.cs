namespace SellerRevenueService.Presentation.Dto;

public sealed record RevenueRestResponseDto(
    string SellerId,
    string From,
    string To,
    string Currency,
    string GrossMinor,
    string RefundsMinor,
    string NetMinor);
