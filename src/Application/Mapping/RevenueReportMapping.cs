using SellerRevenueService.Application.Contracts;
using SellerRevenueService.Application.Dto;
using SellerRevenueService.Domain;

namespace SellerRevenueService.Application.Mapping;

internal static class RevenueReportMapping
{
    public static RevenueReportDto ToReportDto(this RevenueQuery query, RevenueAmounts amounts) =>
        new(query.SellerId, query.From, query.To, RevenueEvent.SupportedCurrency,
            amounts.GrossMinor, amounts.RefundsMinor, amounts.NetMinor);
}
