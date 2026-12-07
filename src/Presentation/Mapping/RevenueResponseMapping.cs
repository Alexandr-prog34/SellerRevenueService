using System.Globalization;
using SellerRevenueService.Application.Dto;
using SellerRevenueService.Presentation.Dto;
using SellerRevenueService.Presentation.Grpc;

namespace SellerRevenueService.Presentation.Mapping;

internal static class RevenueResponseMapping
{
    public static RevenueReportRequestDto ToRequestDto(this GetRevenueRequest request) =>
        new(request.SellerId, request.From, request.To);

    public static RevenueRestResponseDto ToRestResponse(this RevenueReportDto report) =>
        new(FormatNumber(report.SellerId), FormatDate(report.From), FormatDate(report.To), report.Currency,
            FormatNumber(report.GrossMinor), FormatNumber(report.RefundsMinor), FormatNumber(report.NetMinor));

    public static GetRevenueResponse ToGrpcResponse(this RevenueReportDto report) => new()
    {
        SellerId = report.SellerId,
        From = FormatDate(report.From),
        To = FormatDate(report.To),
        Currency = report.Currency,
        GrossMinor = report.GrossMinor,
        RefundsMinor = report.RefundsMinor,
        NetMinor = report.NetMinor,
    };

    private static string FormatNumber(long value) => value.ToString(CultureInfo.InvariantCulture);
    private static string FormatDate(DateOnly date) => date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
}
