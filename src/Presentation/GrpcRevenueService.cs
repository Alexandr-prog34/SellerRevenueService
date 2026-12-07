using Grpc.Core;
using SellerRevenueService.Application.Abstractions.Services;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Presentation.Grpc;
using SellerRevenueService.Presentation.Mapping;

namespace SellerRevenueService.Presentation;

public sealed class GrpcRevenueService(
    IRevenueReportService service, ILogger<GrpcRevenueService> logger) : RevenueService.RevenueServiceBase
{
    public override async Task<GetRevenueResponse> GetRevenue(GetRevenueRequest request, ServerCallContext context)
    {
        try
        {
            var report = await service.GetAsync(request.ToRequestDto(), context.CancellationToken);
            return report.ToGrpcResponse();
        }
        catch (InvalidRevenueQueryException exception)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, exception.Message));
        }
        catch (Exception exception) when (!context.CancellationToken.IsCancellationRequested)
        {
            logger.LogError(exception, "gRPC revenue query failed for seller {SellerId}", request.SellerId);
            throw new RpcException(new Status(StatusCode.Internal, "Could not read the revenue report."));
        }
    }
}
