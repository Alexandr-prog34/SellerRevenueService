using System.Globalization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Primitives;
using SellerRevenueService.Application.Abstractions.Services;
using SellerRevenueService.Application.Dto;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Presentation.Dto;
using SellerRevenueService.Presentation.Mapping;

namespace SellerRevenueService.Presentation.Controllers;

[ApiController]
[Route("api/v1/sellers/{sellerId}/revenue")]
public sealed class RevenueController(IRevenueReportService service) : ControllerBase
{
    [HttpGet]
    public async Task<ActionResult<RevenueRestResponseDto>> GetRevenueAsync(
        [FromRoute] string sellerId, CancellationToken cancellationToken)
    {
        try
        {
            if (!long.TryParse(sellerId, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var id))
            {
                throw new InvalidRevenueQueryException("sellerId must be a positive int64.");
            }

            var from = SingleValue(Request.Query["from"]);
            var to = SingleValue(Request.Query["to"]);
            var query = new RevenueReportRequestDto(id, from, to);
            var report = await service.GetAsync(query, cancellationToken);
            return Ok(report.ToRestResponse());
        }
        catch (InvalidRevenueQueryException exception)
        {
            return Problem(statusCode: StatusCodes.Status400BadRequest, detail: exception.Message);
        }
    }

    private static string? SingleValue(StringValues values)
    {
        if (values.Count != 1)
        {
            return null;
        }

        return values[0];
    }
}
