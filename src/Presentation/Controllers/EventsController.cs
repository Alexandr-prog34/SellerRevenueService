using System.ComponentModel.DataAnnotations;
using Microsoft.AspNetCore.Mvc;
using SellerRevenueService.Application.Abstractions.Services;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Presentation.Dto;
using SellerRevenueService.Presentation.Mapping;

namespace SellerRevenueService.Presentation.Controllers;

[ApiController]
[Route("api/v1/events")]
public sealed class EventsController(IRevenueEventPublisher publisher) : ControllerBase
{
    [HttpPost]
    [Consumes("application/json")]
    [ProducesResponseType(StatusCodes.Status202Accepted)]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status400BadRequest, "application/problem+json")]
    [ProducesResponseType<ProblemDetails>(StatusCodes.Status503ServiceUnavailable, "application/problem+json")]
    public async Task<IActionResult> PublishAsync(
        [FromBody, Required] RevenueEventRequestDto request, CancellationToken cancellationToken)
    {
        if (!request.TryToDomain(out var revenueEvent, out var error))
        {
            return Problem(statusCode: StatusCodes.Status400BadRequest, detail: error);
        }

        try
        {
            await publisher.PublishAsync(revenueEvent, cancellationToken);
        }
        catch (RevenueEventPublicationException exception)
        {
            return Problem(statusCode: StatusCodes.Status503ServiceUnavailable, detail: exception.Message);
        }

        return Accepted();
    }
}
