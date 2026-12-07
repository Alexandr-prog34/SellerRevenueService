namespace SellerRevenueService.Application.Exceptions;

public sealed class InvalidRevenueQueryException(string message) : Exception(message);
