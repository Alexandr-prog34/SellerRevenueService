namespace SellerRevenueService.Application.Exceptions;

public sealed class RevenueCacheException(Exception innerException)
    : Exception("Revenue cache operation failed.", innerException);
