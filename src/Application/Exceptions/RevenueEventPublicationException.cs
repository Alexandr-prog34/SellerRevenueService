namespace SellerRevenueService.Application.Exceptions;

public sealed class RevenueEventPublicationException(Exception? innerException = null)
    : Exception("Kafka did not confirm event publication.", innerException);
