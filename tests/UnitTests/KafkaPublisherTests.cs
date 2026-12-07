using Confluent.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Domain;
using SellerRevenueService.Infrastructure.Kafka.Configuration;
using SellerRevenueService.Infrastructure.Kafka.Producer;
using SellerRevenueService.Infrastructure.Kafka.Serialization;

namespace SellerRevenueService.UnitTests;

public sealed class KafkaPublisherTests
{
    private static readonly RevenueEvent Event = new(Guid.Parse("c70d101a-9c52-44e1-bd95-f99d4561ec12"),
        RevenueEventType.RefundCompleted, 100, 500, long.MaxValue, RevenueEvent.SupportedCurrency,
        new DateTimeOffset(2026, 12, 1, 10, 0, 0, TimeSpan.Zero));

    private readonly KafkaOptions _options = new();
    private readonly IProducer<string, byte[]> _producer = Substitute.For<IProducer<string, byte[]>>();

    [Fact]
    public async Task PublishesTheConsumerContractAndWaitsForBrokerConfirmation()
    {
        using var request = new CancellationTokenSource();
        var delivery = new TaskCompletionSource<DeliveryResult<string, byte[]>>(TaskCreationOptions.RunContinuationsAsynchronously);
        Message<string, byte[]>? published = null;
        _producer.ProduceAsync(_options.Topic, Arg.Do<Message<string, byte[]>>(message => published = message), request.Token)
            .Returns(delivery.Task);

        var publication = CreatePublisher().PublishAsync(Event, request.Token);

        Assert.False(publication.IsCompleted);
        Assert.NotNull(published);
        Assert.Equal("100", published.Key);
        Assert.True(RevenueEventParser.TryParse(published.Key, published.Value, out var parsed, out _, out var error), error);
        Assert.Equal(Event, parsed);

        delivery.SetResult(new DeliveryResult<string, byte[]>
        {
            Topic = _options.Topic,
            Partition = new Partition(0),
            Offset = new Offset(1),
            Status = PersistenceStatus.Persisted,
        });
        await publication.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Theory]
    [InlineData(PersistenceStatus.NotPersisted)]
    [InlineData(PersistenceStatus.PossiblyPersisted)]
    public async Task TreatsUnconfirmedDeliveryAsPublicationFailure(PersistenceStatus status)
    {
        _producer.ProduceAsync(_options.Topic, Arg.Any<Message<string, byte[]>>(), CancellationToken.None)
            .Returns(new DeliveryResult<string, byte[]> { Status = status });

        await Assert.ThrowsAsync<RevenueEventPublicationException>(() => CreatePublisher().PublishAsync(Event, CancellationToken.None));
    }

    [Fact]
    public async Task WrapsBrokerFailuresAndSkipsPublishingIfAlreadyCancelled()
    {
        var brokerError = new KafkaException(new Error(ErrorCode.Local_MsgTimedOut));
        _producer.ProduceAsync(_options.Topic, Arg.Any<Message<string, byte[]>>(), CancellationToken.None)
            .Returns(Task.FromException<DeliveryResult<string, byte[]>>(brokerError));
        var publisher = CreatePublisher();

        var error = await Assert.ThrowsAsync<RevenueEventPublicationException>(() => publisher.PublishAsync(Event, CancellationToken.None));
        Assert.Same(brokerError, error.InnerException);

        using var request = new CancellationTokenSource();
        request.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publisher.PublishAsync(Event, request.Token));
        _ = _producer.DidNotReceive().ProduceAsync(Arg.Any<string>(), Arg.Any<Message<string, byte[]>>(), request.Token);
    }

    private KafkaRevenueEventPublisher CreatePublisher() =>
        new(_producer, Options.Create(_options), NullLogger<KafkaRevenueEventPublisher>.Instance);
}
