using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using SellerRevenueService.Application.Abstractions.Services;
using SellerRevenueService.Domain;
using SellerRevenueService.Infrastructure.Kafka.Configuration;
using SellerRevenueService.Infrastructure.Kafka.Serialization;

namespace SellerRevenueService.Infrastructure.Kafka.Consumer;

public sealed class RevenueConsumer(
    IKafkaConsumerFactory factory,
    IOptions<KafkaOptions> configuredOptions,
    IRevenueBatchService batchService,
    TimeProvider clock,
    ILogger<RevenueConsumer> logger) : BackgroundService
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(100);
    private readonly KafkaOptions _options = configuredOptions.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await RunSessionAsync(stoppingToken);
            }
            catch (Exception exception) when (exception is not OperationCanceledException
                || !stoppingToken.IsCancellationRequested)
            {
                logger.LogError(exception,
                    "Kafka session failed for group {GroupId}; reopening from committed offsets", _options.GroupId);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }

            if (!stoppingToken.IsCancellationRequested)
                await Task.Delay(TimeSpan.FromMilliseconds(_options.RetryDelayMs), clock, stoppingToken);
        }
    }

    private async Task RunSessionAsync(CancellationToken stoppingToken)
    {
        var assignmentVersion = 0L;
        using var consumer = factory.Create(_options, () => assignmentVersion++);
        var batch = new List<ConsumeResult<string, byte[]>>(_options.BatchSize);
        var maxBatchAge = TimeSpan.FromMilliseconds(_options.BatchWaitMs);
        var startedAt = 0L;

        try
        {
            consumer.Subscribe(_options.Topic);

            while (!stoppingToken.IsCancellationRequested)
            {
                var remaining = maxBatchAge;
                if (batch.Count > 0)
                {
                    remaining -= clock.GetElapsedTime(startedAt);
                }

                if (batch.Count >= _options.BatchSize || remaining <= TimeSpan.Zero)
                {
                    await CompleteBatchAsync(consumer, batch, stoppingToken);
                    batch.Clear();
                    continue;
                }

                var pollTimeout = PollInterval;
                if (remaining < pollTimeout)
                {
                    pollTimeout = remaining;
                }

                var versionBeforePoll = assignmentVersion;
                var message = consumer.Consume(pollTimeout);

                if (stoppingToken.IsCancellationRequested)
                    return;

                if (batch.Count > 0 && versionBeforePoll != assignmentVersion)
                {
                    logger.LogWarning("Kafka assignment changed with {MessageCount} buffered messages; reopening session",
                        batch.Count);
                    return;
                }

                if (message is null || message.IsPartitionEOF)
                    continue;

                var receivedAt = clock.GetTimestamp();
                if (batch.Count > 0 && clock.GetElapsedTime(startedAt, receivedAt) >= maxBatchAge)
                {
                    await CompleteBatchAsync(consumer, batch, stoppingToken);
                    batch.Clear();
                }

                if (batch.Count == 0)
                    startedAt = receivedAt;

                batch.Add(message);
            }
        }
        finally
        {
            try
            {
                consumer.Close();
            }
            catch (KafkaException exception)
            {
                logger.LogWarning(exception, "Kafka consumer Close failed for group {GroupId}", _options.GroupId);
            }
        }
    }

    private async Task CompleteBatchAsync(
        IConsumer<string, byte[]> consumer,
        IReadOnlyList<ConsumeResult<string, byte[]>> batch,
        CancellationToken stoppingToken)
    {
        var events = new List<RevenueEvent>(batch.Count);
        foreach (var record in batch)
        {
            if (RevenueEventParser.TryParse(record.Message?.Key, record.Message?.Value,
                out var item, out var eventId, out var reason))
            {
                events.Add(item!);
                continue;
            }

            logger.LogWarning(
                "Skipping event at {Topic}/{Partition}/{Offset} with event ID {EventId}: {Reason}",
                record.Topic, record.Partition.Value, record.Offset.Value, eventId, reason);
        }

        logger.LogInformation("Flushing Kafka batch with {MessageCount} messages, {ValidCount} valid and {SkippedCount} skipped",
            batch.Count, events.Count, batch.Count - events.Count);

        stoppingToken.ThrowIfCancellationRequested();
        await batchService.ApplyAsync(events, stoppingToken);
        stoppingToken.ThrowIfCancellationRequested();

        var offsets = batch.GroupBy(record => record.TopicPartition)
            .Select(partition => new TopicPartitionOffset(partition.Key, checked(partition.Last().Offset.Value + 1)))
            .ToArray();

        consumer.Commit(offsets);
        logger.LogInformation("Kafka offsets committed for group {GroupId}: {Offsets}", _options.GroupId, offsets);
    }
}
