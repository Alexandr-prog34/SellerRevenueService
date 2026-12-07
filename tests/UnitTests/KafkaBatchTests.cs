using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using SellerRevenueService.Application.Abstractions;
using SellerRevenueService.Application.Abstractions.Repositories;
using SellerRevenueService.Application.Contracts;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Application.Services;
using SellerRevenueService.Domain;
using SellerRevenueService.Infrastructure.Kafka.Configuration;
using SellerRevenueService.Infrastructure.Kafka.Consumer;

namespace SellerRevenueService.UnitTests;

public sealed class KafkaBatchTests
{
    [Fact]
    public async Task SizeFlushCommitsTheCompletedPrefixOfEachPartitionAfterDatabaseAndCache()
    {
        var rig = new ConsumerRig(batchSize: 3);
        var consumer = rig.AddSession(Valid(0, 5), Invalid(2, 41), Valid(0, 12));
        var phases = new List<string>();
        var day = new RevenueDay(100, new DateOnly(2026, 12, 1));
        rig.Repository.ApplyAsync(Arg.Any<IReadOnlyList<RevenueEvent>>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                phases.Add("database");
                return new BatchWriteResult(1, [day]);
            });

        rig.Cache.DeleteAsync(Arg.Any<IReadOnlyList<RevenueDay>>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                phases.Add("cache");
                return Task.FromException(new RevenueCacheException(new TimeoutException()));
            });

        var committed = await rig.RunUntilCommitAsync(consumer, () => phases.Add("kafka"));

        Assert.Equal(["database", "cache", "kafka"], phases);
        Assert.Collection(committed,
            offset => Assert.Equal((0, 13L), (offset.Partition.Value, offset.Offset.Value)),
            offset => Assert.Equal((2, 42L), (offset.Partition.Value, offset.Offset.Value)));
        Assert.Contains(rig.Log.Entries, entry => entry.Level == LogLevel.Warning
            && entry.Message.Contains("seller-revenue.events.v1/2/41")
            && entry.Message.Contains("Malformed JSON"));
        await rig.Repository.Received(1).ApplyAsync(
            Arg.Is<IReadOnlyList<RevenueEvent>>(items => items.Count == 2), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task TimerFlushesAnInvalidOnlyBatchDuringSilenceWithoutWritingToDatabase()
    {
        var rig = new ConsumerRig(batchSize: 100);
        var consumer = rig.AddSession(Invalid(0, 7));

        var committed = await rig.RunUntilCommitAsync(consumer);

        Assert.Equal(8L, Assert.Single(committed).Offset.Value);
        Assert.True(rig.Clock.ElapsedAtCommit >= TimeSpan.FromSeconds(1));
        Assert.True(rig.Clock.ElapsedAtCommit < TimeSpan.FromMilliseconds(1100));
        Assert.Empty(rig.Repository.ReceivedCalls());
        Assert.Empty(rig.Cache.ReceivedCalls());
    }

    [Fact]
    public async Task DatabaseFailureClosesTheSessionWithoutCommittingItsOffsets()
    {
        var rig = new ConsumerRig(batchSize: 1);
        var first = rig.AddSession(Valid(0, 8));
        var replacement = rig.AddSession(Valid(0, 8));
        rig.Repository.ApplyAsync(Arg.Any<IReadOnlyList<RevenueEvent>>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromException<BatchWriteResult>(new TimeoutException()), Task.FromResult(new BatchWriteResult(0, [])));

        Assert.Equal(9L, Assert.Single(await rig.RunUntilCommitAsync(replacement)).Offset.Value);

        first.DidNotReceive().Commit(Arg.Any<IEnumerable<TopicPartitionOffset>>());
        first.Received(1).Close();
        first.Received(1).Dispose();
        rig.Factory.Received(2).Create(
            Arg.Is<KafkaOptions>(options => options.GroupId == "seller-revenue-service-v1"), Arg.Any<Action>());
    }

    [Fact]
    public async Task KafkaCommitFailureReopensTheSessionInTheSameGroup()
    {
        var rig = new ConsumerRig(batchSize: 1);
        var first = rig.AddSession(Valid(0, 8));
        var replacement = rig.AddSession(Valid(0, 8));
        first.When(consumer => consumer.Commit(Arg.Any<IEnumerable<TopicPartitionOffset>>()))
            .Do(_ => throw new KafkaException(new Error(ErrorCode.Local_State)));
        rig.Repository.ApplyAsync(Arg.Any<IReadOnlyList<RevenueEvent>>(), Arg.Any<CancellationToken>())
            .Returns(new BatchWriteResult(0, []));

        Assert.Equal(9L, Assert.Single(await rig.RunUntilCommitAsync(replacement)).Offset.Value);

        first.Received(1).Consume(Arg.Any<TimeSpan>());
        first.Received(1).Close();
        rig.Factory.Received(2).Create(
            Arg.Is<KafkaOptions>(options => options.GroupId == "seller-revenue-service-v1"), Arg.Any<Action>());
        await rig.Repository.Received(2).ApplyAsync(Arg.Any<IReadOnlyList<RevenueEvent>>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task RebalanceDiscardsBufferedMessagesAndRestartsFromTheCommittedPosition()
    {
        var rig = new ConsumerRig(batchSize: 2);
        var first = rig.AddSession(Valid(0, 1), Valid(0, 9));
        rig.RebalanceDuringSecondPoll = true;
        var replacement = rig.AddSession(Valid(0, 1), Valid(0, 9));
        rig.Repository.ApplyAsync(Arg.Any<IReadOnlyList<RevenueEvent>>(), Arg.Any<CancellationToken>())
            .Returns(new BatchWriteResult(0, []));

        Assert.Equal(10L, Assert.Single(await rig.RunUntilCommitAsync(replacement)).Offset.Value);

        first.DidNotReceive().Commit(Arg.Any<IEnumerable<TopicPartitionOffset>>());
        first.Received(1).Close();
        await rig.Repository.Received(1).ApplyAsync(
            Arg.Is<IReadOnlyList<RevenueEvent>>(items => items.Count == 2), Arg.Any<CancellationToken>());
    }

    private static ConsumeResult<string, byte[]> Valid(int partition, long offset) =>
        Record(partition, offset, RevenueRulesTests.RefundJson);

    private static ConsumeResult<string, byte[]> Invalid(int partition, long offset) =>
        Record(partition, offset, "{");

    private static ConsumeResult<string, byte[]> Record(int partition, long offset, string payload) => new()
    {
        Topic = "seller-revenue.events.v1",
        Partition = partition,
        Offset = offset,
        Message = new Message<string, byte[]> { Key = "100", Value = Encoding.UTF8.GetBytes(payload) },
    };

    private sealed class ConsumerRig
    {
        private readonly Queue<IConsumer<string, byte[]>> _sessions = new();
        private readonly RevenueConsumer _worker;
        private Action? _assignmentChanged;

        public ConsumerRig(int batchSize)
        {
            Factory.Create(Arg.Any<KafkaOptions>(), Arg.Any<Action>()).Returns(call =>
            {
                _assignmentChanged = call.Arg<Action>();
                return _sessions.Dequeue();
            });

            var options = Options.Create(new KafkaOptions { BatchSize = batchSize, RetryDelayMs = 0 });
            _worker = new RevenueConsumer(Factory, options,
                new RevenueBatchService(Repository, Cache, NullLogger<RevenueBatchService>.Instance), Clock, Log);
        }

        public IKafkaConsumerFactory Factory { get; } = Substitute.For<IKafkaConsumerFactory>();
        public IRevenueBatchRepository Repository { get; } = Substitute.For<IRevenueBatchRepository>();
        public IRevenueCache Cache { get; } = Substitute.For<IRevenueCache>();
        public PollClock Clock { get; } = new();
        public CaptureLogger Log { get; } = new();
        public bool RebalanceDuringSecondPoll { get; set; }

        public IConsumer<string, byte[]> AddSession(params ConsumeResult<string, byte[]>[] messages)
        {
            var consumer = Substitute.For<IConsumer<string, byte[]>>();
            var pollCount = 0;
            consumer.Consume(Arg.Any<TimeSpan>()).Returns(call =>
            {
                Clock.Advance(call.Arg<TimeSpan>());
                if (++pollCount == 2 && RebalanceDuringSecondPoll)
                {
                    RebalanceDuringSecondPoll = false;
                    _assignmentChanged!();
                }

                if (pollCount <= messages.Length)
                    return messages[pollCount - 1];

                Thread.Sleep(1);
                return null;
            });
            _sessions.Enqueue(consumer);
            return consumer;
        }

        public async Task<TopicPartitionOffset[]> RunUntilCommitAsync(
            IConsumer<string, byte[]> consumer, Action? onCommit = null)
        {
            using var worker = _worker;
            var completed = new TaskCompletionSource<TopicPartitionOffset[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            consumer.When(client => client.Commit(Arg.Any<IEnumerable<TopicPartitionOffset>>())).Do(call =>
            {
                Clock.RecordCommit();
                onCommit?.Invoke();
                completed.TrySetResult(call.Arg<IEnumerable<TopicPartitionOffset>>().ToArray());
            });

            await worker.StartAsync(CancellationToken.None);
            try
            {
                return await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                await worker.StopAsync(CancellationToken.None);
            }
        }
    }

    private sealed class PollClock : TimeProvider
    {
        private long _ticks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => _ticks;
        public TimeSpan ElapsedAtCommit { get; private set; }
        public void Advance(TimeSpan duration) => _ticks += duration.Ticks;
        public void RecordCommit() => ElapsedAtCommit = TimeSpan.FromTicks(_ticks) - TimeSpan.FromMilliseconds(100);
    }

    private sealed class CaptureLogger : ILogger<RevenueConsumer>
    {
        public List<(LogLevel Level, string Message)> Entries { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => Entries.Add((logLevel, formatter(state, exception)));
    }
}
