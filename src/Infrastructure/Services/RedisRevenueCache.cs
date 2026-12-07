using System.Text.Json;
using SellerRevenueService.Application.Abstractions;
using SellerRevenueService.Application.Exceptions;
using SellerRevenueService.Domain;
using StackExchange.Redis;

namespace SellerRevenueService.Infrastructure.Services;

public sealed class RedisRevenueCache(string connectionString) : IRevenueCache, IAsyncDisposable
{
    private static readonly TimeSpan OperationTimeout = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan EntryTtl = TimeSpan.FromSeconds(30);
    private readonly object _connectionLock = new();
    private readonly ConfigurationOptions _options = CreateOptions(connectionString);
    private Task<ConnectionMultiplexer>? _connection;

    public Task<RevenueAmounts?> ReadAsync(RevenueDay day, CancellationToken cancellationToken) =>
        UseAsync<RevenueAmounts?>(async (database, token) =>
        {
            var value = await database.StringGetAsync(Key(day)).WaitAsync(token);
            if (value.IsNull)
            {
                return null;
            }

            return JsonSerializer.Deserialize<RevenueAmounts>(value.ToString());
        }, cancellationToken);

    public Task WriteAsync(RevenueDay day, RevenueAmounts amounts, CancellationToken cancellationToken) =>
        UseAsync((database, token) =>
            database.StringSetAsync(Key(day), JsonSerializer.Serialize(amounts), EntryTtl).WaitAsync(token),
            cancellationToken);

    public Task DeleteAsync(IReadOnlyList<RevenueDay> days, CancellationToken cancellationToken) =>
        UseAsync((database, token) => database.KeyDeleteAsync(days.Select(Key).ToArray()).WaitAsync(token),
            cancellationToken);

    public async ValueTask DisposeAsync()
    {
        if (_connection is null)
            return;

        ConnectionMultiplexer connection;
        try
        {
            connection = await _connection;
        }
        catch (Exception exception) when (exception is RedisException or TimeoutException)
        {
            return;
        }

        await connection.DisposeAsync();
    }

    private async Task<T> UseAsync<T>(
        Func<IDatabase, CancellationToken, Task<T>> operation, CancellationToken cancellationToken)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(OperationTimeout);

        try
        {
            deadline.Token.ThrowIfCancellationRequested();
            var connection = await GetConnection().WaitAsync(deadline.Token);
            return await operation(connection.GetDatabase(), deadline.Token);
        }
        catch (OperationCanceledException exception) when (!cancellationToken.IsCancellationRequested)
        {
            throw new RevenueCacheException(new TimeoutException("Redis operation exceeded 500 ms.", exception));
        }
        catch (Exception exception) when (exception is RedisException or TimeoutException or JsonException)
        {
            throw new RevenueCacheException(exception);
        }
    }

    private Task<ConnectionMultiplexer> GetConnection()
    {
        lock (_connectionLock)
        {
            if (_connection is null || _connection.IsFaulted || _connection.IsCanceled)
                _connection = ConnectionMultiplexer.ConnectAsync(_options);

            return _connection;
        }
    }

    private static RedisKey Key(RevenueDay day) =>
        FormattableString.Invariant($"seller-revenue:v1:{day.SellerId}:{day.Date:yyyy-MM-dd}");

    private static ConfigurationOptions CreateOptions(string connectionString)
    {
        var options = ConfigurationOptions.Parse(connectionString);
        options.AbortOnConnectFail = false;
        options.ConnectRetry = 0;
        options.ConnectTimeout = 500;
        options.AsyncTimeout = 500;
        options.SyncTimeout = 500;
        options.BacklogPolicy = BacklogPolicy.FailFast;

        return options;
    }
}
