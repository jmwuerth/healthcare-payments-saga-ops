using Microsoft.Extensions.Logging.Abstractions;
using Payments.Api.Outbox;
using Xunit;

namespace Payments.Tests;

public sealed class OutboxRelayTests
{
    [Fact]
    public async Task ClaimThenComplete_ShouldMarkMessageProcessedExactlyOnce()
    {
        var store = new InMemoryOutboxStore(new ManualTimeProvider());
        OutboxMessage enqueued = await store.EnqueueAsync(TestTenant.Default, Guid.NewGuid(), "ClaimFundsReserved.v1", "{}", "trace-1", CancellationToken.None);

        IReadOnlyList<OutboxMessage> batch = await store.ClaimBatchAsync(10, TimeSpan.FromSeconds(30), CancellationToken.None);

        OutboxMessage claimed = Assert.Single(batch);
        Assert.Equal(enqueued.MessageId, claimed.MessageId);
        Assert.Equal(1, claimed.AttemptCount);
        DateTimeOffset lease = claimed.LockedUntil
            ?? throw new InvalidOperationException("Outbox claim did not set a lease.");

        Assert.True(await store.CompleteAsync(claimed.MessageId, lease, CancellationToken.None));
        Assert.False(await store.CompleteAsync(claimed.MessageId, lease, CancellationToken.None));

        OutboxMessage stored = Assert.Single(store.Snapshot());
        Assert.NotNull(stored.ProcessedAt);
        Assert.Null(stored.LockedUntil);
    }

    [Fact]
    public async Task ZombieWorker_ShouldNotCompleteARowItLost()
    {
        var time = new ManualTimeProvider();
        var store = new InMemoryOutboxStore(time);
        await store.EnqueueAsync(TestTenant.Default, Guid.NewGuid(), "ClaimFundsReserved.v1", "{}", "trace-1", CancellationToken.None);

        OutboxMessage first = Assert.Single(await store.ClaimBatchAsync(10, TimeSpan.FromSeconds(30), CancellationToken.None));
        DateTimeOffset staleLease = first.LockedUntil!.Value;

        // The first worker stalls past its lease; a healthy replica reclaims the row.
        time.Advance(TimeSpan.FromSeconds(31));
        OutboxMessage second = Assert.Single(await store.ClaimBatchAsync(10, TimeSpan.FromSeconds(30), CancellationToken.None));

        Assert.NotEqual(staleLease, second.LockedUntil);
        Assert.Equal(2, second.AttemptCount);

        // The zombie wakes up: its fencing token no longer matches, so its completion is rejected.
        Assert.False(await store.CompleteAsync(first.MessageId, staleLease, CancellationToken.None));
        Assert.True(await store.CompleteAsync(second.MessageId, second.LockedUntil!.Value, CancellationToken.None));
        Assert.NotNull(Assert.Single(store.Snapshot()).ProcessedAt);
    }

    [Fact]
    public async Task RepeatedFailures_ShouldDeadLetterAtTheAttemptCap()
    {
        var store = new InMemoryOutboxStore(new ManualTimeProvider());
        await store.EnqueueAsync(TestTenant.Default, Guid.NewGuid(), "ClaimSettled.v1", "{}", "trace-1", CancellationToken.None);

        for (int attempt = 1; attempt <= InMemoryOutboxStore.MaxAttempts; attempt++)
        {
            OutboxMessage claimed = Assert.Single(
                await store.ClaimBatchAsync(10, TimeSpan.FromSeconds(30), CancellationToken.None));
            Assert.Equal(attempt, claimed.AttemptCount);
            Assert.True(await store.FailAsync(claimed.MessageId, claimed.LockedUntil!.Value, "broker unavailable", CancellationToken.None));
        }

        Assert.Empty(await store.ClaimBatchAsync(10, TimeSpan.FromSeconds(30), CancellationToken.None));

        OutboxMessage deadLettered = Assert.Single(store.Snapshot());
        Assert.Null(deadLettered.ProcessedAt);
        Assert.Null(deadLettered.LockedUntil);
        Assert.Equal("broker unavailable", deadLettered.LastError);
    }

    [Fact]
    public async Task RelayOnce_ShouldPublishAndCompleteTheBatch()
    {
        var store = new InMemoryOutboxStore(new ManualTimeProvider());
        await store.EnqueueAsync(TestTenant.Default, Guid.NewGuid(), "ClaimFundsReserved.v1", "{}", "trace-1", CancellationToken.None);
        await store.EnqueueAsync(TestTenant.Default, Guid.NewGuid(), "ClaimSettled.v1", "{}", "trace-2", CancellationToken.None);

        var worker = new OutboxRelayWorker(store, NullLogger<OutboxRelayWorker>.Instance);
        int published = await worker.RelayOnceAsync(CancellationToken.None);

        Assert.Equal(2, published);
        Assert.All(store.Snapshot(), message => Assert.NotNull(message.ProcessedAt));
        Assert.Equal(0, await worker.RelayOnceAsync(CancellationToken.None));
    }

    private sealed class ManualTimeProvider : TimeProvider
    {
        private DateTimeOffset _now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        public override DateTimeOffset GetUtcNow() => _now;

        public void Advance(TimeSpan delta) => _now += delta;
    }
}
