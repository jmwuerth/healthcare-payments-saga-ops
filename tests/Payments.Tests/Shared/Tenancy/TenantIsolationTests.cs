using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Ledger;
using Payments.Api.Outbox;
using Xunit;

namespace Payments.Tests;

public sealed class TenantIsolationTests
{
    [Fact]
    public async Task SameClaimId_ForDifferentTenants_ShouldCreateIndependentWorkflows()
    {
        var ledger = new InMemoryPaymentLedgerStore();
        ledger.SeedPayerBalance(TestTenant.Default, TestTenant.Default, 1_000m);
        ledger.SeedPayerBalance(TestTenant.Other, TestTenant.Default, 1_000m);
        var handler = new SettleClaimHandler(
            ledger,
            new CountingGateway(),
            new InMemoryOutboxStore(TimeProvider.System),
            NullLogger<SettleClaimHandler>.Instance);
        Guid claimId = Guid.NewGuid();

        var first = await handler.ExecuteAsync(
            new ClaimPaymentCommand(TestTenant.Default, claimId, TestTenant.Default, "1234567890", 250m, "t1"),
            CancellationToken.None);
        var second = await handler.ExecuteAsync(
            new ClaimPaymentCommand(TestTenant.Other, claimId, TestTenant.Default, "1234567890", 250m, "t2"),
            CancellationToken.None);

        Assert.Equal(SagaState.Settled, first.State);
        Assert.Equal(SagaState.Settled, second.State);
        Assert.NotEqual(first.SagaId, second.SagaId);
        Assert.Equal(TestTenant.Default, first.TenantId);
        Assert.Equal(TestTenant.Other, second.TenantId);
        Assert.Equal(750m, ledger.GetBalance(TestTenant.Default, TestTenant.Default));
        Assert.Equal(750m, ledger.GetBalance(TestTenant.Other, TestTenant.Default));
    }

    [Fact]
    public async Task SingleFlight_ShouldCoalesceOnlyWithinTheSameTenant()
    {
        var ledger = new InMemoryPaymentLedgerStore();
        ledger.SeedPayerBalance(TestTenant.Default, TestTenant.Default, 1_000m);
        ledger.SeedPayerBalance(TestTenant.Other, TestTenant.Default, 1_000m);
        var gateway = new DelayingCountingGateway();
        var handler = new SettleClaimHandler(
            ledger,
            gateway,
            new InMemoryOutboxStore(TimeProvider.System),
            NullLogger<SettleClaimHandler>.Instance);
        Guid claimId = Guid.NewGuid();

        var commands = Enumerable.Range(0, 20).Select(i =>
            handler.ExecuteAsync(
                new ClaimPaymentCommand(
                    i % 2 == 0 ? TestTenant.Default : TestTenant.Other,
                    claimId,
                    TestTenant.Default,
                    "1234567890",
                    10m,
                    $"trace-{i}"),
                CancellationToken.None));

        var results = await Task.WhenAll(commands);

        Assert.All(results, r => Assert.Equal(SagaState.Settled, r.State));
        Assert.Equal(2, gateway.CallCount);
        Assert.Equal(2, results.Select(r => r.SagaId).Distinct().Count());
    }

    [Fact]
    public async Task OutboxEvents_ShouldCarryTenantId()
    {
        var ledger = new InMemoryPaymentLedgerStore();
        ledger.SeedPayerBalance(TestTenant.Default, TestTenant.Default, 1_000m);
        var outbox = new InMemoryOutboxStore(TimeProvider.System);
        var handler = new SettleClaimHandler(
            ledger,
            new CountingGateway(),
            outbox,
            NullLogger<SettleClaimHandler>.Instance);

        await handler.ExecuteAsync(
            new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), TestTenant.Default, "1234567890", 100m, "trace-outbox"),
            CancellationToken.None);

        Assert.NotEmpty(outbox.Snapshot());
        Assert.All(outbox.Snapshot(), message =>
        {
            Assert.Equal(TestTenant.Default, message.TenantId);
            using JsonDocument payload = JsonDocument.Parse(message.Payload);
            Assert.Equal(TestTenant.Default, payload.RootElement.GetProperty("tenantId").GetGuid());
        });
    }

    [Fact]
    public async Task OutboxSnapshot_ShouldBeScopedToTheResolvedTenant()
    {
        var ledger = new InMemoryPaymentLedgerStore();
        ledger.SeedPayerBalance(TestTenant.Default, TestTenant.Default, 1_000m);
        ledger.SeedPayerBalance(TestTenant.Other, TestTenant.Default, 1_000m);
        var outbox = new InMemoryOutboxStore(TimeProvider.System);
        var handler = new SettleClaimHandler(ledger, new CountingGateway(), outbox, NullLogger<SettleClaimHandler>.Instance);

        foreach (Guid tenantId in new[] { TestTenant.Default, TestTenant.Other })
        {
            await handler.ExecuteAsync(
                new ClaimPaymentCommand(tenantId, Guid.NewGuid(), TestTenant.Default, "1234567890", 100m, "trace-snapshot"),
                CancellationToken.None);
        }

        Assert.Equal(4, outbox.Snapshot().Count);
        Assert.Equal(2, outbox.Snapshot(TestTenant.Default).Count);
        Assert.Equal(2, outbox.Snapshot(TestTenant.Other).Count);
        Assert.All(outbox.Snapshot(TestTenant.Other), message => Assert.Equal(TestTenant.Other, message.TenantId));
    }

    [Fact]
    public async Task StaleSagaSelection_ShouldRoundRobinAcrossTenants()
    {
        var time = new ManualTimeProvider();
        var ledger = new InMemoryPaymentLedgerStore(time);
        ledger.SeedPayerBalance(TestTenant.Default, TestTenant.Default, 1_000m);
        ledger.SeedPayerBalance(TestTenant.Other, TestTenant.Default, 1_000m);

        for (int i = 0; i < 3; i++)
        {
            Assert.NotNull(ledger.TryCreateStuckReservedSagaForDemo(
                TestTenant.Default, Guid.NewGuid(), TestTenant.Default, "1234567890", 10m, "t1", time.GetUtcNow().AddMinutes(-10)));
            Assert.NotNull(ledger.TryCreateStuckReservedSagaForDemo(
                TestTenant.Other, Guid.NewGuid(), TestTenant.Default, "1234567890", 10m, "t2", time.GetUtcNow().AddMinutes(-9)));
        }

        var candidates = await ledger.GetStaleReservedSagasAsync(TimeSpan.FromSeconds(60), 6, CancellationToken.None);

        Assert.Equal(new[]
        {
            TestTenant.Default, TestTenant.Other,
            TestTenant.Default, TestTenant.Other,
            TestTenant.Default, TestTenant.Other
        }, candidates.Select(c => c.TenantId));
    }

    private sealed class CountingGateway : IClearinghouseGateway
    {
        public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct) => Task.FromResult(true);
        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct) =>
            Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Settled));
    }

    private sealed class DelayingCountingGateway : IClearinghouseGateway
    {
        private int _callCount;
        public int CallCount => Volatile.Read(ref _callCount);

        public async Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct)
        {
            Interlocked.Increment(ref _callCount);
            await Task.Delay(25, ct);
            return true;
        }

        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct) =>
            Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Settled));
    }

    private sealed class ManualTimeProvider : TimeProvider
    {
        private readonly DateTimeOffset _now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        public override DateTimeOffset GetUtcNow() => _now;
    }
}
