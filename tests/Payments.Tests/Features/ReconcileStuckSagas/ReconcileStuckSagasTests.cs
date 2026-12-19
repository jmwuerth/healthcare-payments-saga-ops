using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.Demo;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Ledger;
using Payments.Api.Observability;
using Payments.Api.Outbox;
using Xunit;

namespace Payments.Tests;

public sealed class SagaReconciliationWorkerTests
{
    [Fact]
    public async Task Reconcile_ConfirmedNotFound_ShouldCompensateAndEmitOutbox()
    {
        var time = new ManualTimeProvider();
        var ledger = new InMemoryPaymentLedgerStore(time);
        var payerId = Guid.NewGuid();
        ledger.SeedPayerBalance(TestTenant.Default, payerId, 1000m);
        var outbox = new InMemoryOutboxStore(time);
        var gateway = new ConfigurableGateway { Status = ClearinghouseSettlementStatus.NotFound };
        var orchestrator = new SettleClaimHandler(ledger, gateway, outbox, NullLogger<SettleClaimHandler>.Instance);
        var worker = NewWorker(ledger, orchestrator, time);

        var stuck = ledger.TryCreateStuckReservedSagaForDemo(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 200m, "trace-rec-1", time.GetUtcNow().AddMinutes(-10));
        Assert.NotNull(stuck);

        object? summary = null;
        // worker returns batch result via ReconcileOnceAsync
        var batch = await worker.ReconcileOnceAsync(CancellationToken.None);

        Assert.Equal(1, batch.Candidates);
        Assert.Equal(1, batch.Compensated);
        Assert.Equal(0, batch.Settled);
        SagaExecutionRecord? record = await ledger.GetSagaRecordAsync(TestTenant.Default, stuck.Value.Record.SagaId, CancellationToken.None);
        Assert.NotNull(record);
        Assert.Equal(SagaState.Compensated, record.State);
        Assert.Equal(1000m, ledger.GetBalance(TestTenant.Default, payerId));
        Assert.Contains(outbox.Snapshot(), m => m.EventType == SettleClaimHandler.CompensatedEvent);
        Assert.Equal(0, gateway.SettleCalls);
        _ = summary;
    }

    [Fact]
    public async Task Reconcile_ConfirmedSettled_ShouldMarkSettledWithoutSecondAchSettlement()
    {
        var time = new ManualTimeProvider();
        var ledger = new InMemoryPaymentLedgerStore(time);
        var payerId = Guid.NewGuid();
        ledger.SeedPayerBalance(TestTenant.Default, payerId, 1000m);
        var outbox = new InMemoryOutboxStore(time);
        var gateway = new ConfigurableGateway { Status = ClearinghouseSettlementStatus.Settled };
        var orchestrator = new SettleClaimHandler(ledger, gateway, outbox, NullLogger<SettleClaimHandler>.Instance);
        var worker = NewWorker(ledger, orchestrator, time);

        var stuck = ledger.TryCreateStuckReservedSagaForDemo(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 200m, "trace-rec-2", time.GetUtcNow().AddMinutes(-10));
        Assert.NotNull(stuck);

        var batch = await worker.ReconcileOnceAsync(CancellationToken.None);

        Assert.Equal(1, batch.Settled);
        Assert.Equal(0, batch.Compensated);
        SagaExecutionRecord? record = await ledger.GetSagaRecordAsync(TestTenant.Default, stuck.Value.Record.SagaId, CancellationToken.None);
        Assert.NotNull(record);
        Assert.Equal(SagaState.Settled, record.State);
        Assert.Equal(800m, ledger.GetBalance(TestTenant.Default, payerId)); // no refund
        Assert.Contains(outbox.Snapshot(), m => m.EventType == SettleClaimHandler.SettledEvent);
        Assert.Equal(0, gateway.SettleCalls);
    }

    [Fact]
    public async Task Reconcile_PendingOrUnknown_ShouldLeaveReserved_ConservativeFallback()
    {
        var time = new ManualTimeProvider();
        var ledger = new InMemoryPaymentLedgerStore(time);
        var payerId = Guid.NewGuid();
        ledger.SeedPayerBalance(TestTenant.Default, payerId, 1000m);
        var outbox = new InMemoryOutboxStore(time);
        var gateway = new ConfigurableGateway { Status = ClearinghouseSettlementStatus.Pending };
        var orchestrator = new SettleClaimHandler(ledger, gateway, outbox, NullLogger<SettleClaimHandler>.Instance);
        var worker = NewWorker(ledger, orchestrator, time);

        var stuck = ledger.TryCreateStuckReservedSagaForDemo(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 200m, "trace-rec-3", time.GetUtcNow().AddMinutes(-10));
        Assert.NotNull(stuck);

        var batch = await worker.ReconcileOnceAsync(CancellationToken.None);

        Assert.Equal(1, batch.SkippedUnknown);
        SagaExecutionRecord? record = await ledger.GetSagaRecordAsync(TestTenant.Default, stuck.Value.Record.SagaId, CancellationToken.None);
        Assert.NotNull(record);
        Assert.Equal(SagaState.Reserved, record.State);
        Assert.Equal(800m, ledger.GetBalance(TestTenant.Default, payerId)); // still reserved
        Assert.Empty(outbox.Snapshot());
        Assert.Equal(0, gateway.SettleCalls);

        gateway.Status = ClearinghouseSettlementStatus.Unknown;
        var batch2 = await worker.ReconcileOnceAsync(CancellationToken.None);
        Assert.Equal(1, batch2.SkippedUnknown);
        Assert.Equal(SagaState.Reserved, (await ledger.GetSagaRecordAsync(TestTenant.Default, stuck.Value.Record.SagaId, CancellationToken.None))!.State);
    }

    [Fact]
    public async Task Reconcile_LookupException_ShouldLeaveReserved_ConservativeFallback()
    {
        var time = new ManualTimeProvider();
        var ledger = new InMemoryPaymentLedgerStore(time);
        var payerId = Guid.NewGuid();
        ledger.SeedPayerBalance(TestTenant.Default, payerId, 1000m);
        var outbox = new InMemoryOutboxStore(time);
        var gateway = new ThrowingStatusGateway();
        var orchestrator = new SettleClaimHandler(ledger, gateway, outbox, NullLogger<SettleClaimHandler>.Instance);
        var worker = NewWorker(ledger, orchestrator, time);

        var stuck = ledger.TryCreateStuckReservedSagaForDemo(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 200m, "trace-rec-4", time.GetUtcNow().AddMinutes(-10));
        Assert.NotNull(stuck);

        var batch = await worker.ReconcileOnceAsync(CancellationToken.None);

        Assert.Equal(1, batch.SkippedUnknown);
        Assert.Equal(SagaState.Reserved, (await ledger.GetSagaRecordAsync(TestTenant.Default, stuck.Value.Record.SagaId, CancellationToken.None))!.State);
        Assert.Equal(800m, ledger.GetBalance(TestTenant.Default, payerId));
        Assert.Empty(outbox.Snapshot());
    }

    [Fact]
    public async Task Reconcile_YoungReserved_ShouldNotBeTouched()
    {
        var time = new ManualTimeProvider();
        var ledger = new InMemoryPaymentLedgerStore(time);
        var payerId = Guid.NewGuid();
        ledger.SeedPayerBalance(TestTenant.Default, payerId, 1000m);
        var outbox = new InMemoryOutboxStore(time);
        var gateway = new ConfigurableGateway { Status = ClearinghouseSettlementStatus.NotFound };
        var orchestrator = new SettleClaimHandler(ledger, gateway, outbox, NullLogger<SettleClaimHandler>.Instance);
        var worker = NewWorker(ledger, orchestrator, time, minAgeSeconds: 120);

        var stuck = ledger.TryCreateStuckReservedSagaForDemo(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 200m, "trace-rec-5", time.GetUtcNow().AddSeconds(-30));
        Assert.NotNull(stuck);

        var batch = await worker.ReconcileOnceAsync(CancellationToken.None);

        Assert.Equal(0, batch.Candidates);
        Assert.Equal(SagaState.Reserved, (await ledger.GetSagaRecordAsync(TestTenant.Default, stuck.Value.Record.SagaId, CancellationToken.None))!.State);
        Assert.Equal(800m, ledger.GetBalance(TestTenant.Default, payerId));
        Assert.Empty(outbox.Snapshot());
    }

    [Fact]
    public async Task Reconcile_IsIdempotent()
    {
        var time = new ManualTimeProvider();
        var ledger = new InMemoryPaymentLedgerStore(time);
        var payerId = Guid.NewGuid();
        ledger.SeedPayerBalance(TestTenant.Default, payerId, 1000m);
        var outbox = new InMemoryOutboxStore(time);
        var gateway = new ConfigurableGateway { Status = ClearinghouseSettlementStatus.NotFound };
        var orchestrator = new SettleClaimHandler(ledger, gateway, outbox, NullLogger<SettleClaimHandler>.Instance);
        var worker = NewWorker(ledger, orchestrator, time);

        var stuck = ledger.TryCreateStuckReservedSagaForDemo(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 200m, "trace-rec-6", time.GetUtcNow().AddMinutes(-10));
        Assert.NotNull(stuck);

        await worker.ReconcileOnceAsync(CancellationToken.None);
        await worker.ReconcileOnceAsync(CancellationToken.None);

        Assert.Equal(SagaState.Compensated, (await ledger.GetSagaRecordAsync(TestTenant.Default, stuck.Value.Record.SagaId, CancellationToken.None))!.State);
        Assert.Equal(1000m, ledger.GetBalance(TestTenant.Default, payerId));
        Assert.Single(outbox.Snapshot(), m => m.EventType == SettleClaimHandler.CompensatedEvent);
    }

    private static SagaReconciliationWorker NewWorker(InMemoryPaymentLedgerStore ledger, SettleClaimHandler orchestrator, TimeProvider time, int minAgeSeconds = 60)
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Reconciliation:Enabled"] = "true",
            ["Reconciliation:IntervalSeconds"] = "300",
            ["Reconciliation:MinAgeSeconds"] = minAgeSeconds.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["Reconciliation:BatchSize"] = "100"
        }).Build();

        return new SagaReconciliationWorker(ledger, orchestrator, config, time, NullLogger<SagaReconciliationWorker>.Instance);
    }

    private sealed class ConfigurableGateway : IClearinghouseGateway
    {
        public ClearinghouseSettlementStatus Status { get; set; } = ClearinghouseSettlementStatus.Unknown;
        public int SettleCalls;
        public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct)
        {
            Interlocked.Increment(ref SettleCalls);
            return Task.FromResult(true);
        }
        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct)
            => Task.FromResult(new ClearinghouseStatusResult(Status));
    }

    private sealed class ThrowingStatusGateway : IClearinghouseGateway
    {
        public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct) => Task.FromResult(true);
        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct)
            => throw new HttpRequestException("boom");
    }

    private sealed class ManualTimeProvider : TimeProvider
    {
        private DateTimeOffset _now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        public override DateTimeOffset GetUtcNow() => _now;
    }
}
