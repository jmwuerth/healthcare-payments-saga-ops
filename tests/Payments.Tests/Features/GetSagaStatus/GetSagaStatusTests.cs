using Microsoft.Extensions.Logging.Abstractions;
using Payments.Api.Outbox;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Ledger;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Clearinghouse;
using Xunit;

namespace Payments.Tests;

public sealed class SagaReadModelTests
{
    [Fact]
    public async Task SettledSaga_ShouldBeReadableAndEmitReservedThenSettledEvents()
    {
        var store = new InMemoryPaymentLedgerStore();
        var payerId = Guid.NewGuid();
        store.SeedPayerBalance(TestTenant.Default, payerId, 1_000m);

        var outbox = new InMemoryOutboxStore(TimeProvider.System);
        var orchestrator = new SettleClaimHandler(
            store,
            new ApproveGateway(),
            outbox,
            NullLogger<SettleClaimHandler>.Instance);

        SagaExecutionRecord result = await orchestrator.ExecuteAsync(
            new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 100m, "trace-read-1"),
            CancellationToken.None);

        SagaExecutionRecord? record = await store.GetSagaRecordAsync(TestTenant.Default, result.SagaId, CancellationToken.None);

        Assert.NotNull(record);
        Assert.Equal(SagaState.Settled, record.State);
        Assert.Equal(100m, record.Amount);
        Assert.Equal(900m, store.GetBalance(TestTenant.Default, payerId));

        IReadOnlyList<OutboxMessage> events = outbox.Snapshot();
        Assert.Equal(2, events.Count);
        Assert.Contains(events, e => e.EventType == SettleClaimHandler.FundsReservedEvent);
        Assert.Contains(events, e => e.EventType == SettleClaimHandler.SettledEvent);
    }

    [Fact]
    public async Task CompensatedSaga_ShouldExposeTheReasonAndRestoreTheBalance()
    {
        var store = new InMemoryPaymentLedgerStore();
        var payerId = Guid.NewGuid();
        store.SeedPayerBalance(TestTenant.Default, payerId, 1_000m);

        var outbox = new InMemoryOutboxStore(TimeProvider.System);
        var orchestrator = new SettleClaimHandler(
            store,
            new RejectGateway(),
            outbox,
            NullLogger<SettleClaimHandler>.Instance);

        SagaExecutionRecord result = await orchestrator.ExecuteAsync(
            new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 400m, "trace-read-2"),
            CancellationToken.None);

        SagaExecutionRecord? record = await store.GetSagaRecordAsync(TestTenant.Default, result.SagaId, CancellationToken.None);

        Assert.NotNull(record);
        Assert.Equal(SagaState.Compensated, record.State);
        Assert.False(record.IsTransient);
        Assert.False(string.IsNullOrWhiteSpace(record.FailureReason));
        Assert.Equal(1_000m, store.GetBalance(TestTenant.Default, payerId));

        IReadOnlyList<OutboxMessage> events = outbox.Snapshot();
        Assert.Contains(events, e => e.EventType == SettleClaimHandler.CompensatedEvent);
    }

    [Fact]
    public async Task UnknownSaga_ShouldReturnNull()
    {
        var store = new InMemoryPaymentLedgerStore();

        Assert.Null(await store.GetSagaRecordAsync(TestTenant.Default, Guid.NewGuid(), CancellationToken.None));
    }

    private sealed class ApproveGateway : IClearinghouseGateway
    {
        public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct) =>
            Task.FromResult(true);
        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct) =>
            Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Settled));
    }

    private sealed class RejectGateway : IClearinghouseGateway
    {
        public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct) =>
            Task.FromResult(false);
        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct) =>
            Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Failed));
    }
}
