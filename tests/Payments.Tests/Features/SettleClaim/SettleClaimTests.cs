// xUnit Quality Gates (Concurrency Invariants, Saga Compensation & AI Guardrails)
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging.Abstractions;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.SettleClaim;
using Payments.Api.IngestDeadLetter;
using Payments.Api.Ledger;
using Payments.Api.Outbox;
using Xunit;

namespace Payments.Tests;

public sealed class PaymentSagaAndPipelineTests
{
    [Fact]
    public async Task ConcurrentReservations_ShouldNeverOverdrawPayerBalance()
    {
        var store = new InMemoryPaymentLedgerStore();
        var payerId = Guid.NewGuid();
        store.SeedPayerBalance(TestTenant.Default, payerId, 1000m); // Only enough for 10 claims of $100

        var orchestrator = new SettleClaimHandler(
            store,
            new AlwaysApproveClearinghouse(),
            new InMemoryOutboxStore(TimeProvider.System),
            NullLogger<SettleClaimHandler>.Instance);

        // Fire 25 concurrent claims of $100 each against a $1,000 balance
        var tasks = Enumerable.Range(0, 25).Select(i =>
            orchestrator.ExecuteAsync(
                new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 100m, $"trace-{i}"),
                CancellationToken.None));

        var results = await Task.WhenAll(tasks);

        Assert.Equal(10, results.Count(r => r.State == SagaState.Settled));
        Assert.Equal(15, results.Count(r => r.State == SagaState.Compensated));
        Assert.Equal(0m, store.GetBalance(TestTenant.Default, payerId));
    }

    [Fact]
    public async Task ClearinghouseFailure_ShouldTriggerCompensatingRefund()
    {
        var store = new InMemoryPaymentLedgerStore();
        var payerId = Guid.NewGuid();
        store.SeedPayerBalance(TestTenant.Default, payerId, 5000m);

        var orchestrator = new SettleClaimHandler(
            store,
            new AlwaysRejectClearinghouse(),
            new InMemoryOutboxStore(TimeProvider.System),
            NullLogger<SettleClaimHandler>.Instance);

        var result = await orchestrator.ExecuteAsync(
            new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 1500m, "trace-comp-1"),
            CancellationToken.None);

        Assert.Equal(SagaState.Compensated, result.State);
        Assert.Equal(5000m, store.GetBalance(TestTenant.Default, payerId)); // Funds fully restored
    }

    [Fact]
    public async Task PipelineIngestor_ShouldStreamAndParseNdjsonIntoBoundedChannel()
    {
        var channel = Channel.CreateBounded<ClaimPaymentCommand>(100);
        var ingestor = new ClaimStreamIngestor(
            channel.Writer,
            new InMemoryIngestDeadLetterStore(),
            TimeProvider.System,
            NullLogger<ClaimStreamIngestor>.Instance);

        var ndjson = new StringBuilder()
            .AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"{{\"claimId\":\"{Guid.NewGuid()}\",\"payerId\":\"{Guid.NewGuid()}\",\"providerNpi\":\"1234567890\",\"amount\":250.50}}")
            .AppendLine(System.Globalization.CultureInfo.InvariantCulture, $"{{\"claimId\":\"{Guid.NewGuid()}\",\"payerId\":\"{Guid.NewGuid()}\",\"providerNpi\":\"0987654321\",\"amount\":900.00}}")
            .ToString();

        await using var stream = new MemoryStream(Encoding.UTF8.GetBytes(ndjson));
        IngestResult result = await ingestor.IngestStreamAsync(stream, TestTenant.Default, CancellationToken.None);

        Assert.Equal(2, result.Queued);
        Assert.Equal(0, result.Rejected);
        Assert.True(channel.Reader.TryRead(out var first));
        Assert.Equal(250.50m, first.Amount);
    }

    [Fact]
    public async Task SettledReplay_ShouldReturnExistingRecordWithoutSecondClearinghouseCall()
    {
        var store = new InMemoryPaymentLedgerStore();
        var payerId = Guid.NewGuid();
        store.SeedPayerBalance(TestTenant.Default, payerId, 5000m);

        var clearinghouse = new CountingClearinghouse();
        var orchestrator = new SettleClaimHandler(
            store,
            clearinghouse,
            new InMemoryOutboxStore(TimeProvider.System),
            NullLogger<SettleClaimHandler>.Instance);

        var cmd = new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 1500m, "trace-replay-1");

        var first = await orchestrator.ExecuteAsync(cmd, CancellationToken.None);
        var replay = await orchestrator.ExecuteAsync(cmd, CancellationToken.None);

        Assert.Equal(SagaState.Settled, first.State);
        Assert.Equal(SagaState.Settled, replay.State);
        Assert.Equal(first.SagaId, replay.SagaId);
        Assert.Equal(first, replay);
        Assert.Equal(1, clearinghouse.CallCount); // No second ACH settlement on replay
        Assert.Equal(3500m, store.GetBalance(TestTenant.Default, payerId)); // Funds deducted exactly once
    }

    [Fact]
    public async Task RetryAfterCompensated_ShouldReserveAgainAndSettle()
    {
        var store = new InMemoryPaymentLedgerStore();
        var payerId = Guid.NewGuid();
        store.SeedPayerBalance(TestTenant.Default, payerId, 1000m);

        var clearinghouse = new FailOnceThenApproveClearinghouse();
        var orchestrator = new SettleClaimHandler(
            store,
            clearinghouse,
            new InMemoryOutboxStore(TimeProvider.System),
            NullLogger<SettleClaimHandler>.Instance);

        var cmd = new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 400m, "trace-retry-1");

        var first = await orchestrator.ExecuteAsync(cmd, CancellationToken.None);

        Assert.Equal(SagaState.Compensated, first.State);
        Assert.Equal(SagaState.Compensated, store.GetSagaState(first.SagaId));
        Assert.Equal(1000m, store.GetBalance(TestTenant.Default, payerId)); // Compensation restored the reservation

        var retry = await orchestrator.ExecuteAsync(cmd, CancellationToken.None);

        Assert.Equal(SagaState.Settled, retry.State);
        Assert.NotEqual(first.SagaId, retry.SagaId); // Fresh reservation, not the compensated saga
        Assert.Equal(SagaState.Settled, store.GetSagaState(retry.SagaId));
        Assert.Equal(600m, store.GetBalance(TestTenant.Default, payerId));
        Assert.Equal(2, clearinghouse.CallCount);
    }

    [Fact]
    public async Task DuplicateClaim_ShouldBeRejectedWhileReservationIsInFlight()
    {
        var store = new InMemoryPaymentLedgerStore();
        var payerId = Guid.NewGuid();
        store.SeedPayerBalance(TestTenant.Default, payerId, 1000m);

        var cmd = new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 250m, "trace-inflight-1");

        var first = await store.TryReserveFundsAsync(cmd, CancellationToken.None);
        var duplicate = await store.TryReserveFundsAsync(cmd, CancellationToken.None);

        Assert.True(first.Success);
        Assert.Equal(SagaState.Reserved, first.CurrentState);
        Assert.False(duplicate.Success);
        Assert.Equal(first.SagaId, duplicate.SagaId);
        Assert.Equal(SagaState.Reserved, duplicate.CurrentState);
        Assert.Equal("Settlement already in progress for ClaimId", duplicate.Error);
        Assert.Equal(750m, store.GetBalance(TestTenant.Default, payerId)); // Only the first reservation deducted funds
    }

    private sealed class AlwaysApproveClearinghouse : IClearinghouseGateway
    {
        public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct) => Task.FromResult(true);
        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct) =>
            Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Settled));
    }

    private sealed class AlwaysRejectClearinghouse : IClearinghouseGateway
    {
        public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct) => Task.FromResult(false);
        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct) =>
            Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Failed));
    }

    private sealed class CountingClearinghouse : IClearinghouseGateway
    {
        private int _callCount;

        public int CallCount => Volatile.Read(ref _callCount);

        public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct)
        {
            Interlocked.Increment(ref _callCount);
            return Task.FromResult(true);
        }
        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct) =>
            Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Settled));
    }

    private sealed class FailOnceThenApproveClearinghouse : IClearinghouseGateway
    {
        private int _callCount;

        public int CallCount => Volatile.Read(ref _callCount);

        public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct)
            => Task.FromResult(Interlocked.Increment(ref _callCount) > 1);
        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct) =>
            Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Unknown));
    }
}
