using Payments.Api.Features.IngestClaimBatch;

namespace Payments.Api.Ledger;

public interface IPaymentLedgerStore
{
    Task<(bool Success, Guid SagaId, SagaState CurrentState, string? Error)> TryReserveFundsAsync(ClaimPaymentCommand cmd, CancellationToken ct);
    Task CompensateReservationAsync(Guid tenantId, Guid sagaId, Guid payerId, decimal amount, string? reason, bool isTransient, CancellationToken ct);
    Task MarkSettledAsync(SagaExecutionRecord record, CancellationToken ct);
    Task<bool> TryMarkSettledByReconciliationAsync(SagaExecutionRecord record, CancellationToken ct);
    Task<SagaExecutionRecord?> GetSettledRecordAsync(Guid tenantId, Guid sagaId, CancellationToken ct);
    Task<SagaExecutionRecord?> GetSagaRecordAsync(Guid tenantId, Guid sagaId, CancellationToken ct);
    Task<IReadOnlyList<ReservedSagaCandidate>> GetStaleReservedSagasAsync(TimeSpan minAge, int maxCount, CancellationToken ct);
    decimal GetBalance(Guid tenantId, Guid payerId);
    void SeedPayerBalance(Guid tenantId, Guid payerId, decimal balance);
}

