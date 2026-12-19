namespace Payments.Api.Ledger;

public enum SagaState { Reserved = 1, Settled = 2, Compensated = 3 }

public readonly record struct ClaimTenantKey(Guid TenantId, Guid ClaimId);
public readonly record struct TenantPayerKey(Guid TenantId, Guid PayerId);

public sealed record SagaExecutionRecord(
    Guid TenantId,
    Guid SagaId,
    Guid ClaimId,
    decimal Amount,
    SagaState State,
    string TraceId,
    string? FailureReason = null,
    bool IsTransient = false);

public sealed record ReservedSagaCandidate(
    Guid TenantId,
    Guid SagaId,
    Guid ClaimId,
    Guid PayerId,
    string ProviderNpi,
    decimal Amount,
    string TraceId,
    DateTimeOffset ReservedAtUtc);
