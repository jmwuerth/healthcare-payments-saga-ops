using System.Collections.Concurrent;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Ledger;

namespace Payments.Api.Clearinghouse;

using Payments.Api.Features.Demo;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Observability;

/// <summary>
/// Deterministic in-process ACH simulator used for local runs and tests, and as the
/// fallback whenever no live clearinghouse endpoint is configured.
/// NPIs starting with 999 simulate an ACH rejection.
/// Also tracks settlement status so reconciliation can be demonstrated deterministically.
/// </summary>
public sealed class SimulatedClearinghouseGateway : IClearinghouseGateway
{
    private readonly ConcurrentDictionary<(Guid TenantId, Guid SagaId), ClearinghouseSettlementStatus> _statusBySagaId = new();
    private readonly ConcurrentDictionary<(Guid TenantId, Guid ClaimId), ClearinghouseSettlementStatus> _statusByClaimId = new();

    public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct)
    {
        bool settled = !providerNpi.StartsWith("999", StringComparison.Ordinal);
        // Saga id is globally unique; tenant binding is applied by status lookup/set hooks.
        return Task.FromResult(settled);
    }

    public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct)
    {
        if (_statusBySagaId.TryGetValue((tenantId, sagaId), out var bySaga))
            return Task.FromResult(new ClearinghouseStatusResult(bySaga));

        if (_statusByClaimId.TryGetValue((tenantId, claimId), out var byClaim))
            return Task.FromResult(new ClearinghouseStatusResult(byClaim));

        return Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.NotFound));
    }

    /// <summary>Demo/test hook: force a known clearinghouse status for a saga/claim.</summary>
    public void SetStatus(Guid tenantId, Guid sagaId, Guid claimId, ClearinghouseSettlementStatus status)
    {
        _statusBySagaId[(tenantId, sagaId)] = status;
        _statusByClaimId[(tenantId, claimId)] = status;
    }
}
