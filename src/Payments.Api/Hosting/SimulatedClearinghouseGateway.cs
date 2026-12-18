using System.Collections.Concurrent;
using Payments.Api.Sagas;

namespace Payments.Api.Hosting;

/// <summary>
/// Deterministic in-process ACH simulator used for local runs and tests, and as the
/// fallback whenever no live clearinghouse endpoint is configured.
/// NPIs starting with 999 simulate an ACH rejection.
/// Also tracks settlement status so reconciliation can be demonstrated deterministically.
/// </summary>
public sealed class SimulatedClearinghouseGateway : IClearinghouseGateway
{
    private readonly ConcurrentDictionary<Guid, ClearinghouseSettlementStatus> _statusBySagaId = new();
    private readonly ConcurrentDictionary<Guid, ClearinghouseSettlementStatus> _statusByClaimId = new();

    public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct)
    {
        bool settled = !providerNpi.StartsWith("999", StringComparison.Ordinal);
        var status = settled ? ClearinghouseSettlementStatus.Settled : ClearinghouseSettlementStatus.Failed;
        _statusBySagaId[sagaId] = status;
        return Task.FromResult(settled);
    }

    public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid sagaId, Guid claimId, CancellationToken ct)
    {
        if (_statusBySagaId.TryGetValue(sagaId, out var bySaga))
            return Task.FromResult(new ClearinghouseStatusResult(bySaga));

        if (_statusByClaimId.TryGetValue(claimId, out var byClaim))
            return Task.FromResult(new ClearinghouseStatusResult(byClaim));

        return Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.NotFound));
    }

    /// <summary>Demo/test hook: force a known clearinghouse status for a saga/claim.</summary>
    public void SetStatus(Guid sagaId, Guid claimId, ClearinghouseSettlementStatus status)
    {
        _statusBySagaId[sagaId] = status;
        _statusByClaimId[claimId] = status;
    }
}
