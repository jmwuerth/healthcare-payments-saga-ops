namespace Payments.Api.Clearinghouse;

public interface IClearinghouseGateway
{
    Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct);
    Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct);
}

public enum ClearinghouseSettlementStatus
{
    Settled = 0,
    Failed = 1,
    NotFound = 2,
    Pending = 3,
    Unknown = 4
}

public sealed record ClearinghouseStatusResult(ClearinghouseSettlementStatus Status, string? Reference = null);
