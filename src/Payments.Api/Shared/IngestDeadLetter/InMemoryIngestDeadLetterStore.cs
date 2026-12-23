namespace Payments.Api.IngestDeadLetter;

/// <summary>
/// In-memory DLQ for local dev/tests. Mirrors the durable SQL contract: quarantined frames are
/// retained for inspection and never silently dropped. Tenant scoping is enforced in reads.
/// </summary>
public sealed class InMemoryIngestDeadLetterStore : IIngestDeadLetterStore
{
    private readonly Lock _lock = new();
    private readonly List<IngestDeadLetterFrame> _frames = [];

    public Task<IngestDeadLetterFrame> SaveAsync(IngestDeadLetterFrame frame, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(frame);
        lock (_lock)
        {
            _frames.Add(frame);
        }

        return Task.FromResult(frame);
    }

    public IReadOnlyList<IngestDeadLetterFrame> Snapshot(Guid? tenantId = null)
    {
        lock (_lock)
        {
            return _frames
                .Where(f => tenantId is null || f.TenantId == tenantId)
                .OrderByDescending(f => f.QuarantinedAtUtc)
                .ToList();
        }
    }
}
