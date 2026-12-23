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

    public Task<IngestDlqReplayResult> TryReplayAsync(
        Guid tenantId,
        Guid deadLetterId,
        string replayTraceId,
        DateTimeOffset replayedAtUtc,
        Func<IngestDeadLetterFrame, CancellationToken, Task<(bool Success, string? Error)>> replayAsync,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(replayAsync);

        IngestDeadLetterFrame? frame;
        lock (_lock)
        {
            frame = _frames.FirstOrDefault(f => f.DeadLetterId == deadLetterId);
        }

        if (frame is null)
            return Task.FromResult(new IngestDlqReplayResult(IngestDlqReplayOutcome.NotFound, null));

        if (frame.TenantId != tenantId)
            return Task.FromResult(new IngestDlqReplayResult(IngestDlqReplayOutcome.TenantMismatch, null));

        if (frame.Status == IngestDeadLetterStatus.Replayed)
            return Task.FromResult(new IngestDlqReplayResult(IngestDlqReplayOutcome.AlreadyReplayed, frame));

        if (frame.IsPayloadTruncated)
            return Task.FromResult(new IngestDlqReplayResult(IngestDlqReplayOutcome.TruncatedPayload, frame, "Stored payload is truncated; automated replay is not safe."));

        return ReplayInternalAsync(tenantId, deadLetterId, replayTraceId, replayedAtUtc, replayAsync, ct);
    }

    private async Task<IngestDlqReplayResult> ReplayInternalAsync(
        Guid tenantId,
        Guid deadLetterId,
        string replayTraceId,
        DateTimeOffset replayedAtUtc,
        Func<IngestDeadLetterFrame, CancellationToken, Task<(bool Success, string? Error)>> replayAsync,
        CancellationToken ct)
    {
        IngestDeadLetterFrame snapshot;
        lock (_lock)
        {
            int index = _frames.FindIndex(f => f.DeadLetterId == deadLetterId && f.TenantId == tenantId);
            if (index < 0) return new IngestDlqReplayResult(IngestDlqReplayOutcome.NotFound, null);
            snapshot = _frames[index];
            if (snapshot.Status == IngestDeadLetterStatus.Replayed)
                return new IngestDlqReplayResult(IngestDlqReplayOutcome.AlreadyReplayed, snapshot);
        }

        (bool success, string? error) = await replayAsync(snapshot, ct).ConfigureAwait(false);
        if (!success)
        {
            return new IngestDlqReplayResult(IngestDlqReplayOutcome.InvalidPayload, snapshot, error ?? "Payload is invalid.");
        }

        lock (_lock)
        {
            int index = _frames.FindIndex(f => f.DeadLetterId == deadLetterId && f.TenantId == tenantId);
            if (index < 0) return new IngestDlqReplayResult(IngestDlqReplayOutcome.NotFound, null);
            IngestDeadLetterFrame current = _frames[index];
            if (current.Status == IngestDeadLetterStatus.Replayed)
                return new IngestDlqReplayResult(IngestDlqReplayOutcome.AlreadyReplayed, current);

            IngestDeadLetterFrame updated = current with
            {
                Status = IngestDeadLetterStatus.Replayed,
                ReplayedAtUtc = replayedAtUtc,
                ReplayTraceId = replayTraceId,
                ReplayCount = current.ReplayCount + 1
            };
            _frames[index] = updated;
            return new IngestDlqReplayResult(IngestDlqReplayOutcome.Replayed, updated);
        }
    }
}
