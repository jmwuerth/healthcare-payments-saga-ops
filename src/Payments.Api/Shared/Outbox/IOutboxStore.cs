namespace Payments.Api.Outbox;

/// <summary>
/// A single at-least-once event awaiting relay. <see cref="LockedUntil"/> is the lease/fencing token:
/// a completion or failure is only accepted while it still owns the lease, so a stalled worker that
/// wakes up after its lease expired cannot overwrite the row a healthy worker has since reclaimed.
/// </summary>
public sealed record OutboxMessage(
    Guid MessageId,
    Guid TenantId,
    Guid ClaimId,
    string EventType,
    string Payload,
    string TraceId,
    DateTimeOffset CreatedAt,
    DateTimeOffset? LockedUntil,
    DateTimeOffset? ProcessedAt,
    int AttemptCount,
    string? LastError);

public interface IOutboxStore
{
    Task<OutboxMessage> EnqueueAsync(
        Guid tenantId,
        Guid claimId,
        string eventType,
        string payload,
        string traceId,
        CancellationToken ct);

    Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(int maxMessages, TimeSpan lease, CancellationToken ct);

    Task<bool> CompleteAsync(Guid messageId, DateTimeOffset lease, CancellationToken ct);

    Task<bool> FailAsync(Guid messageId, DateTimeOffset lease, string failureReason, CancellationToken ct);

    /// <summary>Returns all messages, or only the supplied tenant's messages when scoped.</summary>
    IReadOnlyList<OutboxMessage> Snapshot(Guid? tenantId = null);
}

/// <summary>
/// In-memory outbox that models the production SQL contract: filtered claim of unprocessed rows,
/// a time-boxed lease, and fencing-token completion. The T-SQL equivalent is
/// <c>WITH (UPDLOCK, READPAST, ROWLOCK)</c> plus <c>WHERE MessageId = @Id AND LockedUntilUtc = @Lease</c>.
/// </summary>
public sealed class InMemoryOutboxStore(TimeProvider timeProvider) : IOutboxStore
{
    public const int MaxAttempts = 5;

    private readonly Lock _lock = new();
    private readonly Dictionary<Guid, OutboxMessage> _messages = [];

    public Task<OutboxMessage> EnqueueAsync(
        Guid tenantId,
        Guid claimId,
        string eventType,
        string payload,
        string traceId,
        CancellationToken ct)
    {
        var message = new OutboxMessage(
            MessageId: Guid.NewGuid(),
            TenantId: tenantId,
            ClaimId: claimId,
            EventType: eventType,
            Payload: payload,
            TraceId: traceId,
            CreatedAt: timeProvider.GetUtcNow(),
            LockedUntil: null,
            ProcessedAt: null,
            AttemptCount: 0,
            LastError: null);

        lock (_lock)
        {
            _messages[message.MessageId] = message;
        }

        return Task.FromResult(message);
    }

    public Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(int maxMessages, TimeSpan lease, CancellationToken ct)
    {
        DateTimeOffset now = timeProvider.GetUtcNow();
        DateTimeOffset lockedUntil = now + lease;

        lock (_lock)
        {
            List<OutboxMessage> claimed = _messages.Values
                .Where(m => m.ProcessedAt is null)
                .Where(m => m.AttemptCount < MaxAttempts)
                .Where(m => m.LockedUntil is null || m.LockedUntil <= now)
                .OrderBy(m => m.CreatedAt)
                .Take(maxMessages)
                .Select(m => m with
                {
                    LockedUntil = lockedUntil,
                    AttemptCount = m.AttemptCount + 1
                })
                .ToList();

            foreach (OutboxMessage message in claimed)
            {
                _messages[message.MessageId] = message;
            }

            return Task.FromResult<IReadOnlyList<OutboxMessage>>(claimed);
        }
    }

    public Task<bool> CompleteAsync(Guid messageId, DateTimeOffset lease, CancellationToken ct)
    {
        lock (_lock)
        {
            if (!_messages.TryGetValue(messageId, out OutboxMessage? message)) return Task.FromResult(false);

            // Fencing token mismatch: another worker reclaimed this row after our lease expired.
            if (message.ProcessedAt is not null || message.LockedUntil != lease) return Task.FromResult(false);

            _messages[messageId] = message with { ProcessedAt = timeProvider.GetUtcNow(), LockedUntil = null };
            return Task.FromResult(true);
        }
    }

    public Task<bool> FailAsync(Guid messageId, DateTimeOffset lease, string failureReason, CancellationToken ct)
    {
        lock (_lock)
        {
            if (!_messages.TryGetValue(messageId, out OutboxMessage? message)) return Task.FromResult(false);
            if (message.ProcessedAt is not null || message.LockedUntil != lease) return Task.FromResult(false);

            // Once AttemptCount reaches the cap the row is dead-lettered: it is never claimed again.
            _messages[messageId] = message with { LockedUntil = null, LastError = failureReason };
            return Task.FromResult(true);
        }
    }

    public IReadOnlyList<OutboxMessage> Snapshot(Guid? tenantId = null)
    {
        lock (_lock)
        {
            return _messages.Values
                .Where(m => tenantId is null || m.TenantId == tenantId)
                .OrderBy(m => m.CreatedAt)
                .ToList();
        }
    }
}
