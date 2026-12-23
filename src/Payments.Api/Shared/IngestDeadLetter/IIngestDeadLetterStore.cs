using System.Security.Cryptography;

namespace Payments.Api.IngestDeadLetter;

public enum IngestDeadLetterStatus
{
    Quarantined = 0,
    Replayed = 1
}

public sealed record IngestDeadLetterFrame(
    Guid DeadLetterId,
    Guid TenantId,
    string TraceId,
    string FailureReason,
    string ExceptionType,
    string? ErrorMessage,
    long ByteLength,
    byte[] Payload,
    string PayloadHash,
    bool IsPayloadTruncated,
    IngestDeadLetterStatus Status,
    DateTimeOffset QuarantinedAtUtc,
    DateTimeOffset? ReplayedAtUtc = null,
    string? ReplayTraceId = null,
    int ReplayCount = 0);

public static class IngestDeadLetterFrameFactory
{
    public const int MaxPayloadBytes = 64 * 1024;

    public static IngestDeadLetterFrame Create(
        Guid tenantId,
        string traceId,
        string failureReason,
        Exception? exception,
        ReadOnlySpan<byte> payload,
        DateTimeOffset quarantinedAtUtc)
    {
        bool truncated = payload.Length > MaxPayloadBytes;
        ReadOnlySpan<byte> bounded = truncated ? payload[..MaxPayloadBytes] : payload;
        byte[] payloadCopy = bounded.ToArray();
        string hash = Convert.ToHexString(SHA256.HashData(payload));

        return new IngestDeadLetterFrame(
            DeadLetterId: Guid.NewGuid(),
            TenantId: tenantId,
            TraceId: traceId,
            FailureReason: failureReason,
            ExceptionType: exception?.GetType().Name ?? string.Empty,
            ErrorMessage: Truncate(exception?.Message, 1000),
            ByteLength: payload.Length,
            Payload: payloadCopy,
            PayloadHash: hash,
            IsPayloadTruncated: truncated,
            Status: IngestDeadLetterStatus.Quarantined,
            QuarantinedAtUtc: quarantinedAtUtc);
    }

    private static string? Truncate(string? value, int maxLength)
    {
        if (string.IsNullOrEmpty(value)) return value;
        return value.Length <= maxLength ? value : value[..maxLength];
    }
}

public enum IngestDlqReplayOutcome
{
    Replayed,
    AlreadyReplayed,
    NotFound,
    TenantMismatch,
    TruncatedPayload,
    InvalidPayload
}

public sealed record IngestDlqReplayResult(
    IngestDlqReplayOutcome Outcome,
    IngestDeadLetterFrame? Frame,
    string? ValidationError = null);

public interface IIngestDeadLetterStore
{
    Task<IngestDeadLetterFrame> SaveAsync(IngestDeadLetterFrame frame, CancellationToken ct);

    IReadOnlyList<IngestDeadLetterFrame> Snapshot(Guid? tenantId = null);

    Task<IngestDlqReplayResult> TryReplayAsync(
        Guid tenantId,
        Guid deadLetterId,
        string replayTraceId,
        DateTimeOffset replayedAtUtc,
        Func<IngestDeadLetterFrame, CancellationToken, Task<(bool Success, string? Error)>> replayAsync,
        CancellationToken ct);
}
