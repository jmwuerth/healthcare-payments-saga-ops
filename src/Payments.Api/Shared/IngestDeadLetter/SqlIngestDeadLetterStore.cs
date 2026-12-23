using System.Data;
using Microsoft.Data.SqlClient;
using Payments.Api.Ledger;

namespace Payments.Api.IngestDeadLetter;

/// <summary>
/// Durable SQL DLQ for malformed ingest frames. Writes are explicit and throws on failure so
/// unprocessable claims are never silently dropped.
/// </summary>
public sealed class SqlIngestDeadLetterStore(SqlConnectionFactory factory) : IIngestDeadLetterStore
{
    public async Task<IngestDeadLetterFrame> SaveAsync(IngestDeadLetterFrame frame, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(frame);

        await using SqlConnection conn = factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO dbo.IngestDeadLetterFrames
                (DeadLetterId, TenantId, TraceId, FailureReason, ExceptionType, ErrorMessage,
                 ByteLength, Payload, PayloadHash, IsPayloadTruncated, Status, QuarantinedAtUtc,
                 ReplayedAtUtc, ReplayTraceId, ReplayCount)
            VALUES
                (@DeadLetterId, @TenantId, @TraceId, @FailureReason, @ExceptionType, @ErrorMessage,
                 @ByteLength, @Payload, @PayloadHash, @IsPayloadTruncated, @Status, @QuarantinedAtUtc,
                 @ReplayedAtUtc, @ReplayTraceId, @ReplayCount);
            """;
        cmd.Parameters.Add(new SqlParameter("@DeadLetterId", SqlDbType.UniqueIdentifier) { Value = frame.DeadLetterId });
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = frame.TenantId });
        cmd.Parameters.Add(new SqlParameter("@TraceId", SqlDbType.VarChar, 64) { Value = frame.TraceId });
        cmd.Parameters.Add(new SqlParameter("@FailureReason", SqlDbType.NVarChar, 200) { Value = frame.FailureReason });
        cmd.Parameters.Add(new SqlParameter("@ExceptionType", SqlDbType.NVarChar, 200) { Value = frame.ExceptionType ?? string.Empty });
        cmd.Parameters.Add(new SqlParameter("@ErrorMessage", SqlDbType.NVarChar, 1000) { Value = (object?)frame.ErrorMessage ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@ByteLength", SqlDbType.BigInt) { Value = frame.ByteLength });
        cmd.Parameters.Add(new SqlParameter("@Payload", SqlDbType.VarBinary, -1) { Value = frame.Payload });
        cmd.Parameters.Add(new SqlParameter("@PayloadHash", SqlDbType.Char, 64) { Value = frame.PayloadHash });
        cmd.Parameters.Add(new SqlParameter("@IsPayloadTruncated", SqlDbType.Bit) { Value = frame.IsPayloadTruncated });
        cmd.Parameters.Add(new SqlParameter("@Status", SqlDbType.TinyInt) { Value = (byte)frame.Status });
        cmd.Parameters.Add(new SqlParameter("@QuarantinedAtUtc", SqlDbType.DateTime2) { Scale = 3, Value = frame.QuarantinedAtUtc.UtcDateTime });
        cmd.Parameters.Add(new SqlParameter("@ReplayedAtUtc", SqlDbType.DateTimeOffset) { Scale = 3, Value = (object?)frame.ReplayedAtUtc ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@ReplayTraceId", SqlDbType.NVarChar, 64) { Value = (object?)frame.ReplayTraceId ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@ReplayCount", SqlDbType.Int) { Value = frame.ReplayCount });

        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return frame;
    }

    public IReadOnlyList<IngestDeadLetterFrame> Snapshot(Guid? tenantId = null)
    {
        using SqlConnection conn = factory.Create();
        conn.Open();
        using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT DeadLetterId, TenantId, TraceId, FailureReason, ExceptionType, ErrorMessage,
                   ByteLength, Payload, PayloadHash, IsPayloadTruncated, Status, QuarantinedAtUtc,
                   ReplayedAtUtc, ReplayTraceId, ReplayCount
            FROM dbo.IngestDeadLetterFrames
            WHERE (@TenantId IS NULL OR TenantId = @TenantId)
            ORDER BY QuarantinedAtUtc DESC;
            """;
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = (object?)tenantId ?? DBNull.Value });

        var list = new List<IngestDeadLetterFrame>();
        using SqlDataReader reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            list.Add(ReadFrame(reader));
        }

        return list;
    }

    public async Task<IngestDlqReplayResult> TryReplayAsync(
        Guid tenantId,
        Guid deadLetterId,
        string replayTraceId,
        DateTimeOffset replayedAtUtc,
        Func<IngestDeadLetterFrame, CancellationToken, Task<(bool Success, string? Error)>> replayAsync,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(replayAsync);

        IngestDeadLetterFrame? frame = await GetByIdAsync(deadLetterId, ct).ConfigureAwait(false);
        if (frame is null)
            return new IngestDlqReplayResult(IngestDlqReplayOutcome.NotFound, null);
        if (frame.TenantId != tenantId)
            return new IngestDlqReplayResult(IngestDlqReplayOutcome.TenantMismatch, null);
        if (frame.Status == IngestDeadLetterStatus.Replayed)
            return new IngestDlqReplayResult(IngestDlqReplayOutcome.AlreadyReplayed, frame);
        if (frame.IsPayloadTruncated)
            return new IngestDlqReplayResult(IngestDlqReplayOutcome.TruncatedPayload, frame, "Stored payload is truncated; automated replay is not safe.");

        (bool success, string? error) = await replayAsync(frame, ct).ConfigureAwait(false);
        if (!success)
        {
            return new IngestDlqReplayResult(IngestDlqReplayOutcome.InvalidPayload, frame, error ?? "Payload is invalid.");
        }

        await using SqlConnection conn = factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        // Atomic optimistic concurrency: only one concurrent replayer can transition a quarantined row.
        cmd.CommandText = """
            UPDATE dbo.IngestDeadLetterFrames
            SET Status = @ReplayedStatus,
                ReplayedAtUtc = @ReplayedAtUtc,
                ReplayTraceId = @ReplayTraceId,
                ReplayCount = ReplayCount + 1
            WHERE DeadLetterId = @DeadLetterId
              AND TenantId = @TenantId
              AND Status = @QuarantinedStatus;
            """;
        cmd.Parameters.Add(new SqlParameter("@ReplayedStatus", SqlDbType.TinyInt) { Value = (byte)IngestDeadLetterStatus.Replayed });
        cmd.Parameters.Add(new SqlParameter("@ReplayedAtUtc", SqlDbType.DateTimeOffset) { Scale = 3, Value = replayedAtUtc });
        cmd.Parameters.Add(new SqlParameter("@ReplayTraceId", SqlDbType.NVarChar, 64) { Value = replayTraceId });
        cmd.Parameters.Add(new SqlParameter("@DeadLetterId", SqlDbType.UniqueIdentifier) { Value = deadLetterId });
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = tenantId });
        cmd.Parameters.Add(new SqlParameter("@QuarantinedStatus", SqlDbType.TinyInt) { Value = (byte)IngestDeadLetterStatus.Quarantined });

        int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        IngestDeadLetterFrame? current = await GetByIdAsync(deadLetterId, ct).ConfigureAwait(false);
        if (affected > 0 && current is not null)
            return new IngestDlqReplayResult(IngestDlqReplayOutcome.Replayed, current);

        if (current is not null && current.TenantId == tenantId && current.Status == IngestDeadLetterStatus.Replayed)
            return new IngestDlqReplayResult(IngestDlqReplayOutcome.AlreadyReplayed, current);

        return new IngestDlqReplayResult(IngestDlqReplayOutcome.NotFound, null);
    }

    private async Task<IngestDeadLetterFrame?> GetByIdAsync(Guid deadLetterId, CancellationToken ct)
    {
        await using SqlConnection conn = factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT DeadLetterId, TenantId, TraceId, FailureReason, ExceptionType, ErrorMessage,
                   ByteLength, Payload, PayloadHash, IsPayloadTruncated, Status, QuarantinedAtUtc,
                   ReplayedAtUtc, ReplayTraceId, ReplayCount
            FROM dbo.IngestDeadLetterFrames
            WHERE DeadLetterId = @DeadLetterId;
            """;
        cmd.Parameters.Add(new SqlParameter("@DeadLetterId", SqlDbType.UniqueIdentifier) { Value = deadLetterId });
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadFrame(reader) : null;
    }

    private static IngestDeadLetterFrame ReadFrame(SqlDataReader reader)
    {
        return new IngestDeadLetterFrame(
            DeadLetterId: reader.GetGuid(0),
            TenantId: reader.GetGuid(1),
            TraceId: reader.GetString(2),
            FailureReason: reader.GetString(3),
            ExceptionType: reader.GetString(4),
            ErrorMessage: reader.IsDBNull(5) ? null : reader.GetString(5),
            ByteLength: reader.GetInt64(6),
            Payload: (byte[])reader["Payload"],
            PayloadHash: reader.GetString(8),
            IsPayloadTruncated: reader.GetBoolean(9),
            Status: (IngestDeadLetterStatus)reader.GetByte(10),
            QuarantinedAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(11), DateTimeKind.Utc)),
            ReplayedAtUtc: reader.IsDBNull(12) ? null : reader.GetDateTimeOffset(12),
            ReplayTraceId: reader.IsDBNull(13) ? null : reader.GetString(13),
            ReplayCount: reader.IsDBNull(14) ? 0 : reader.GetInt32(14));
    }
}
