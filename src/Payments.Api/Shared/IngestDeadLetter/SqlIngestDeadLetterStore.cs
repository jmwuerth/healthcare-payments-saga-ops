using System.Data;
using System.Data.Common;
using Microsoft.Data.SqlClient;
using Payments.Api.Ledger;

namespace Payments.Api.IngestDeadLetter;

/// <summary>
/// Durable SQL DLQ for malformed ingest frames. Writes are explicit and throws on failure so
/// unprocessable claims are never silently dropped.
/// </summary>
public sealed class SqlIngestDeadLetterStore : IIngestDeadLetterStore
{
    private readonly Func<DbConnection> _connectionFactory;

    public SqlIngestDeadLetterStore(SqlConnectionFactory factory)
        : this(() => factory.Create())
    {
    }

    public SqlIngestDeadLetterStore(Func<DbConnection> connectionFactory)
    {
        _connectionFactory = connectionFactory;
    }
    public async Task<IngestDeadLetterFrame> SaveAsync(IngestDeadLetterFrame frame, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(frame);

        await using DbConnection conn = _connectionFactory();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using DbCommand cmd = conn.CreateCommand();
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
        AddParameter(cmd, "@DeadLetterId", SqlDbType.UniqueIdentifier, frame.DeadLetterId);
        AddParameter(cmd, "@TenantId", SqlDbType.UniqueIdentifier, frame.TenantId);
        AddParameter(cmd, "@TraceId", SqlDbType.VarChar, frame.TraceId, 64);
        AddParameter(cmd, "@FailureReason", SqlDbType.NVarChar, frame.FailureReason, 200);
        AddParameter(cmd, "@ExceptionType", SqlDbType.NVarChar, frame.ExceptionType ?? string.Empty, 200);
        AddParameter(cmd, "@ErrorMessage", SqlDbType.NVarChar, (object?)frame.ErrorMessage ?? DBNull.Value, 1000);
        AddParameter(cmd, "@ByteLength", SqlDbType.BigInt, frame.ByteLength);
        AddParameter(cmd, "@Payload", SqlDbType.VarBinary, frame.Payload);
        AddParameter(cmd, "@PayloadHash", SqlDbType.Char, frame.PayloadHash, 64);
        AddParameter(cmd, "@IsPayloadTruncated", SqlDbType.Bit, frame.IsPayloadTruncated);
        AddParameter(cmd, "@Status", SqlDbType.TinyInt, (byte)frame.Status);
        AddParameter(cmd, "@QuarantinedAtUtc", SqlDbType.DateTime2, frame.QuarantinedAtUtc.UtcDateTime, scale: 3);
        AddParameter(cmd, "@ReplayedAtUtc", SqlDbType.DateTimeOffset, (object?)frame.ReplayedAtUtc ?? DBNull.Value, scale: 3);
        AddParameter(cmd, "@ReplayTraceId", SqlDbType.NVarChar, (object?)frame.ReplayTraceId ?? DBNull.Value, 64);
        AddParameter(cmd, "@ReplayCount", SqlDbType.Int, frame.ReplayCount);

        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return frame;
    }

    public IReadOnlyList<IngestDeadLetterFrame> Snapshot(Guid? tenantId = null)
    {
        using DbConnection conn = _connectionFactory();
        conn.Open();
        using DbCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT DeadLetterId, TenantId, TraceId, FailureReason, ExceptionType, ErrorMessage,
                   ByteLength, Payload, PayloadHash, IsPayloadTruncated, Status, QuarantinedAtUtc,
                   ReplayedAtUtc, ReplayTraceId, ReplayCount
            FROM dbo.IngestDeadLetterFrames
            WHERE (@TenantId IS NULL OR TenantId = @TenantId)
            ORDER BY QuarantinedAtUtc DESC;
            """;
        AddParameter(cmd, "@TenantId", SqlDbType.UniqueIdentifier, (object?)tenantId ?? DBNull.Value);

        var list = new List<IngestDeadLetterFrame>();
        using DbDataReader reader = cmd.ExecuteReader();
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

        await using DbConnection conn = _connectionFactory();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using DbCommand cmd = conn.CreateCommand();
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
        AddParameter(cmd, "@ReplayedStatus", SqlDbType.TinyInt, (byte)IngestDeadLetterStatus.Replayed);
        AddParameter(cmd, "@ReplayedAtUtc", SqlDbType.DateTimeOffset, replayedAtUtc, scale: 3);
        AddParameter(cmd, "@ReplayTraceId", SqlDbType.NVarChar, replayTraceId, 64);
        AddParameter(cmd, "@DeadLetterId", SqlDbType.UniqueIdentifier, deadLetterId);
        AddParameter(cmd, "@TenantId", SqlDbType.UniqueIdentifier, tenantId);
        AddParameter(cmd, "@QuarantinedStatus", SqlDbType.TinyInt, (byte)IngestDeadLetterStatus.Quarantined);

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
        await using DbConnection conn = _connectionFactory();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using DbCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT DeadLetterId, TenantId, TraceId, FailureReason, ExceptionType, ErrorMessage,
                   ByteLength, Payload, PayloadHash, IsPayloadTruncated, Status, QuarantinedAtUtc,
                   ReplayedAtUtc, ReplayTraceId, ReplayCount
            FROM dbo.IngestDeadLetterFrames
            WHERE DeadLetterId = @DeadLetterId;
            """;
        AddParameter(cmd, "@DeadLetterId", SqlDbType.UniqueIdentifier, deadLetterId);
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadFrame(reader) : null;
    }

    private static IngestDeadLetterFrame ReadFrame(DbDataReader reader)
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
            ReplayedAtUtc: reader.IsDBNull(12) ? null : ReadDateTimeOffset(reader, 12),
            ReplayTraceId: reader.IsDBNull(13) ? null : reader.GetString(13),
            ReplayCount: reader.IsDBNull(14) ? 0 : reader.GetInt32(14));
    }

    private static DateTimeOffset ReadDateTimeOffset(DbDataReader reader, int ordinal)
    {
        object value = reader.GetValue(ordinal);
        return value switch
        {
            DateTimeOffset dto => dto,
            DateTime dt => new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)),
            _ => DateTimeOffset.Parse(value.ToString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind)
        };
    }

    private static void AddParameter(DbCommand cmd, string name, SqlDbType type, object value, int? size = null, byte? scale = null)
    {
        DbParameter p = cmd.CreateParameter();
        p.ParameterName = name;
        p.Value = value;
        if (p is SqlParameter sql)
        {
            sql.SqlDbType = type;
            if (size.HasValue) sql.Size = size.Value;
            if (scale.HasValue) sql.Scale = scale.Value;
        }
        cmd.Parameters.Add(p);
    }
}
