using System.Data;
using Microsoft.Data.SqlClient;
using Payments.Api.Ledger;

namespace Payments.Api.Outbox;

/// <summary>
/// SQL-backed outbox using the reference schema. Requires the additive leasing columns
/// from sql/002_outbox_leasing_and_saga_metadata.sql (LockedUntilUtc, AttemptCount, LastError).
/// Claim uses UPDLOCK, READPAST, ROWLOCK; completion/failure is fenced by LockedUntilUtc.
/// </summary>
public sealed class SqlOutboxStore(SqlConnectionFactory factory, TimeProvider timeProvider) : IOutboxStore
{
    public const int MaxAttempts = 5;
    private readonly SqlConnectionFactory _factory = factory;
    private readonly TimeProvider _timeProvider = timeProvider;

    public async Task<OutboxMessage> EnqueueAsync(
        Guid tenantId,
        Guid claimId,
        string eventType,
        string payload,
        string traceId,
        CancellationToken ct)
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        var message = new OutboxMessage(
            MessageId: Guid.NewGuid(),
            TenantId: tenantId,
            ClaimId: claimId,
            EventType: eventType,
            Payload: payload,
            TraceId: traceId,
            CreatedAt: now,
            LockedUntil: null,
            ProcessedAt: null,
            AttemptCount: 0,
            LastError: null);

        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO dbo.OutboxMessages
                (MessageId, TenantId, EventType, AggregateId, Payload, TraceId, CreatedAt, ProcessedAt, LockedUntilUtc, AttemptCount, LastError)
            VALUES
                (@MessageId, @TenantId, @EventType, @AggregateId, @Payload, @TraceId, @CreatedAt, NULL, NULL, 0, NULL);
            """;
        cmd.Parameters.Add(new SqlParameter("@MessageId", SqlDbType.UniqueIdentifier) { Value = message.MessageId });
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = message.TenantId });
        cmd.Parameters.Add(new SqlParameter("@EventType", SqlDbType.VarChar, 100) { Value = message.EventType });
        cmd.Parameters.Add(new SqlParameter("@AggregateId", SqlDbType.UniqueIdentifier) { Value = message.ClaimId });
        cmd.Parameters.Add(new SqlParameter("@Payload", SqlDbType.NVarChar, -1) { Value = message.Payload });
        cmd.Parameters.Add(new SqlParameter("@TraceId", SqlDbType.VarChar, 64) { Value = message.TraceId });
        cmd.Parameters.Add(new SqlParameter("@CreatedAt", SqlDbType.DateTime2) { Scale = 3, Value = now.UtcDateTime });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return message;
    }

    public async Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(int maxMessages, TimeSpan lease, CancellationToken ct)
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        DateTimeOffset lockedUntil = now + lease;
        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        // Claim + fence: select unlocked/expired rows, lock them, bump attempt, return.
        cmd.CommandText = """
            SET NOCOUNT ON;
            DECLARE @claimed TABLE (
                MessageId UNIQUEIDENTIFIER, TenantId UNIQUEIDENTIFIER, EventType VARCHAR(100),
                AggregateId UNIQUEIDENTIFIER, Payload NVARCHAR(MAX), TraceId VARCHAR(64),
                CreatedAt DATETIME2(3), LockedUntilUtc DATETIME2(3), ProcessedAt DATETIME2(3),
                AttemptCount INT, LastError NVARCHAR(1000));

            WITH cte AS (
                SELECT TOP (@MaxMessages) MessageId
                FROM dbo.OutboxMessages WITH (UPDLOCK, READPAST, ROWLOCK)
                WHERE ProcessedAt IS NULL
                  AND AttemptCount < @MaxAttempts
                  AND (LockedUntilUtc IS NULL OR LockedUntilUtc <= @Now)
                ORDER BY CreatedAt
            )
            UPDATE o
            SET LockedUntilUtc = @LockedUntil,
                AttemptCount = o.AttemptCount + 1
            OUTPUT inserted.MessageId, inserted.TenantId, inserted.EventType,
                   inserted.AggregateId, inserted.Payload, inserted.TraceId,
                   inserted.CreatedAt, inserted.LockedUntilUtc, inserted.ProcessedAt,
                   inserted.AttemptCount, inserted.LastError
            INTO @claimed
            FROM dbo.OutboxMessages o
            INNER JOIN cte ON cte.MessageId = o.MessageId;

            SELECT MessageId, TenantId, EventType, AggregateId, Payload, TraceId,
                   CreatedAt, LockedUntilUtc, ProcessedAt, AttemptCount, LastError
            FROM @claimed
            ORDER BY CreatedAt;
            """;
        cmd.Parameters.Add(new SqlParameter("@MaxMessages", SqlDbType.Int) { Value = maxMessages });
        cmd.Parameters.Add(new SqlParameter("@MaxAttempts", SqlDbType.Int) { Value = MaxAttempts });
        cmd.Parameters.Add(new SqlParameter("@Now", SqlDbType.DateTime2) { Scale = 3, Value = now.UtcDateTime });
        cmd.Parameters.Add(new SqlParameter("@LockedUntil", SqlDbType.DateTime2) { Scale = 3, Value = lockedUntil.UtcDateTime });

        var list = new List<OutboxMessage>();
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadMessage(reader));
        }
        return list;
    }

    public async Task<bool> CompleteAsync(Guid messageId, DateTimeOffset lease, CancellationToken ct)
    {
        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE dbo.OutboxMessages
            SET ProcessedAt = @ProcessedAt,
                LockedUntilUtc = NULL
            WHERE MessageId = @MessageId
              AND ProcessedAt IS NULL
              AND LockedUntilUtc = @Lease;
            """;
        cmd.Parameters.Add(new SqlParameter("@ProcessedAt", SqlDbType.DateTime2) { Scale = 3, Value = _timeProvider.GetUtcNow().UtcDateTime });
        cmd.Parameters.Add(new SqlParameter("@MessageId", SqlDbType.UniqueIdentifier) { Value = messageId });
        cmd.Parameters.Add(new SqlParameter("@Lease", SqlDbType.DateTime2) { Scale = 3, Value = lease.UtcDateTime });
        int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return affected > 0;
    }

    public async Task<bool> FailAsync(Guid messageId, DateTimeOffset lease, string failureReason, CancellationToken ct)
    {
        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE dbo.OutboxMessages
            SET LockedUntilUtc = NULL,
                LastError = @LastError
            WHERE MessageId = @MessageId
              AND ProcessedAt IS NULL
              AND LockedUntilUtc = @Lease;
            """;
        cmd.Parameters.Add(new SqlParameter("@LastError", SqlDbType.NVarChar, 1000) { Value = failureReason ?? string.Empty });
        cmd.Parameters.Add(new SqlParameter("@MessageId", SqlDbType.UniqueIdentifier) { Value = messageId });
        cmd.Parameters.Add(new SqlParameter("@Lease", SqlDbType.DateTime2) { Scale = 3, Value = lease.UtcDateTime });
        int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return affected > 0;
    }

    public IReadOnlyList<OutboxMessage> Snapshot(Guid? tenantId = null)
    {
        using SqlConnection conn = _factory.Create();
        conn.Open();
        using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT MessageId, TenantId, EventType, AggregateId, Payload, TraceId,
                   CreatedAt, LockedUntilUtc, ProcessedAt, AttemptCount, LastError
            FROM dbo.OutboxMessages
            WHERE (@TenantId IS NULL OR TenantId = @TenantId)
            ORDER BY CreatedAt;
            """;
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = (object?)tenantId ?? DBNull.Value });
        var list = new List<OutboxMessage>();
        using SqlDataReader reader = cmd.ExecuteReader();
        while (reader.Read()) list.Add(ReadMessage(reader));
        return list;
    }

    private static OutboxMessage ReadMessage(SqlDataReader reader)
    {
        return new OutboxMessage(
            MessageId: reader.GetGuid(0),
            TenantId: reader.GetGuid(1),
            ClaimId: reader.GetGuid(3), // AggregateId
            EventType: reader.GetString(2),
            Payload: reader.GetString(4),
            TraceId: reader.GetString(5),
            CreatedAt: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Utc)),
            LockedUntil: reader.IsDBNull(7) ? null : new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc)),
            ProcessedAt: reader.IsDBNull(8) ? null : new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc)),
            AttemptCount: reader.GetInt32(9),
            LastError: reader.IsDBNull(10) ? null : reader.GetString(10));
    }
}
