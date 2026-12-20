using System.Data;
using Microsoft.Data.SqlClient;
using Payments.Api.Features.IngestClaimBatch;

namespace Payments.Api.Ledger;

/// <summary>
/// SQL Server-backed ledger/saga store. Uses the reference schema in sql/001_init_ledger_and_outbox.sql.
/// Reserve is atomic via dbo.usp_ReserveClaimFundsWithOutbox (idempotent on TenantId+ClaimId).
/// Compensation/settlement use conditional updates so only a Reserved saga can transition.
/// </summary>
public sealed class SqlPaymentLedgerStore(SqlConnectionFactory factory) : IPaymentLedgerStore
{
    private readonly SqlConnectionFactory _factory = factory;

    public async Task<(bool Success, Guid SagaId, SagaState CurrentState, string? Error)> TryReserveFundsAsync(
        ClaimPaymentCommand cmd, CancellationToken ct)
    {
        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlTransaction tx = (SqlTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Idempotency gate: tenant-scoped (matches proc UQ + in-memory key).
        Guid sagaId = Guid.NewGuid();
        Guid? compensatedSagaId = null;
        await using (SqlCommand exists = conn.CreateCommand())
        {
            exists.Transaction = tx;
            exists.CommandText = """
                SELECT SagaId, Status FROM dbo.ClaimPaymentSagas WITH (UPDLOCK, HOLDLOCK)
                WHERE TenantId = @TenantId AND ClaimId = @ClaimId;
                """;
            exists.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = cmd.TenantId });
            exists.Parameters.Add(new SqlParameter("@ClaimId", SqlDbType.UniqueIdentifier) { Value = cmd.ClaimId });
            await using SqlDataReader reader = await exists.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                Guid existingSagaId = reader.GetGuid(0);
                SagaState existingState = (SagaState)reader.GetByte(1);
                await reader.DisposeAsync().ConfigureAwait(false);
                if (existingState == SagaState.Settled)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return (true, existingSagaId, SagaState.Settled, null);
                }

                if (existingState == SagaState.Reserved)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return (false, existingSagaId, existingState, "Settlement already in progress for ClaimId");
                }

                // Compensated: prior attempt released funds; allow a clean retry by reusing the saga row.
                compensatedSagaId = existingSagaId;
                sagaId = existingSagaId;
            }
        }
        await using (SqlCommand reserve = conn.CreateCommand())
        {
            reserve.Transaction = tx;
            reserve.CommandText = """
                UPDATE dbo.PayerAccounts
                SET AvailableBalance = AvailableBalance - @Amount,
                    ReservedBalance = ReservedBalance + @Amount
                WHERE TenantId = @TenantId
                  AND PayerId = @PayerId
                  AND AvailableBalance >= @Amount;
                """;
            reserve.Parameters.Add(new SqlParameter("@Amount", SqlDbType.Decimal) { Precision = 18, Scale = 2, Value = cmd.Amount });
            reserve.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = cmd.TenantId });
            reserve.Parameters.Add(new SqlParameter("@PayerId", SqlDbType.UniqueIdentifier) { Value = cmd.PayerId });
            int affected = await reserve.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            if (affected == 0)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return (false, Guid.Empty, SagaState.Compensated, "Insufficient payer liquidity");
            }
        }

        if (compensatedSagaId.HasValue)
        {
            await using SqlCommand resetSaga = conn.CreateCommand();
            resetSaga.Transaction = tx;
            resetSaga.CommandText = """
                UPDATE dbo.ClaimPaymentSagas
                SET Status = @Status,
                    PayerId = @PayerId,
                    ProviderNpi = @ProviderNpi,
                    Amount = @Amount,
                    TraceId = @TraceId,
                    FailureReason = NULL,
                    IsTransient = 0,
                    UpdatedAt = SYSUTCDATETIME()
                WHERE TenantId = @TenantId AND ClaimId = @ClaimId AND SagaId = @SagaId AND Status = @Compensated;
                """;
            resetSaga.Parameters.Add(new SqlParameter("@Status", SqlDbType.TinyInt) { Value = (byte)SagaState.Reserved });
            resetSaga.Parameters.Add(new SqlParameter("@PayerId", SqlDbType.UniqueIdentifier) { Value = cmd.PayerId });
            resetSaga.Parameters.Add(new SqlParameter("@ProviderNpi", SqlDbType.VarChar, 10) { Value = cmd.ProviderNpi });
            resetSaga.Parameters.Add(new SqlParameter("@Amount", SqlDbType.Decimal) { Precision = 18, Scale = 2, Value = cmd.Amount });
            resetSaga.Parameters.Add(new SqlParameter("@TraceId", SqlDbType.VarChar, 64) { Value = cmd.TraceId });
            resetSaga.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = cmd.TenantId });
            resetSaga.Parameters.Add(new SqlParameter("@ClaimId", SqlDbType.UniqueIdentifier) { Value = cmd.ClaimId });
            resetSaga.Parameters.Add(new SqlParameter("@SagaId", SqlDbType.UniqueIdentifier) { Value = sagaId });
            resetSaga.Parameters.Add(new SqlParameter("@Compensated", SqlDbType.TinyInt) { Value = (byte)SagaState.Compensated });
            int reset = await resetSaga.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            if (reset == 0)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return (false, sagaId, SagaState.Reserved, "Settlement already in progress for ClaimId");
            }
        }
        else
        {
            await using SqlCommand insertSaga = conn.CreateCommand();
            insertSaga.Transaction = tx;
            insertSaga.CommandText = """
                INSERT INTO dbo.ClaimPaymentSagas
                    (SagaId, TenantId, ClaimId, PayerId, ProviderNpi, Amount, Status, TraceId)
                VALUES
                    (@SagaId, @TenantId, @ClaimId, @PayerId, @ProviderNpi, @Amount, @Status, @TraceId);
                """;
            insertSaga.Parameters.Add(new SqlParameter("@SagaId", SqlDbType.UniqueIdentifier) { Value = sagaId });
            insertSaga.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = cmd.TenantId });
            insertSaga.Parameters.Add(new SqlParameter("@ClaimId", SqlDbType.UniqueIdentifier) { Value = cmd.ClaimId });
            insertSaga.Parameters.Add(new SqlParameter("@PayerId", SqlDbType.UniqueIdentifier) { Value = cmd.PayerId });
            insertSaga.Parameters.Add(new SqlParameter("@ProviderNpi", SqlDbType.VarChar, 10) { Value = cmd.ProviderNpi });
            insertSaga.Parameters.Add(new SqlParameter("@Amount", SqlDbType.Decimal) { Precision = 18, Scale = 2, Value = cmd.Amount });
            insertSaga.Parameters.Add(new SqlParameter("@Status", SqlDbType.TinyInt) { Value = (byte)SagaState.Reserved });
            insertSaga.Parameters.Add(new SqlParameter("@TraceId", SqlDbType.VarChar, 64) { Value = cmd.TraceId });
            await insertSaga.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return (true, sagaId, SagaState.Reserved, null);
    }

    public async Task CompensateReservationAsync(Guid tenantId, Guid sagaId, Guid payerId, decimal amount, string? reason, bool isTransient, CancellationToken ct)
    {
        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlTransaction tx = (SqlTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Only compensate while Reserved (matches in-memory + outbox fencing intent).
        await using (SqlCommand select = conn.CreateCommand())
        {
            select.Transaction = tx;
            select.CommandText = """
                SELECT Status FROM dbo.ClaimPaymentSagas WITH (UPDLOCK, ROWLOCK)
                WHERE TenantId = @TenantId AND SagaId = @SagaId;
                """;
            select.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = tenantId });
            select.Parameters.Add(new SqlParameter("@SagaId", SqlDbType.UniqueIdentifier) { Value = sagaId });
            object? statusObj = await select.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (statusObj is null || statusObj is DBNull) { await tx.RollbackAsync(ct).ConfigureAwait(false); return; }
            SagaState state = (SagaState)Convert.ToByte(statusObj, System.Globalization.CultureInfo.InvariantCulture);
            if (state != SagaState.Reserved) { await tx.RollbackAsync(ct).ConfigureAwait(false); return; }
        }

        await using (SqlCommand updateSaga = conn.CreateCommand())
        {
            updateSaga.Transaction = tx;
            updateSaga.CommandText = """
                UPDATE dbo.ClaimPaymentSagas
                SET Status = @Status,
                    FailureReason = @FailureReason,
                    IsTransient = @IsTransient,
                    UpdatedAt = SYSUTCDATETIME()
                WHERE TenantId = @TenantId AND SagaId = @SagaId AND Status = @Reserved;
                """;
            updateSaga.Parameters.Add(new SqlParameter("@Status", SqlDbType.TinyInt) { Value = (byte)SagaState.Compensated });
            updateSaga.Parameters.Add(new SqlParameter("@FailureReason", SqlDbType.NVarChar, 500) { Value = (object?)reason ?? DBNull.Value });
            updateSaga.Parameters.Add(new SqlParameter("@IsTransient", SqlDbType.Bit) { Value = isTransient });
            updateSaga.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = tenantId });
            updateSaga.Parameters.Add(new SqlParameter("@SagaId", SqlDbType.UniqueIdentifier) { Value = sagaId });
            updateSaga.Parameters.Add(new SqlParameter("@Reserved", SqlDbType.TinyInt) { Value = (byte)SagaState.Reserved });
            int affected = await updateSaga.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            if (affected == 0) { await tx.RollbackAsync(ct).ConfigureAwait(false); return; }
        }

        await using (SqlCommand restore = conn.CreateCommand())
        {
            restore.Transaction = tx;
            restore.CommandText = """
                UPDATE dbo.PayerAccounts
                SET AvailableBalance = AvailableBalance + @Amount,
                    ReservedBalance = ReservedBalance - @Amount
                WHERE TenantId = @TenantId AND PayerId = @PayerId;
                """;
            restore.Parameters.Add(new SqlParameter("@Amount", SqlDbType.Decimal) { Precision = 18, Scale = 2, Value = amount });
            restore.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = tenantId });
            restore.Parameters.Add(new SqlParameter("@PayerId", SqlDbType.UniqueIdentifier) { Value = payerId });
            await restore.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        // Outbox event is enqueued by the handler (same pattern as in-memory) to keep parity.
        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    public async Task MarkSettledAsync(SagaExecutionRecord record, CancellationToken ct)
    {
        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE dbo.ClaimPaymentSagas
            SET Status = @Settled
            WHERE TenantId = @TenantId AND SagaId = @SagaId AND Status IN (@Reserved, @Settled);
            """;
        cmd.Parameters.Add(new SqlParameter("@Settled", SqlDbType.TinyInt) { Value = (byte)SagaState.Settled });
        cmd.Parameters.Add(new SqlParameter("@Reserved", SqlDbType.TinyInt) { Value = (byte)SagaState.Reserved });
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = record.TenantId });
        cmd.Parameters.Add(new SqlParameter("@SagaId", SqlDbType.UniqueIdentifier) { Value = record.SagaId });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    public async Task<bool> TryMarkSettledByReconciliationAsync(SagaExecutionRecord record, CancellationToken ct)
    {
        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE dbo.ClaimPaymentSagas
            SET Status = @Settled
            WHERE TenantId = @TenantId AND SagaId = @SagaId AND Status = @Reserved;
            """;
        cmd.Parameters.Add(new SqlParameter("@Settled", SqlDbType.TinyInt) { Value = (byte)SagaState.Settled });
        cmd.Parameters.Add(new SqlParameter("@Reserved", SqlDbType.TinyInt) { Value = (byte)SagaState.Reserved });
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = record.TenantId });
        cmd.Parameters.Add(new SqlParameter("@SagaId", SqlDbType.UniqueIdentifier) { Value = record.SagaId });
        int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return affected > 0;
    }

    public async Task<SagaExecutionRecord?> GetSettledRecordAsync(Guid tenantId, Guid sagaId, CancellationToken ct)
    {
        SagaExecutionRecord? record = await GetSagaRecordAsync(tenantId, sagaId, ct).ConfigureAwait(false);
        return record is not null && record.State == SagaState.Settled ? record : null;
    }

    public async Task<SagaExecutionRecord?> GetSagaRecordAsync(Guid tenantId, Guid sagaId, CancellationToken ct)
    {
        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT TenantId, SagaId, ClaimId, Amount, Status, TraceId, FailureReason, IsTransient
            FROM dbo.ClaimPaymentSagas
            WHERE TenantId = @TenantId AND SagaId = @SagaId;
            """;
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = tenantId });
        cmd.Parameters.Add(new SqlParameter("@SagaId", SqlDbType.UniqueIdentifier) { Value = sagaId });
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false)) return null;
        string? failureReason = reader.IsDBNull(6) ? null : reader.GetString(6);
        bool isTransient = !reader.IsDBNull(7) && reader.GetBoolean(7);
        return new SagaExecutionRecord(
            reader.GetGuid(0),
            reader.GetGuid(1),
            reader.GetGuid(2),
            reader.GetDecimal(3),
            (SagaState)reader.GetByte(4),
            reader.GetString(5),
            failureReason,
            isTransient);
    }

    public async Task<IReadOnlyList<ReservedSagaCandidate>> GetStaleReservedSagasAsync(TimeSpan minAge, int maxCount, CancellationToken ct)
    {
        await using SqlConnection conn = _factory.Create();
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand cmd = conn.CreateCommand();
        // Fairness: round-robin across tenants.
        cmd.CommandText = """
            WITH ranked AS (
                SELECT TenantId, SagaId, ClaimId, PayerId, ProviderNpi, Amount, TraceId, CreatedAt,
                       ROW_NUMBER() OVER (PARTITION BY TenantId ORDER BY CreatedAt) AS rn
                FROM dbo.ClaimPaymentSagas
                WHERE Status = @Reserved
                  AND CreatedAt <= DATEADD(second, -@MinAgeSeconds, SYSUTCDATETIME())
            )
            SELECT TOP (@MaxCount) TenantId, SagaId, ClaimId, PayerId, ProviderNpi, Amount, TraceId, CreatedAt
            FROM ranked
            ORDER BY rn, CreatedAt;
            """;
        cmd.Parameters.Add(new SqlParameter("@Reserved", SqlDbType.TinyInt) { Value = (byte)SagaState.Reserved });
        cmd.Parameters.Add(new SqlParameter("@MinAgeSeconds", SqlDbType.Int) { Value = (int)minAge.TotalSeconds });
        cmd.Parameters.Add(new SqlParameter("@MaxCount", SqlDbType.Int) { Value = maxCount });
        var list = new List<ReservedSagaCandidate>();
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            DateTime created = reader.GetDateTime(7);
            list.Add(new ReservedSagaCandidate(
                reader.GetGuid(0),
                reader.GetGuid(1),
                reader.GetGuid(2),
                reader.GetGuid(3),
                reader.GetString(4),
                reader.GetDecimal(5),
                reader.GetString(6),
                new DateTimeOffset(DateTime.SpecifyKind(created, DateTimeKind.Utc))));
        }
        return list;
    }

    public decimal GetBalance(Guid tenantId, Guid payerId)
    {
        using SqlConnection conn = _factory.Create();
        conn.Open();
        using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT CAST(AvailableBalance AS DECIMAL(18,2)) FROM dbo.PayerAccounts WHERE TenantId = @TenantId AND PayerId = @PayerId;";
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = tenantId });
        cmd.Parameters.Add(new SqlParameter("@PayerId", SqlDbType.UniqueIdentifier) { Value = payerId });
        object? result = cmd.ExecuteScalar();
        return result is decimal d ? d : 0m;
    }

    public void SeedPayerBalance(Guid tenantId, Guid payerId, decimal balance)
    {
        using SqlConnection conn = _factory.Create();
        conn.Open();
        using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            MERGE dbo.PayerAccounts AS target
            USING (SELECT @TenantId AS TenantId, @PayerId AS PayerId) AS src
            ON target.TenantId = src.TenantId AND target.PayerId = src.PayerId
            WHEN MATCHED THEN
                UPDATE SET AvailableBalance = @Balance, ReservedBalance = 0.00
            WHEN NOT MATCHED THEN
                INSERT (TenantId, PayerId, OrganizationName, AvailableBalance, ReservedBalance)
                VALUES (@TenantId, @PayerId, N'Demo Payer', @Balance, 0.00);
            """;
        cmd.Parameters.Add(new SqlParameter("@TenantId", SqlDbType.UniqueIdentifier) { Value = tenantId });
        cmd.Parameters.Add(new SqlParameter("@PayerId", SqlDbType.UniqueIdentifier) { Value = payerId });
        cmd.Parameters.Add(new SqlParameter("@Balance", SqlDbType.Decimal) { Precision = 18, Scale = 2, Value = balance });
        cmd.ExecuteNonQuery();
    }
}
