using Microsoft.Data.SqlClient;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Ledger;
using Payments.Api.Outbox;
using Xunit;

namespace Payments.Tests;

public sealed class SqlPersistenceTests
{
    public static string? ConnectionString => Environment.GetEnvironmentVariable("PAYMENTS_SQL_TEST_CONNECTION_STRING");

    [Fact]
    [Trait("Category", "Integration")]
    public async Task SqlLedger_ShouldEnforceIdempotencyAndTenantIsolation()
    {
        string? cs = ConnectionString;
        if (string.IsNullOrWhiteSpace(cs))
        {
            // Gated: runs as a full integration test only when SQL Server is available.
            return;
        }

        await using var db = await SqlTestDatabase.CreateAsync(cs);
        var ledger = new SqlPaymentLedgerStore(db.Factory);
        var outbox = new SqlOutboxStore(db.Factory, TimeProvider.System);

        Guid tenantA = Guid.NewGuid();
        Guid tenantB = Guid.NewGuid();
        Guid payerId = Guid.NewGuid();
        Guid claimId = Guid.NewGuid();
        ledger.SeedPayerBalance(tenantA, payerId, 1000m);
        ledger.SeedPayerBalance(tenantB, payerId, 1000m);

        var cmdA = new ClaimPaymentCommand(tenantA, claimId, payerId, "1234567890", 100m, "t1");
        (bool successA, Guid sagaA, SagaState stateA, string? errA) = await ledger.TryReserveFundsAsync(cmdA, CancellationToken.None);
        Assert.True(successA);
        Assert.Equal(SagaState.Reserved, stateA);
        Assert.Null(errA);
        Assert.Equal(900m, ledger.GetBalance(tenantA, payerId));
        Assert.Equal(1000m, ledger.GetBalance(tenantB, payerId)); // tenant isolation

        // Idempotent replay (same tenant+claim)
        (bool successReplay, Guid sagaReplay, SagaState stateReplay, _) = await ledger.TryReserveFundsAsync(cmdA, CancellationToken.None);
        Assert.True(successReplay);
        Assert.Equal(sagaA, sagaReplay);
        // Fresh reserve returned success; a replay of a still-Reserved saga is rejected as in-flight duplicate.
        Assert.False(successReplay);
        Assert.Equal(SagaState.Reserved, stateReplay);

        // Same claim id in different tenant is independent
        var cmdB = new ClaimPaymentCommand(tenantB, claimId, payerId, "1234567890", 100m, "t2");
        (bool successB, Guid sagaB, SagaState stateB, _) = await ledger.TryReserveFundsAsync(cmdB, CancellationToken.None);
        Assert.True(successB);
        Assert.Equal(SagaState.Reserved, stateB);
        Assert.NotEqual(sagaA, sagaB);
        Assert.Equal(900m, ledger.GetBalance(tenantB, payerId));

        // Outbox lease/complete
        OutboxMessage msg = await outbox.EnqueueAsync(tenantA, claimId, "ClaimFundsReserved.v1", "{}", "t1", CancellationToken.None);
        IReadOnlyList<OutboxMessage> claimed = await outbox.ClaimBatchAsync(10, TimeSpan.FromSeconds(30), CancellationToken.None);
        OutboxMessage claimedMsg = Assert.Single(claimed, m => m.MessageId == msg.MessageId);
        Assert.NotNull(claimedMsg.LockedUntil);
        DateTimeOffset lease = claimedMsg.LockedUntil.Value;
        bool completed = await outbox.CompleteAsync(claimedMsg.MessageId, lease, CancellationToken.None);
        Assert.True(completed);
        // fenced re-complete fails
        bool completedAgain = await outbox.CompleteAsync(claimedMsg.MessageId, lease, CancellationToken.None);
        Assert.False(completedAgain);

        // Compensation restores funds (only while reserved)
        await ledger.CompensateReservationAsync(tenantB, sagaB, payerId, 100m, "test", false, CancellationToken.None);
        Assert.Equal(1000m, ledger.GetBalance(tenantB, payerId));
        SagaExecutionRecord? compensated = await ledger.GetSagaRecordAsync(tenantB, sagaB, CancellationToken.None);
        Assert.NotNull(compensated);
        Assert.Equal(SagaState.Compensated, compensated.State);
    }
}

internal sealed class SqlTestDatabase : IAsyncDisposable
{
    public SqlConnectionFactory Factory { get; }
    private readonly string _dbName;
    private readonly string _masterCs;

    private SqlTestDatabase(SqlConnectionFactory factory, string dbName, string masterCs)
    {
        Factory = factory;
        _dbName = dbName;
        _masterCs = masterCs;
    }

    public static async Task<SqlTestDatabase> CreateAsync(string baseConnectionString)
    {
        string masterCs = new SqlConnectionStringBuilder(baseConnectionString) { InitialCatalog = "master" }.ConnectionString;
        string dbName = "PaymentsTest_" + Guid.NewGuid().ToString("N")[..8];

        await using (var conn = new SqlConnection(masterCs))
        {
            await conn.OpenAsync();
            await using SqlCommand cmd = conn.CreateCommand();
            cmd.CommandText = $"CREATE DATABASE [{dbName}];";
            await cmd.ExecuteNonQueryAsync();
        }

        string dbCs = new SqlConnectionStringBuilder(baseConnectionString) { InitialCatalog = dbName }.ConnectionString;
        await ApplyScriptAsync(dbCs, FindRepoFile("sql/001_init_ledger_and_outbox.sql"));
        await ApplyScriptAsync(dbCs, FindRepoFile("sql/002_outbox_leasing_and_saga_metadata.sql"));

        return new SqlTestDatabase(new SqlConnectionFactory(dbCs), dbName, masterCs);
    }

    private static string FindRepoFile(string relative)
    {
        // tests run from bin/...; walk up to find repo root.
        string dir = AppContext.BaseDirectory;
        for (int i = 0; i < 8; i++)
        {
            string candidate = Path.Combine(dir, relative);
            if (File.Exists(candidate)) return candidate;
            dir = Path.GetFullPath(Path.Combine(dir, ".."));
        }
        throw new FileNotFoundException("Could not locate " + relative);
    }

    private static async Task ApplyScriptAsync(string connectionString, string path)
    {
        string sql = await File.ReadAllTextAsync(path);
        // split on GO lines (simple)
        var batches = System.Text.RegularExpressions.Regex.Split(sql, @"^\s*GO\s*$",
            System.Text.RegularExpressions.RegexOptions.Multiline | System.Text.RegularExpressions.RegexOptions.IgnoreCase);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        foreach (string batch in batches)
        {
            string trimmed = batch.Trim();
            if (string.IsNullOrWhiteSpace(trimmed)) continue;
            await using SqlCommand cmd = conn.CreateCommand();
            cmd.CommandText = trimmed;
            cmd.CommandTimeout = 60;
            await cmd.ExecuteNonQueryAsync();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await using var conn = new SqlConnection(_masterCs);
        await conn.OpenAsync();
        await using SqlCommand cmd = conn.CreateCommand();
        cmd.CommandText = $"ALTER DATABASE [{_dbName}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{_dbName}];";
        try { await cmd.ExecuteNonQueryAsync(); } catch { /* best effort */ }
    }
}
