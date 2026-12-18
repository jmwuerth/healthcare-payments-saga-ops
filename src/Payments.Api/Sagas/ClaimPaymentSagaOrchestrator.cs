// Saga Orchestrator (Reservation -> Clearinghouse Settlement -> Compensation)
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Payments.Api.Guardrails;
using Payments.Api.Outbox;
using Payments.Api.Pipelines;
using Polly.CircuitBreaker;

namespace Payments.Api.Sagas;

public enum SagaState { Reserved = 1, Settled = 2, Compensated = 3 }

public enum ClearinghouseSettlementStatus
{
    Settled = 0,
    Failed = 1,
    NotFound = 2,
    Pending = 3,
    Unknown = 4
}

public sealed record ClearinghouseStatusResult(ClearinghouseSettlementStatus Status, string? Reference = null);

public sealed record SagaExecutionRecord(
    Guid SagaId,
    Guid ClaimId,
    decimal Amount,
    SagaState State,
    string TraceId,
    string? FailureReason = null,
    bool IsTransient = false);

public sealed record ReservedSagaCandidate(
    Guid SagaId,
    Guid ClaimId,
    Guid PayerId,
    string ProviderNpi,
    decimal Amount,
    string TraceId,
    DateTimeOffset ReservedAtUtc);

/// <summary>
/// Orchestrates multi-step Healthcare Payment settlement without distributed 2PC locks:
/// Step 1: Atomic Payer Liquidity Reservation (Idempotent by ClaimId)
/// Step 2: Deterministic AI/Policy Risk Guardrail Check
/// Step 3: External Clearinghouse ACH/RTP Settlement -> Executes Compensating Refund on Failure
/// Every state transition also writes a transactional-outbox event, relayed by <see cref="OutboxRelayWorker"/>.
/// </summary>
public sealed partial class ClaimPaymentSagaOrchestrator(
    IPaymentLedgerStore ledgerStore,
    IClearinghouseGateway clearinghouse,
    IOutboxStore outbox,
    ILogger<ClaimPaymentSagaOrchestrator> logger)
{
    public static readonly ActivitySource Telemetry = new("COMPANYNAME.HealthcarePayments.Saga");

    public const string FundsReservedEvent = "ClaimFundsReserved.v1";
    public const string SettledEvent = "ClaimSettled.v1";
    public const string CompensatedEvent = "ClaimCompensated.v1";

    private readonly ConcurrentDictionary<Guid, Lazy<Task<SagaExecutionRecord>>> _inFlight = new();

    public async Task<SagaExecutionRecord> ExecuteAsync(ClaimPaymentCommand cmd, CancellationToken ct)
    {
        // Single-flight: concurrent duplicates for the same ClaimId collapse into one execution.
        var lazy = _inFlight.GetOrAdd(
            cmd.ClaimId,
            _ => new Lazy<Task<SagaExecutionRecord>>(
                () => ExecuteCoreAsync(cmd, ct),
                LazyThreadSafetyMode.ExecutionAndPublication));

        try
        {
            return await lazy.Value.WaitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            // Only evict once the shared execution has completed, and only this exact entry,
            // so a newer in-flight registration is never removed by a late waiter.
            if (lazy.IsValueCreated && lazy.Value.IsCompleted)
                _inFlight.TryRemove(new KeyValuePair<Guid, Lazy<Task<SagaExecutionRecord>>>(cmd.ClaimId, lazy));
        }
    }

    private async Task<SagaExecutionRecord> ExecuteCoreAsync(ClaimPaymentCommand cmd, CancellationToken ct)
    {
        using var activity = Telemetry.StartActivity("ExecuteClaimPaymentSaga");

        // The W3C trace id is derived from the span, not trusted from the request body.
        string traceId = activity?.TraceId.ToString() ?? cmd.TraceId;
        var command = cmd with { TraceId = traceId };

        activity?.SetTag("claim.id", command.ClaimId);
        activity?.SetTag("payer.id", command.PayerId);
        activity?.SetTag("claim.amount", command.Amount);

        // 1. Idempotency & Atomic Reservation inside Payer boundary
        var reservation = await ledgerStore.TryReserveFundsAsync(command, ct);

        // A previously settled claim is a pure replay: return the stored outcome without
        // re-running the guardrail or issuing a second ACH settlement.
        if (reservation.Success && reservation.CurrentState == SagaState.Settled)
        {
            var existing = await ledgerStore.GetSettledRecordAsync(reservation.SagaId, ct);
            if (existing is not null)
            {
                LogSettledReplay(logger, traceId, command.ClaimId, reservation.SagaId);
                return existing;
            }

            LogSettledReplayWithoutRecord(logger, traceId, command.ClaimId, reservation.SagaId);
            return new SagaExecutionRecord(reservation.SagaId, command.ClaimId, command.Amount, SagaState.Settled, traceId);
        }

        if (!reservation.Success)
        {
            LogReservationRejected(logger, traceId, command.ClaimId, reservation.Error);
            return new SagaExecutionRecord(reservation.SagaId, command.ClaimId, command.Amount, reservation.CurrentState, traceId, reservation.Error);
        }

        var reserved = new SagaExecutionRecord(reservation.SagaId, command.ClaimId, command.Amount, SagaState.Reserved, traceId);
        await EnqueueAsync(command.PayerId, reserved, FundsReservedEvent, ct);

        // 2. Deterministic AI/Compliance Invariant Guardrail
        var audit = PaymentComplianceGuardrail.Validate(command);
        if (!audit.IsCompliant)
        {
            LogComplianceCompensation(logger, traceId, command.ClaimId, audit.ViolationReason);
            return await CompensateAsync(reserved, command.PayerId, audit.ViolationReason ?? "Compliance violation", isTransient: false, ct);
        }

        // 3. External Clearinghouse Settlement (with Compensating Action on failure)
        bool settled;
        try
        {
            settled = await clearinghouse.SettleAchAsync(reservation.SagaId, command.ProviderNpi, command.Amount, ct);
        }
        catch (BrokenCircuitException ex)
        {
            // The ACH circuit is open: fail fast and release the semantic lock immediately.
            LogCircuitOpen(logger, ex, traceId, command.ClaimId);
            return await CompensateAsync(reserved, command.PayerId, "Clearinghouse circuit open; reservation compensated", isTransient: true, ct);
        }

        if (!settled)
        {
            LogSettlementFailed(logger, traceId, command.ClaimId);
            return await CompensateAsync(reserved, command.PayerId, "Clearinghouse settlement rejected", isTransient: false, ct);
        }

        var settledRecord = reserved with { State = SagaState.Settled };
        await ledgerStore.MarkSettledAsync(settledRecord, ct);
        await EnqueueAsync(command.PayerId, settledRecord, SettledEvent, ct);
        LogSettled(logger, traceId, command.ClaimId, reservation.SagaId, command.Amount);

        return settledRecord;
    }

    private async Task<SagaExecutionRecord> CompensateAsync(
        SagaExecutionRecord record,
        Guid payerId,
        string reason,
        bool isTransient,
        CancellationToken ct)
    {
        await ledgerStore.CompensateReservationAsync(record.SagaId, payerId, record.Amount, reason, isTransient, ct);

        var compensated = record with
        {
            State = SagaState.Compensated,
            FailureReason = reason,
            IsTransient = isTransient
        };

        await EnqueueAsync(payerId, compensated, CompensatedEvent, ct);

        return compensated;
    }

    /// <summary>
    /// Reconciles a stale Reserved saga using clearinghouse status as the source of truth.
    /// Never calls SettleAchAsync and never compensates on unknown/pending status.
    /// </summary>
    public async Task<string> ReconcileReservedSagaAsync(ReservedSagaCandidate candidate, CancellationToken ct)
    {
        using var activity = Telemetry.StartActivity("ReconcileReservedSaga");
        activity?.SetTag("claim.id", candidate.ClaimId);
        activity?.SetTag("saga.id", candidate.SagaId);

        ClearinghouseStatusResult statusResult;
        try
        {
            statusResult = await clearinghouse.GetSettlementStatusAsync(candidate.SagaId, candidate.ClaimId, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogReconciliationLookupFailed(logger, ex, candidate.TraceId, candidate.ClaimId, candidate.SagaId);
            return "unknown";
        }

        activity?.SetTag("clearinghouse.status", statusResult.Status.ToString());

        switch (statusResult.Status)
        {
            case ClearinghouseSettlementStatus.Settled:
                {
                    var settled = new SagaExecutionRecord(
                        candidate.SagaId,
                        candidate.ClaimId,
                        candidate.Amount,
                        SagaState.Settled,
                        candidate.TraceId);
                    bool marked = await ledgerStore.TryMarkSettledByReconciliationAsync(settled, ct);
                    if (marked)
                    {
                        await EnqueueAsync(candidate.PayerId, settled, SettledEvent, ct);
                        LogReconciliationSettled(logger, candidate.TraceId, candidate.ClaimId, candidate.SagaId);
                        return "settled";
                    }

                    return "skipped";
                }

            case ClearinghouseSettlementStatus.Failed:
            case ClearinghouseSettlementStatus.NotFound:
                {
                    string reason = statusResult.Status == ClearinghouseSettlementStatus.NotFound
                        ? "Clearinghouse confirmed no settlement received (reconciliation)"
                        : "Clearinghouse confirmed settlement failed (reconciliation)";

                    var compensated = new SagaExecutionRecord(
                        candidate.SagaId,
                        candidate.ClaimId,
                        candidate.Amount,
                        SagaState.Compensated,
                        candidate.TraceId,
                        reason,
                        IsTransient: false);

                    await ledgerStore.CompensateReservationAsync(candidate.SagaId, candidate.PayerId, candidate.Amount, reason, isTransient: false, ct);
                    // Only publish if compensation actually applied (still Reserved). Re-read state.
                    SagaExecutionRecord? current = await ledgerStore.GetSagaRecordAsync(candidate.SagaId, ct);
                    if (current is not null && current.State == SagaState.Compensated && string.Equals(current.FailureReason, reason, StringComparison.Ordinal))
                    {
                        await EnqueueAsync(candidate.PayerId, compensated, CompensatedEvent, ct);
                        LogReconciliationCompensated(logger, candidate.TraceId, candidate.ClaimId, candidate.SagaId, statusResult.Status.ToString());
                        return "compensated";
                    }

                    return "skipped";
                }

            default:
                LogReconciliationSkipped(logger, candidate.TraceId, candidate.ClaimId, candidate.SagaId, statusResult.Status.ToString());
                return "skipped-unknown";
        }
    }

    private Task<OutboxMessage> EnqueueAsync(
        Guid payerId,
        SagaExecutionRecord record,
        string eventType,
        CancellationToken ct)
    {
        string payload = JsonSerializer.Serialize(new
        {
            sagaId = record.SagaId,
            claimId = record.ClaimId,
            payerId,
            amount = record.Amount,
            state = (int)record.State,
            failureReason = record.FailureReason
        });

        return outbox.EnqueueAsync(record.ClaimId, eventType, payload, record.TraceId, ct);
    }

    [LoggerMessage(1, LogLevel.Information, "Trace={TraceId} Claim={ClaimId} Saga={SagaId} replay of settled claim; returning existing record.")]
    private static partial void LogSettledReplay(ILogger logger, string traceId, Guid claimId, Guid sagaId);

    [LoggerMessage(2, LogLevel.Information, "Trace={TraceId} Claim={ClaimId} Saga={SagaId} replay of settled claim.")]
    private static partial void LogSettledReplayWithoutRecord(ILogger logger, string traceId, Guid claimId, Guid sagaId);

    [LoggerMessage(3, LogLevel.Warning, "Trace={TraceId} Claim={ClaimId} rejected: {Reason}")]
    private static partial void LogReservationRejected(ILogger logger, string traceId, Guid claimId, string? reason);

    [LoggerMessage(4, LogLevel.Warning, "Trace={TraceId} Claim={ClaimId} compensated due to compliance rule: {Reason}")]
    private static partial void LogComplianceCompensation(ILogger logger, string traceId, Guid claimId, string? reason);

    [LoggerMessage(5, LogLevel.Warning, "Trace={TraceId} Claim={ClaimId} clearinghouse circuit open; compensating release executed.")]
    private static partial void LogCircuitOpen(ILogger logger, Exception exception, string traceId, Guid claimId);

    [LoggerMessage(6, LogLevel.Error, "Trace={TraceId} Claim={ClaimId} clearinghouse failed; compensating release executed.")]
    private static partial void LogSettlementFailed(ILogger logger, string traceId, Guid claimId);

    [LoggerMessage(7, LogLevel.Information, "Trace={TraceId} Claim={ClaimId} Saga={SagaId} settled for ${Amount}")]
    private static partial void LogSettled(ILogger logger, string traceId, Guid claimId, Guid sagaId, decimal amount);

    [LoggerMessage(8, LogLevel.Information, "Trace={TraceId} Claim={ClaimId} Saga={SagaId} reconciled as settled from clearinghouse status.")]
    private static partial void LogReconciliationSettled(ILogger logger, string traceId, Guid claimId, Guid sagaId);

    [LoggerMessage(9, LogLevel.Warning, "Trace={TraceId} Claim={ClaimId} Saga={SagaId} reconciled as compensated (clearinghouse status={Status}).")]
    private static partial void LogReconciliationCompensated(ILogger logger, string traceId, Guid claimId, Guid sagaId, string status);

    [LoggerMessage(10, LogLevel.Warning, "Trace={TraceId} Claim={ClaimId} Saga={SagaId} reconciliation skipped (clearinghouse status={Status}); conservative no-op.")]
    private static partial void LogReconciliationSkipped(ILogger logger, string traceId, Guid claimId, Guid sagaId, string status);

    [LoggerMessage(11, LogLevel.Warning, "Trace={TraceId} Claim={ClaimId} Saga={SagaId} reconciliation status lookup failed; conservative no-op.")]
    private static partial void LogReconciliationLookupFailed(ILogger logger, Exception exception, string traceId, Guid claimId, Guid sagaId);
}

public interface IPaymentLedgerStore
{
    Task<(bool Success, Guid SagaId, SagaState CurrentState, string? Error)> TryReserveFundsAsync(ClaimPaymentCommand cmd, CancellationToken ct);
    Task CompensateReservationAsync(Guid sagaId, Guid payerId, decimal amount, string? reason, bool isTransient, CancellationToken ct);
    Task MarkSettledAsync(SagaExecutionRecord record, CancellationToken ct);
    Task<bool> TryMarkSettledByReconciliationAsync(SagaExecutionRecord record, CancellationToken ct);
    Task<SagaExecutionRecord?> GetSettledRecordAsync(Guid sagaId, CancellationToken ct);
    Task<SagaExecutionRecord?> GetSagaRecordAsync(Guid sagaId, CancellationToken ct);
    Task<IReadOnlyList<ReservedSagaCandidate>> GetStaleReservedSagasAsync(TimeSpan minAge, int maxCount, CancellationToken ct);
}

public interface IClearinghouseGateway
{
    Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct);
    Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid sagaId, Guid claimId, CancellationToken ct);
}

/// <summary>Thread-safe in-memory ledger store for local demo & deterministic unit testing.</summary>
public sealed class InMemoryPaymentLedgerStore(TimeProvider? timeProvider = null) : IPaymentLedgerStore
{
    private sealed record SagaSnapshot(
        SagaExecutionRecord Record,
        Guid PayerId,
        string ProviderNpi,
        DateTimeOffset ReservedAtUtc);

    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private readonly ConcurrentDictionary<Guid, decimal> _balances = new();
    private readonly ConcurrentDictionary<Guid, Guid> _idempotencyIndex = new();
    private readonly ConcurrentDictionary<Guid, SagaState> _sagaStates = new();
    private readonly ConcurrentDictionary<Guid, SagaSnapshot> _sagaRecords = new();
    private readonly ConcurrentDictionary<Guid, SagaExecutionRecord> _settledRecords = new();
    private readonly Lock _lock = new();

    public void SeedPayerBalance(Guid payerId, decimal balance) => _balances[payerId] = balance;
    public decimal GetBalance(Guid payerId) => _balances.GetValueOrDefault(payerId, 0m);
    public SagaState GetSagaState(Guid sagaId) => _sagaStates[sagaId];

    public Task<(bool Success, Guid SagaId, SagaState CurrentState, string? Error)> TryReserveFundsAsync(ClaimPaymentCommand cmd, CancellationToken ct)
    {
        lock (_lock)
        {
            if (_idempotencyIndex.TryGetValue(cmd.ClaimId, out var existingSagaId))
            {
                var existingState = _sagaStates.GetValueOrDefault(existingSagaId, SagaState.Reserved);

                // Already settled: the caller must return the stored outcome without re-settling.
                if (existingState == SagaState.Settled)
                    return Task.FromResult((true, existingSagaId, SagaState.Settled, (string?)null));

                // In-flight: reject concurrent duplicate execution for the same claim.
                if (existingState == SagaState.Reserved)
                    return Task.FromResult((false, existingSagaId, SagaState.Reserved, (string?)"Settlement already in progress for ClaimId"));

                // Compensated: the prior attempt released its funds, so a retry reserves cleanly.
                _idempotencyIndex.TryRemove(cmd.ClaimId, out _);
            }

            decimal current = _balances.GetValueOrDefault(cmd.PayerId, 0m);
            if (current < cmd.Amount)
                return Task.FromResult((false, Guid.Empty, SagaState.Compensated, (string?)"Insufficient payer liquidity"));

            _balances[cmd.PayerId] = current - cmd.Amount;
            var sagaId = Guid.NewGuid();
            DateTimeOffset now = _timeProvider.GetUtcNow();
            var record = new SagaExecutionRecord(sagaId, cmd.ClaimId, cmd.Amount, SagaState.Reserved, cmd.TraceId);
            _idempotencyIndex[cmd.ClaimId] = sagaId;
            _sagaStates[sagaId] = SagaState.Reserved;
            _sagaRecords[sagaId] = new SagaSnapshot(record, cmd.PayerId, cmd.ProviderNpi, now);
            return Task.FromResult((true, sagaId, SagaState.Reserved, (string?)null));
        }
    }

    public Task CompensateReservationAsync(Guid sagaId, Guid payerId, decimal amount, string? reason, bool isTransient, CancellationToken ct)
    {
        lock (_lock)
        {
            if (_sagaStates.TryGetValue(sagaId, out var state) && state == SagaState.Reserved)
            {
                _balances[payerId] = _balances.GetValueOrDefault(payerId, 0m) + amount;
                _sagaStates[sagaId] = SagaState.Compensated;

                if (_sagaRecords.TryGetValue(sagaId, out var snapshot))
                {
                    _sagaRecords[sagaId] = snapshot with
                    {
                        Record = snapshot.Record with
                        {
                            State = SagaState.Compensated,
                            FailureReason = reason,
                            IsTransient = isTransient
                        }
                    };
                }
            }
        }
        return Task.CompletedTask;
    }

    public Task MarkSettledAsync(SagaExecutionRecord record, CancellationToken ct)
    {
        lock (_lock)
        {
            _sagaStates[record.SagaId] = SagaState.Settled;
            if (_sagaRecords.TryGetValue(record.SagaId, out var snapshot))
            {
                _sagaRecords[record.SagaId] = snapshot with { Record = record };
            }
            else
            {
                // Keep backward-compatible behavior for direct calls in tests.
                _sagaRecords[record.SagaId] = new SagaSnapshot(record, Guid.Empty, string.Empty, _timeProvider.GetUtcNow());
            }
            _settledRecords[record.SagaId] = record;
        }
        return Task.CompletedTask;
    }

    public Task<bool> TryMarkSettledByReconciliationAsync(SagaExecutionRecord record, CancellationToken ct)
    {
        lock (_lock)
        {
            if (!_sagaStates.TryGetValue(record.SagaId, out var state) || state != SagaState.Reserved)
                return Task.FromResult(false);

            if (!_sagaRecords.TryGetValue(record.SagaId, out var snapshot))
                return Task.FromResult(false);

            var settled = record with { State = SagaState.Settled, FailureReason = null, IsTransient = false };
            _sagaStates[record.SagaId] = SagaState.Settled;
            _sagaRecords[record.SagaId] = snapshot with { Record = settled };
            _settledRecords[record.SagaId] = settled;
            return Task.FromResult(true);
        }
    }

    public Task<SagaExecutionRecord?> GetSettledRecordAsync(Guid sagaId, CancellationToken ct)
    {
        _settledRecords.TryGetValue(sagaId, out var record);
        return Task.FromResult(record);
    }

    public Task<SagaExecutionRecord?> GetSagaRecordAsync(Guid sagaId, CancellationToken ct)
    {
        if (!_sagaRecords.TryGetValue(sagaId, out var snapshot)) return Task.FromResult<SagaExecutionRecord?>(null);

        SagaState current = _sagaStates.GetValueOrDefault(sagaId, snapshot.Record.State);
        return Task.FromResult<SagaExecutionRecord?>(snapshot.Record with { State = current });
    }

    public Task<IReadOnlyList<ReservedSagaCandidate>> GetStaleReservedSagasAsync(TimeSpan minAge, int maxCount, CancellationToken ct)
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        lock (_lock)
        {
            IReadOnlyList<ReservedSagaCandidate> stale = _sagaRecords.Values
                .Where(s => _sagaStates.GetValueOrDefault(s.Record.SagaId, s.Record.State) == SagaState.Reserved)
                .Where(s => now - s.ReservedAtUtc >= minAge)
                .OrderBy(s => s.ReservedAtUtc)
                .Take(maxCount)
                .Select(s => new ReservedSagaCandidate(
                    s.Record.SagaId,
                    s.Record.ClaimId,
                    s.PayerId,
                    s.ProviderNpi,
                    s.Record.Amount,
                    s.Record.TraceId,
                    s.ReservedAtUtc))
                .ToList();
            return Task.FromResult(stale);
        }
    }

    /// <summary>
    /// Dev/demo helper: creates a stuck Reserved saga (funds reserved, no ACH call recorded).
    /// This exists to deterministically demonstrate status-driven reconciliation.
    /// </summary>
    public (SagaExecutionRecord Record, ReservedSagaCandidate Candidate)? TryCreateStuckReservedSagaForDemo(
        Guid claimId,
        Guid payerId,
        string providerNpi,
        decimal amount,
        string traceId,
        DateTimeOffset reservedAtUtc)
    {
        lock (_lock)
        {
            if (_idempotencyIndex.ContainsKey(claimId)) return null;

            decimal current = _balances.GetValueOrDefault(payerId, 0m);
            if (current < amount) return null;

            _balances[payerId] = current - amount;
            var sagaId = Guid.NewGuid();
            var record = new SagaExecutionRecord(sagaId, claimId, amount, SagaState.Reserved, traceId);
            _idempotencyIndex[claimId] = sagaId;
            _sagaStates[sagaId] = SagaState.Reserved;
            _sagaRecords[sagaId] = new SagaSnapshot(record, payerId, providerNpi, reservedAtUtc);
            return (record, new ReservedSagaCandidate(sagaId, claimId, payerId, providerNpi, amount, traceId, reservedAtUtc));
        }
    }
}
