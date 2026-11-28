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

public sealed record SagaExecutionRecord(
    Guid SagaId,
    Guid ClaimId,
    decimal Amount,
    SagaState State,
    string TraceId,
    string? FailureReason = null,
    bool IsTransient = false);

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
}

public interface IPaymentLedgerStore
{
    Task<(bool Success, Guid SagaId, SagaState CurrentState, string? Error)> TryReserveFundsAsync(ClaimPaymentCommand cmd, CancellationToken ct);
    Task CompensateReservationAsync(Guid sagaId, Guid payerId, decimal amount, string? reason, bool isTransient, CancellationToken ct);
    Task MarkSettledAsync(SagaExecutionRecord record, CancellationToken ct);
    Task<SagaExecutionRecord?> GetSettledRecordAsync(Guid sagaId, CancellationToken ct);
    Task<SagaExecutionRecord?> GetSagaRecordAsync(Guid sagaId, CancellationToken ct);
}

public interface IClearinghouseGateway
{
    Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct);
}

/// <summary>Thread-safe in-memory ledger store for local demo & deterministic unit testing.</summary>
public sealed class InMemoryPaymentLedgerStore : IPaymentLedgerStore
{
    private readonly ConcurrentDictionary<Guid, decimal> _balances = new();
    private readonly ConcurrentDictionary<Guid, Guid> _idempotencyIndex = new();
    private readonly ConcurrentDictionary<Guid, SagaState> _sagaStates = new();
    private readonly ConcurrentDictionary<Guid, SagaExecutionRecord> _sagaRecords = new();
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
            _idempotencyIndex[cmd.ClaimId] = sagaId;
            _sagaStates[sagaId] = SagaState.Reserved;
            _sagaRecords[sagaId] = new SagaExecutionRecord(sagaId, cmd.ClaimId, cmd.Amount, SagaState.Reserved, cmd.TraceId);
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

                if (_sagaRecords.TryGetValue(sagaId, out var record))
                {
                    _sagaRecords[sagaId] = record with
                    {
                        State = SagaState.Compensated,
                        FailureReason = reason,
                        IsTransient = isTransient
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
            _sagaRecords[record.SagaId] = record;
            _settledRecords[record.SagaId] = record;
        }
        return Task.CompletedTask;
    }

    public Task<SagaExecutionRecord?> GetSettledRecordAsync(Guid sagaId, CancellationToken ct)
    {
        _settledRecords.TryGetValue(sagaId, out var record);
        return Task.FromResult(record);
    }

    public Task<SagaExecutionRecord?> GetSagaRecordAsync(Guid sagaId, CancellationToken ct)
    {
        if (!_sagaRecords.TryGetValue(sagaId, out var record)) return Task.FromResult<SagaExecutionRecord?>(null);

        SagaState current = _sagaStates.GetValueOrDefault(sagaId, record.State);
        return Task.FromResult<SagaExecutionRecord?>(record with { State = current });
    }
}
