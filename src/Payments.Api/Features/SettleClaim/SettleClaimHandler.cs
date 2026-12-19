// Saga Orchestrator (Reservation -> Clearinghouse Settlement -> Compensation)
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Ledger;
using Payments.Api.Outbox;
using Polly.CircuitBreaker;

namespace Payments.Api.Features.SettleClaim;

public sealed partial class SettleClaimHandler(
    IPaymentLedgerStore ledgerStore,
    IClearinghouseGateway clearinghouse,
    IOutboxStore outbox,
    ILogger<SettleClaimHandler> logger)
{
    public static readonly ActivitySource Telemetry = new("COMPANYNAME.HealthcarePayments.Saga");

    public const string FundsReservedEvent = "ClaimFundsReserved.v1";
    public const string SettledEvent = "ClaimSettled.v1";
    public const string CompensatedEvent = "ClaimCompensated.v1";

    private readonly ConcurrentDictionary<ClaimTenantKey, Lazy<Task<SagaExecutionRecord>>> _inFlight = new();

    public async Task<SagaExecutionRecord> ExecuteAsync(ClaimPaymentCommand cmd, CancellationToken ct)
    {
        // Single-flight: concurrent duplicates for the same tenant+claim collapse into one execution.
        var key = new ClaimTenantKey(cmd.TenantId, cmd.ClaimId);
        var lazy = _inFlight.GetOrAdd(
            key,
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
                _inFlight.TryRemove(new KeyValuePair<ClaimTenantKey, Lazy<Task<SagaExecutionRecord>>>(key, lazy));
        }
    }

    private async Task<SagaExecutionRecord> ExecuteCoreAsync(ClaimPaymentCommand cmd, CancellationToken ct)
    {
        using var activity = Telemetry.StartActivity("ExecuteClaimPaymentSaga");

        // The W3C trace id is derived from the span, not trusted from the request body.
        string traceId = activity?.TraceId.ToString() ?? cmd.TraceId;
        var command = cmd with { TraceId = traceId };

        activity?.SetTag("tenant.id", command.TenantId);
        activity?.SetTag("claim.id", command.ClaimId);
        activity?.SetTag("payer.id", command.PayerId);
        activity?.SetTag("claim.amount", command.Amount);

        // 1. Idempotency & Atomic Reservation inside Payer boundary
        var reservation = await ledgerStore.TryReserveFundsAsync(command, ct);

        // A previously settled claim is a pure replay: return the stored outcome without
        // re-running the guardrail or issuing a second ACH settlement.
        if (reservation.Success && reservation.CurrentState == SagaState.Settled)
        {
            var existing = await ledgerStore.GetSettledRecordAsync(command.TenantId, reservation.SagaId, ct);
            if (existing is not null)
            {
                LogSettledReplay(logger, traceId, command.TenantId, command.ClaimId, reservation.SagaId);
                return existing;
            }

            LogSettledReplayWithoutRecord(logger, traceId, command.TenantId, command.ClaimId, reservation.SagaId);
            return new SagaExecutionRecord(command.TenantId, reservation.SagaId, command.ClaimId, command.Amount, SagaState.Settled, traceId);
        }

        if (!reservation.Success)
        {
            LogReservationRejected(logger, traceId, command.TenantId, command.ClaimId, reservation.Error);
            return new SagaExecutionRecord(command.TenantId, reservation.SagaId, command.ClaimId, command.Amount, reservation.CurrentState, traceId, reservation.Error);
        }

        var reserved = new SagaExecutionRecord(command.TenantId, reservation.SagaId, command.ClaimId, command.Amount, SagaState.Reserved, traceId);
        await EnqueueAsync(command.PayerId, reserved, FundsReservedEvent, ct);

        // 2. Deterministic AI/Compliance Invariant Guardrail
        var audit = ClaimCompliancePolicy.Validate(command);
        if (!audit.IsCompliant)
        {
            LogComplianceCompensation(logger, traceId, command.TenantId, command.ClaimId, audit.ViolationReason);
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
            LogCircuitOpen(logger, ex, traceId, command.TenantId, command.ClaimId);
            return await CompensateAsync(reserved, command.PayerId, "Clearinghouse circuit open; reservation compensated", isTransient: true, ct);
        }

        if (!settled)
        {
            LogSettlementFailed(logger, traceId, command.TenantId, command.ClaimId);
            return await CompensateAsync(reserved, command.PayerId, "Clearinghouse settlement rejected", isTransient: false, ct);
        }

        var settledRecord = reserved with { State = SagaState.Settled };
        await ledgerStore.MarkSettledAsync(settledRecord, ct);
        await EnqueueAsync(command.PayerId, settledRecord, SettledEvent, ct);
        LogSettled(logger, traceId, command.TenantId, command.ClaimId, reservation.SagaId, command.Amount);

        return settledRecord;
    }

    private async Task<SagaExecutionRecord> CompensateAsync(
        SagaExecutionRecord record,
        Guid payerId,
        string reason,
        bool isTransient,
        CancellationToken ct)
    {
        await ledgerStore.CompensateReservationAsync(record.TenantId, record.SagaId, payerId, record.Amount, reason, isTransient, ct);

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
        activity?.SetTag("tenant.id", candidate.TenantId);
        activity?.SetTag("claim.id", candidate.ClaimId);
        activity?.SetTag("saga.id", candidate.SagaId);

        ClearinghouseStatusResult statusResult;
        try
        {
            statusResult = await clearinghouse.GetSettlementStatusAsync(candidate.TenantId, candidate.SagaId, candidate.ClaimId, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogReconciliationLookupFailed(logger, ex, candidate.TraceId, candidate.TenantId, candidate.ClaimId, candidate.SagaId);
            return "unknown";
        }

        activity?.SetTag("clearinghouse.status", statusResult.Status.ToString());

        switch (statusResult.Status)
        {
            case ClearinghouseSettlementStatus.Settled:
                {
                    var settled = new SagaExecutionRecord(
                        candidate.TenantId,
                        candidate.SagaId,
                        candidate.ClaimId,
                        candidate.Amount,
                        SagaState.Settled,
                        candidate.TraceId);
                    bool marked = await ledgerStore.TryMarkSettledByReconciliationAsync(settled, ct);
                    if (marked)
                    {
                        await EnqueueAsync(candidate.PayerId, settled, SettledEvent, ct);
                        LogReconciliationSettled(logger, candidate.TraceId, candidate.TenantId, candidate.ClaimId, candidate.SagaId);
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
                        candidate.TenantId,
                        candidate.SagaId,
                        candidate.ClaimId,
                        candidate.Amount,
                        SagaState.Compensated,
                        candidate.TraceId,
                        reason,
                        IsTransient: false);

                    await ledgerStore.CompensateReservationAsync(candidate.TenantId, candidate.SagaId, candidate.PayerId, candidate.Amount, reason, isTransient: false, ct);
                    // Only publish if compensation actually applied (still Reserved). Re-read state.
                    SagaExecutionRecord? current = await ledgerStore.GetSagaRecordAsync(candidate.TenantId, candidate.SagaId, ct);
                    if (current is not null && current.State == SagaState.Compensated && string.Equals(current.FailureReason, reason, StringComparison.Ordinal))
                    {
                        await EnqueueAsync(candidate.PayerId, compensated, CompensatedEvent, ct);
                        LogReconciliationCompensated(logger, candidate.TraceId, candidate.TenantId, candidate.ClaimId, candidate.SagaId, statusResult.Status.ToString());
                        return "compensated";
                    }

                    return "skipped";
                }

            default:
                LogReconciliationSkipped(logger, candidate.TraceId, candidate.TenantId, candidate.ClaimId, candidate.SagaId, statusResult.Status.ToString());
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
            tenantId = record.TenantId,
            sagaId = record.SagaId,
            claimId = record.ClaimId,
            payerId,
            amount = record.Amount,
            state = (int)record.State,
            failureReason = record.FailureReason
        });

        return outbox.EnqueueAsync(record.TenantId, record.ClaimId, eventType, payload, record.TraceId, ct);
    }

    [LoggerMessage(1, LogLevel.Information, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} Saga={SagaId} replay of settled claim; returning existing record.")]
    private static partial void LogSettledReplay(ILogger logger, string traceId, Guid tenantId, Guid claimId, Guid sagaId);

    [LoggerMessage(2, LogLevel.Information, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} Saga={SagaId} replay of settled claim.")]
    private static partial void LogSettledReplayWithoutRecord(ILogger logger, string traceId, Guid tenantId, Guid claimId, Guid sagaId);

    [LoggerMessage(3, LogLevel.Warning, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} rejected: {Reason}")]
    private static partial void LogReservationRejected(ILogger logger, string traceId, Guid tenantId, Guid claimId, string? reason);

    [LoggerMessage(4, LogLevel.Warning, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} compensated due to compliance rule: {Reason}")]
    private static partial void LogComplianceCompensation(ILogger logger, string traceId, Guid tenantId, Guid claimId, string? reason);

    [LoggerMessage(5, LogLevel.Warning, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} clearinghouse circuit open; compensating release executed.")]
    private static partial void LogCircuitOpen(ILogger logger, Exception exception, string traceId, Guid tenantId, Guid claimId);

    [LoggerMessage(6, LogLevel.Error, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} clearinghouse failed; compensating release executed.")]
    private static partial void LogSettlementFailed(ILogger logger, string traceId, Guid tenantId, Guid claimId);

    [LoggerMessage(7, LogLevel.Information, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} Saga={SagaId} settled for ${Amount}")]
    private static partial void LogSettled(ILogger logger, string traceId, Guid tenantId, Guid claimId, Guid sagaId, decimal amount);

    [LoggerMessage(8, LogLevel.Information, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} Saga={SagaId} reconciled as settled from clearinghouse status.")]
    private static partial void LogReconciliationSettled(ILogger logger, string traceId, Guid tenantId, Guid claimId, Guid sagaId);

    [LoggerMessage(9, LogLevel.Warning, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} Saga={SagaId} reconciled as compensated (clearinghouse status={Status}).")]
    private static partial void LogReconciliationCompensated(ILogger logger, string traceId, Guid tenantId, Guid claimId, Guid sagaId, string status);

    [LoggerMessage(10, LogLevel.Warning, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} Saga={SagaId} reconciliation skipped (clearinghouse status={Status}); conservative no-op.")]
    private static partial void LogReconciliationSkipped(ILogger logger, string traceId, Guid tenantId, Guid claimId, Guid sagaId, string status);

    [LoggerMessage(11, LogLevel.Warning, "Trace={TraceId} Tenant={TenantId} Claim={ClaimId} Saga={SagaId} reconciliation status lookup failed; conservative no-op.")]
    private static partial void LogReconciliationLookupFailed(ILogger logger, Exception exception, string traceId, Guid tenantId, Guid claimId, Guid sagaId);
}
