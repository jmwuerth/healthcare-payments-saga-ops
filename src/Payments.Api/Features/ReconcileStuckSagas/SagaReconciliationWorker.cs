using System.Diagnostics;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Ledger;

namespace Payments.Api.Features.ReconcileStuckSagas;

using Payments.Api.Features.Demo;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Observability;

/// <summary>
/// Periodic status-driven reconciliation for stuck Reserved sagas.
/// Age is only an eligibility guard; terminal action is based on confirmed clearinghouse status.
/// Conservative fallback: Pending/Unknown/lookup errors => no mutation.
/// </summary>
public sealed partial class SagaReconciliationWorker(
    IPaymentLedgerStore ledgerStore,
    SettleClaimHandler orchestrator,
    IConfiguration configuration,
    TimeProvider timeProvider,
    ILogger<SagaReconciliationWorker> logger) : BackgroundService
{
    public static readonly ActivitySource Telemetry = new("COMPANYNAME.HealthcarePayments.Reconciliation");

    private readonly TimeSpan _interval = TimeSpan.FromSeconds(configuration.GetValue("Reconciliation:IntervalSeconds", 300));
    private readonly TimeSpan _minAge = TimeSpan.FromSeconds(configuration.GetValue("Reconciliation:MinAgeSeconds", 120));
    private readonly int _batchSize = configuration.GetValue("Reconciliation:BatchSize", 100);
    private readonly bool _enabled = configuration.GetValue("Reconciliation:Enabled", true);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_enabled)
        {
            LogDisabled(logger);
            return;
        }

        using var timer = new PeriodicTimer(_interval);
        do
        {
            try
            {
                await ReconcileOnceAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogCycleFailed(logger, ex);
            }
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }

    public async Task<ReconciliationBatchResult> ReconcileOnceAsync(CancellationToken ct)
    {
        IReadOnlyList<ReservedSagaCandidate> stale = await ledgerStore.GetStaleReservedSagasAsync(_minAge, _batchSize, ct);
        int settled = 0;
        int compensated = 0;
        int skipped = 0;

        foreach (ReservedSagaCandidate candidate in stale)
        {
            using var activity = Telemetry.StartActivity("ReconcileSagaCandidate");
            activity?.SetTag("tenant.id", candidate.TenantId);
            activity?.SetTag("saga.id", candidate.SagaId);
            activity?.SetTag("claim.id", candidate.ClaimId);
            activity?.SetTag("saga.reserved_age_seconds", (timeProvider.GetUtcNow() - candidate.ReservedAtUtc).TotalSeconds);

            string outcome = await orchestrator.ReconcileReservedSagaAsync(candidate, ct);
            switch (outcome)
            {
                case "settled":
                    settled++;
                    break;
                case "compensated":
                    compensated++;
                    break;
                default:
                    skipped++;
                    break;
            }
        }

        if (stale.Count > 0)
        {
            LogBatchCompleted(logger, stale.Count, settled, compensated, skipped);
        }

        return new ReconciliationBatchResult(stale.Count, settled, compensated, skipped);
    }

    [LoggerMessage(1, LogLevel.Information, "Saga reconciliation worker disabled by configuration.")]
    private static partial void LogDisabled(ILogger logger);

    [LoggerMessage(2, LogLevel.Warning, "Saga reconciliation cycle failed; will retry on next interval.")]
    private static partial void LogCycleFailed(ILogger logger, Exception exception);

    [LoggerMessage(3, LogLevel.Information, "Saga reconciliation batch completed. Candidates={Candidates} Settled={Settled} Compensated={Compensated} Skipped={Skipped}")]
    private static partial void LogBatchCompleted(ILogger logger, int candidates, int settled, int compensated, int skipped);
}

public sealed record ReconciliationBatchResult(int Candidates, int Settled, int Compensated, int SkippedUnknown);
