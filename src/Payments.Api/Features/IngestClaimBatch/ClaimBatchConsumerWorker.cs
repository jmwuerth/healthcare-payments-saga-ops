using System.Threading.Channels;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Ledger;

namespace Payments.Api.Features.IngestClaimBatch;

using Payments.Api.Features.Demo;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Observability;

/// <summary>
/// Drains the bounded channel and executes the saga per frame. The HTTP response for
/// <c>ingest-batch</c> has already returned 202, so outcomes are observed via telemetry.
/// </summary>
public sealed class ClaimBatchConsumerWorker(
    ChannelReader<ClaimPaymentCommand> reader,
    SettleClaimHandler orchestrator) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var cmd in reader.ReadAllAsync(stoppingToken))
        {
            await orchestrator.ExecuteAsync(cmd, stoppingToken);
        }
    }
}
