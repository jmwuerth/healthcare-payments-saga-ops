using System.Text.Json;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Features.SettleClaim;
using Payments.Api.IngestDeadLetter;
using Payments.Api.Ledger;
using Payments.Api.Outbox;
using Payments.Api.Tenancy;

namespace Payments.Api.Features.Demo;

public static class DemoEndpoints
{
    public static IEndpointRouteBuilder MapDemoEndpoints(this IEndpointRouteBuilder endpoints)
    {
        // Development affordances: top up liquidity and inspect the outbox without a database.
        endpoints.MapPost("/api/demo/seed", (
            IPaymentLedgerStore ledger,
            IConfiguration configuration,
            ITenantContextAccessor tenantAccessor) =>
        {
            var tenant = tenantAccessor.Current;
            if (tenant is null) return Results.BadRequest(new { error = "Tenant context missing." });

            Guid tenantId = tenant.TenantId;
            ledger.SeedPayerBalance(tenantId, DemoDataSeeder.PrimaryPayerId, configuration.GetValue("Demo:PrimaryPayerBalance", DemoDataSeeder.DefaultBalance));
            ledger.SeedPayerBalance(tenantId, DemoDataSeeder.SecondaryPayerId, configuration.GetValue("Demo:SecondaryPayerBalance", DemoDataSeeder.DefaultBalance));
            return Results.Ok(new
            {
                tenantId,
                payerId = DemoDataSeeder.PrimaryPayerId,
                availableBalance = ledger.GetBalance(tenantId, DemoDataSeeder.PrimaryPayerId)
            });
        });

        endpoints.MapGet("/api/demo/outbox", (
            IOutboxStore outbox,
            ITenantContextAccessor tenantAccessor) =>
        {
            var tenant = tenantAccessor.Current;
            if (tenant is null) return Results.BadRequest(new { error = "Tenant context missing." });

            return Results.Ok(outbox.Snapshot(tenant.TenantId));
        });

        endpoints.MapGet("/api/demo/ingest-dlq", (
            IIngestDeadLetterStore deadLetterStore,
            ITenantContextAccessor tenantAccessor) =>
        {
            var tenant = tenantAccessor.Current;
            if (tenant is null) return Results.BadRequest(new { error = "Tenant context missing." });

            var frames = deadLetterStore.Snapshot(tenant.TenantId).Select(frame => new
            {
                frame.DeadLetterId,
                frame.TenantId,
                frame.TraceId,
                frame.FailureReason,
                frame.ExceptionType,
                frame.ErrorMessage,
                frame.ByteLength,
                frame.PayloadHash,
                frame.IsPayloadTruncated,
                status = frame.Status.ToString(),
                frame.QuarantinedAtUtc,
                frame.ReplayedAtUtc,
                frame.ReplayTraceId,
                frame.ReplayCount,
                payloadBase64 = Convert.ToBase64String(frame.Payload)
            });

            return Results.Ok(frames);
        });

        endpoints.MapPost("/api/demo/ingest-dlq/{deadLetterId:guid}/replay", async Task<IResult> (
            Guid deadLetterId,
            ReplayDeadLetterRequest? request,
            ClaimStreamIngestor ingestor,
            ITenantContextAccessor tenantAccessor,
            CancellationToken ct) =>
        {
            var tenant = tenantAccessor.Current;
            if (tenant is null) return Results.BadRequest(new { error = "Tenant context missing." });

            IngestDlqReplayResult result = await ingestor.ReplayDeadLetterAsync(tenant.TenantId, deadLetterId, request?.CorrectedPayload, ct);
            return result.Outcome switch
            {
                IngestDlqReplayOutcome.NotFound => Results.NotFound(new { error = "Dead-letter frame not found." }),
                IngestDlqReplayOutcome.TenantMismatch => Results.NotFound(new { error = "Dead-letter frame not found." }),
                IngestDlqReplayOutcome.AlreadyReplayed => Results.Ok(new
                {
                    alreadyReplayed = true,
                    deadLetterId,
                    status = result.Frame?.Status.ToString(),
                    replayedAtUtc = result.Frame?.ReplayedAtUtc,
                    replayTraceId = result.Frame?.ReplayTraceId,
                    replayCount = result.Frame?.ReplayCount ?? 0
                }),
                IngestDlqReplayOutcome.TruncatedPayload => Results.UnprocessableEntity(new
                {
                    error = result.ValidationError ?? "Stored payload is truncated; automated replay is not safe.",
                    deadLetterId,
                    status = result.Frame?.Status.ToString() ?? "Quarantined"
                }),
                IngestDlqReplayOutcome.InvalidPayload => Results.UnprocessableEntity(new
                {
                    error = result.ValidationError ?? "Payload is invalid.",
                    deadLetterId,
                    status = result.Frame?.Status.ToString() ?? "Quarantined"
                }),
                IngestDlqReplayOutcome.Replayed => Results.Ok(new
                {
                    deadLetterId,
                    status = result.Frame?.Status.ToString(),
                    replayedAtUtc = result.Frame?.ReplayedAtUtc,
                    replayTraceId = result.Frame?.ReplayTraceId,
                    replayCount = result.Frame?.ReplayCount ?? 0
                }),
                _ => Results.StatusCode(StatusCodes.Status500InternalServerError)
            };
        });

        // Deterministic reconciliation demo: create a stuck Reserved saga, then reconcile once.
        endpoints.MapPost("/api/demo/simulate-stuck-reservation", async Task<IResult> (
            StuckReservationRequest? request,
            IServiceProvider services,
            SimulatedClearinghouseGateway simulator,
            IOutboxStore outbox,
            ITenantContextAccessor tenantAccessor,
            CancellationToken ct) =>
        {
            var tenant = tenantAccessor.Current;
            if (tenant is null) return Results.BadRequest(new { error = "Tenant context missing." });

            InMemoryPaymentLedgerStore? ledger = services.GetService<InMemoryPaymentLedgerStore>();
            if (ledger is null)
            {
                return Results.Conflict(new { error = "Stuck-reservation demo is only available with the in-memory ledger (no SQL connection string configured)." });
            }

            Guid claimId = request?.ClaimId ?? Guid.NewGuid();
            Guid payerId = request?.PayerId ?? DemoDataSeeder.PrimaryPayerId;
            decimal amount = request?.Amount ?? 250m;
            string providerNpi = request?.ProviderNpi ?? "1234567890";
            string traceId = request?.TraceId ?? "demo-stuck";
            int ageSeconds = request?.AgeSeconds ?? 180;
            var status = Enum.TryParse<ClearinghouseSettlementStatus>(request?.ClearinghouseStatus, ignoreCase: true, out var parsed)
                ? parsed
                : ClearinghouseSettlementStatus.NotFound;

            var created = ledger.TryCreateStuckReservedSagaForDemo(
                tenant.TenantId,
                claimId,
                payerId,
                providerNpi,
                amount,
                traceId,
                DateTimeOffset.UtcNow.AddSeconds(-Math.Abs(ageSeconds)));

            if (created is null)
            {
                return Results.Conflict(new { error = "Could not create stuck reservation (duplicate claimId or insufficient liquidity)." });
            }

            simulator.SetStatus(tenant.TenantId, created.Value.Record.SagaId, claimId, status);
            await outbox.EnqueueAsync(
                tenant.TenantId,
                claimId,
                SettleClaimHandler.FundsReservedEvent,
                JsonSerializer.Serialize(new
                {
                    tenantId = tenant.TenantId,
                    sagaId = created.Value.Record.SagaId,
                    claimId,
                    payerId,
                    amount,
                    state = (int)SagaState.Reserved,
                    failureReason = (string?)null
                }),
                traceId,
                ct);

            return Results.Ok(new
            {
                tenantId = tenant.TenantId,
                created.Value.Record.SagaId,
                created.Value.Record.ClaimId,
                payerId,
                availableBalance = ledger.GetBalance(tenant.TenantId, payerId),
                clearinghouseStatus = status.ToString(),
                note = "Reserved saga created without ACH settlement. Run /api/demo/reconciliation/run to apply status-driven reconciliation."
            });
        });

        endpoints.MapPost("/api/demo/reconciliation/run", async (
            SagaReconciliationWorker worker,
            CancellationToken ct) =>
        {
            ReconciliationBatchResult result = await worker.ReconcileOnceAsync(ct);
            return Results.Ok(result);
        });

        return endpoints;
    }

    // S3903: demo-only binding record kept next to the routes that use it.
#pragma warning disable S3903
    internal sealed record StuckReservationRequest(
        Guid? ClaimId,
        Guid? PayerId,
        decimal? Amount,
        string? ProviderNpi,
        string? TraceId,
        int? AgeSeconds,
        string? ClearinghouseStatus);

    internal sealed record ReplayDeadLetterRequest(string? CorrectedPayload);
#pragma warning restore S3903
}
