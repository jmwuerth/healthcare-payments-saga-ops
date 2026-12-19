using Payments.Api.Tenancy;

namespace Payments.Api.Features.IngestClaimBatch;

public static class IngestClaimBatchEndpoints
{
    public static RouteHandlerBuilder MapIngestClaimBatch(this IEndpointRouteBuilder endpoints) =>
        endpoints.MapPost("/ingest-batch", async Task<IResult> (
            HttpRequest request,
            ClaimStreamIngestor ingestor,
            ITenantContextAccessor tenantAccessor,
            CancellationToken ct) =>
        {
            var tenant = tenantAccessor.Current;
            if (tenant is null) return Results.BadRequest(new { error = "Tenant context missing." });

            IngestResult result = await ingestor.IngestStreamAsync(request.Body, tenant.TenantId, ct);
            return Results.Accepted(value: result);
        });
}
