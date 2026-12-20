using Payments.Api.Ledger;
using Payments.Api.Tenancy;

namespace Payments.Api.Features.GetSagaStatus;

public static class GetSagaStatusEndpoints
{
    public static RouteHandlerBuilder MapGetSagaStatus(this IEndpointRouteBuilder endpoints) =>
        endpoints.MapGet("/api/sagas/{sagaId:guid}", async Task<IResult> (
            Guid sagaId,
            [Microsoft.AspNetCore.Mvc.FromServices] IPaymentLedgerStore ledger,
            [Microsoft.AspNetCore.Mvc.FromServices] ITenantContextAccessor tenantAccessor,
            CancellationToken ct) =>
        {
            var tenant = tenantAccessor.Current;
            if (tenant is null) return Results.BadRequest(new { error = "Tenant context missing." });

            SagaExecutionRecord? record = await ledger.GetSagaRecordAsync(tenant.TenantId, sagaId, ct);
            return record is null ? Results.NotFound() : Results.Ok(record);
        });
}
