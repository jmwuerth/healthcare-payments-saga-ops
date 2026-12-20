using Payments.Api.Ledger;
using Payments.Api.Tenancy;

namespace Payments.Api.Features.GetPayerBalance;

public static class GetPayerBalanceEndpoints
{
    public static RouteHandlerBuilder MapGetPayerBalance(this IEndpointRouteBuilder endpoints) =>
        endpoints.MapGet("/api/payers/{payerId:guid}/balance", (
            Guid payerId,
            [Microsoft.AspNetCore.Mvc.FromServices] IPaymentLedgerStore ledger,
            [Microsoft.AspNetCore.Mvc.FromServices] ITenantContextAccessor tenantAccessor) =>
        {
            var tenant = tenantAccessor.Current;
            if (tenant is null) return Results.BadRequest(new { error = "Tenant context missing." });

            return Results.Ok(new
            {
                tenantId = tenant.TenantId,
                payerId,
                availableBalance = ledger.GetBalance(tenant.TenantId, payerId)
            });
        });
}
