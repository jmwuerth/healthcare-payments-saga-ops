using Microsoft.AspNetCore.Mvc;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Ledger;
using Payments.Api.Tenancy;

namespace Payments.Api.Features.SettleClaim;

public static class SettleClaimEndpoints
{
    public static RouteHandlerBuilder MapSettleClaim(this IEndpointRouteBuilder endpoints) =>
        endpoints.MapPost("/settle", async Task<IResult> (
            ClaimPaymentCommand cmd,
            SettleClaimHandler handler,
            ITenantContextAccessor tenantAccessor,
            CancellationToken ct) =>
        {
            var tenant = tenantAccessor.Current;
            if (tenant is null) return Results.BadRequest(new { error = "Tenant context missing." });

            // The tenant comes from authenticated/request context, never from the JSON body.
            cmd = cmd with { TenantId = tenant.TenantId };
            SagaExecutionRecord result = await handler.ExecuteAsync(cmd, ct);
            if (result.State == SagaState.Settled) return Results.Ok(result);

            ProblemDetails problem = BuildProblem(result);
            return Results.Json(
                problem,
                contentType: "application/problem+json",
                statusCode: problem.Status ?? StatusCodes.Status409Conflict);
        });

    private static ProblemDetails BuildProblem(SagaExecutionRecord result)
    {
        int status = result.IsTransient
            ? StatusCodes.Status503ServiceUnavailable
            : StatusCodes.Status409Conflict;

        var problem = new ProblemDetails
        {
            Status = status,
            Title = result.IsTransient ? "Clearinghouse unavailable" : "Saga compensated",
            Detail = result.FailureReason ?? "The claim could not be settled.",
            Type = result.IsTransient ? "https://httpstatuses.io/503" : "https://httpstatuses.io/409",
            Instance = $"/api/claims/{result.ClaimId}"
        };

        // Keep the fields the existing Angular client and operators already read at the top level.
        problem.Extensions["tenantId"] = result.TenantId;
        problem.Extensions["failureReason"] = result.FailureReason;
        problem.Extensions["state"] = (int)result.State;
        problem.Extensions["isTransient"] = result.IsTransient;
        problem.Extensions["sagaId"] = result.SagaId;
        problem.Extensions["claimId"] = result.ClaimId;
        problem.Extensions["amount"] = result.Amount;
        problem.Extensions["traceId"] = result.TraceId;
        problem.Extensions["saga"] = result;
        return problem;
    }
}
