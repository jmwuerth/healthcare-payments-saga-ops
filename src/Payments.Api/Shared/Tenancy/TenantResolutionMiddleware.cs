using Microsoft.AspNetCore.Mvc;

namespace Payments.Api.Tenancy;

public sealed class TenantResolutionMiddleware(RequestDelegate next)
{
    private static readonly PathString Health = new("/health");
    private static readonly PathString HealthReady = new("/health/ready");

    public async Task InvokeAsync(HttpContext context)
    {
        if (IsExempt(context.Request.Path))
        {
            await next(context);
            return;
        }

        string? raw = ResolveRawTenant(context);
        if (string.IsNullOrWhiteSpace(raw) || !Guid.TryParse(raw.Trim(), out Guid tenantId) || tenantId == Guid.Empty)
        {
            var problem = new ProblemDetails
            {
                Status = StatusCodes.Status400BadRequest,
                Title = "Tenant required",
                Detail = $"Provide a valid GUID tenant identifier via '{TenantContextKeys.HeaderName}' header or authenticated '{TenantContextKeys.TenantClaimType}' claim.",
                Type = "https://httpstatuses.io/400"
            };
            problem.Extensions["traceId"] = context.TraceIdentifier;
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
            context.Response.ContentType = "application/problem+json";
            await context.Response.WriteAsJsonAsync(problem, options: null, contentType: "application/problem+json", cancellationToken: context.RequestAborted);
            return;
        }

        context.Items[TenantContextKeys.ItemKey] = new TenantContext(tenantId);
        context.Response.Headers["X-Tenant-Id"] = tenantId.ToString("D");
        await next(context);
    }

    internal static Guid? TryResolveTenantId(HttpContext context)
    {
        if (context.Items.TryGetValue(TenantContextKeys.ItemKey, out var existing) && existing is TenantContext tc)
            return tc.TenantId;
        string? raw = ResolveRawTenant(context);
        return Guid.TryParse(raw?.Trim(), out Guid tenantId) && tenantId != Guid.Empty ? tenantId : null;
    }

    private static string? ResolveRawTenant(HttpContext context)
    {
        string? claim = context.User.FindFirst(TenantContextKeys.TenantClaimType)?.Value;
        if (!string.IsNullOrWhiteSpace(claim)) return claim;
        if (context.Request.Headers.TryGetValue(TenantContextKeys.HeaderName, out var header))
            return header.ToString();
        return null;
    }

    private static bool IsExempt(PathString path) =>
        path.StartsWithSegments(Health) || path.StartsWithSegments(HealthReady);
}
