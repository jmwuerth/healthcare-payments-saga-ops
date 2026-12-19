namespace Payments.Api.Tenancy;

public sealed record TenantContext(Guid TenantId);

public static class TenantContextKeys
{
    public const string ItemKey = "tenant-context";
    public const string HeaderName = "X-Tenant-Id";
    public const string TenantClaimType = "tid";
}

public interface ITenantContextAccessor
{
    TenantContext? Current { get; }
}

public sealed class HttpTenantContextAccessor(IHttpContextAccessor httpContextAccessor) : ITenantContextAccessor
{
    public TenantContext? Current =>
        httpContextAccessor.HttpContext?.Items[TenantContextKeys.ItemKey] as TenantContext;
}
