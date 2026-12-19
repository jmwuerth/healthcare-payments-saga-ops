using System.Security.Claims;
using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Payments.Api.Tenancy;
using Xunit;

namespace Payments.Tests;

public sealed class TenantResolutionTests
{
    [Fact]
    public async Task MissingTenant_ShouldReturnProblemDetailsWithoutCallingNext()
    {
        var context = new DefaultHttpContext();
        context.Request.Path = "/api/claims/settle";
        context.Response.Body = new MemoryStream();
        bool nextCalled = false;
        var middleware = new TenantResolutionMiddleware(_ =>
        {
            nextCalled = true;
            return Task.CompletedTask;
        });

        await middleware.InvokeAsync(context);

        Assert.False(nextCalled);
        Assert.Equal(StatusCodes.Status400BadRequest, context.Response.StatusCode);
        Assert.Equal("application/problem+json", context.Response.ContentType);
        context.Response.Body.Position = 0;
        using JsonDocument problem = await JsonDocument.ParseAsync(context.Response.Body);
        Assert.Equal("Tenant required", problem.RootElement.GetProperty("title").GetString());
        Assert.Equal(400, problem.RootElement.GetProperty("status").GetInt32());
        Assert.False(string.IsNullOrWhiteSpace(problem.RootElement.GetProperty("traceId").GetString()));
    }

    [Fact]
    public async Task InvalidTenant_ShouldReturn400()
    {
        var context = new DefaultHttpContext();
        context.Request.Path = "/api/claims/settle";
        context.Request.Headers[TenantContextKeys.HeaderName] = "not-a-guid";
        context.Response.Body = new MemoryStream();
        var middleware = new TenantResolutionMiddleware(_ => Task.CompletedTask);

        await middleware.InvokeAsync(context);

        Assert.Equal(StatusCodes.Status400BadRequest, context.Response.StatusCode);
    }

    [Fact]
    public async Task TidClaim_ShouldTakePrecedenceOverHeader()
    {
        Guid claimTenant = Guid.NewGuid();
        Guid headerTenant = Guid.NewGuid();
        var context = new DefaultHttpContext();
        context.Request.Path = "/api/claims/settle";
        context.Request.Headers[TenantContextKeys.HeaderName] = headerTenant.ToString("D");
        context.User = new ClaimsPrincipal(new ClaimsIdentity(
            [new Claim(TenantContextKeys.TenantClaimType, claimTenant.ToString("D"))],
            authenticationType: "test"));
        var middleware = new TenantResolutionMiddleware(_ => Task.CompletedTask);

        await middleware.InvokeAsync(context);

        var resolved = Assert.IsType<TenantContext>(context.Items[TenantContextKeys.ItemKey]);
        Assert.Equal(claimTenant, resolved.TenantId);
        Assert.Equal(claimTenant.ToString("D"), context.Response.Headers[TenantContextKeys.HeaderName].ToString());
    }

    [Theory]
    [InlineData("/health")]
    [InlineData("/health/ready")]
    public async Task HealthPaths_ShouldBypassTenantRequirement(string path)
    {
        var context = new DefaultHttpContext();
        context.Request.Path = path;
        context.Response.Body = new MemoryStream();
        bool nextCalled = false;
        var middleware = new TenantResolutionMiddleware(_ =>
        {
            nextCalled = true;
            return Task.CompletedTask;
        });

        await middleware.InvokeAsync(context);

        Assert.True(nextCalled);
        Assert.False(context.Items.ContainsKey(TenantContextKeys.ItemKey));
        Assert.Equal(StatusCodes.Status200OK, context.Response.StatusCode);
    }
}
