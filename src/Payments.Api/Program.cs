using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Threading.Channels;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.Http.Timeouts;
using Microsoft.AspNetCore.HttpOverrides;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.RateLimiting;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.Demo;
using Payments.Api.Features.GetPayerBalance;
using Payments.Api.Features.GetSagaStatus;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Features.SettleClaim;
using Payments.Api.IngestDeadLetter;
using Payments.Api.Ledger;
using Payments.Api.Observability;
using Payments.Api.Outbox;
using Payments.Api.Tenancy;

var builder = WebApplication.CreateBuilder(args);

// Do not advertise Kestrel version details.
builder.WebHost.ConfigureKestrel(options => options.AddServerHeader = false);

// Bounded Channel provides backpressure when inbound payment bursts exceed DB write throughput
var channel = Channel.CreateBounded<ClaimPaymentCommand>(new BoundedChannelOptions(10_000)
{
    FullMode = BoundedChannelFullMode.Wait,
    SingleReader = false,
    SingleWriter = false
});

builder.Services.AddSingleton(channel.Writer);
builder.Services.AddSingleton(channel.Reader);
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddHttpContextAccessor();
builder.Services.AddSingleton<ITenantContextAccessor, HttpTenantContextAccessor>();
builder.Services.AddSingleton<ClaimStreamIngestor>();
var useInMemory = builder.Configuration.GetValue<bool>("Persistence:UseInMemory");
var sqlConnectionString = builder.Configuration.GetConnectionString("PaymentsSql");
bool useSql = !useInMemory && !string.IsNullOrWhiteSpace(sqlConnectionString);

if (useSql)
{
    builder.Services.AddSingleton(new SqlConnectionFactory(sqlConnectionString!));
    builder.Services.AddSingleton<IPaymentLedgerStore, SqlPaymentLedgerStore>();
    builder.Services.AddSingleton<IOutboxStore, SqlOutboxStore>();
    builder.Services.AddSingleton<IIngestDeadLetterStore, SqlIngestDeadLetterStore>();
}
else
{
    builder.Services.AddSingleton<InMemoryPaymentLedgerStore>();
    builder.Services.AddSingleton<IPaymentLedgerStore>(sp => sp.GetRequiredService<InMemoryPaymentLedgerStore>());
    builder.Services.AddSingleton<InMemoryOutboxStore>();
    builder.Services.AddSingleton<IOutboxStore>(sp => sp.GetRequiredService<InMemoryOutboxStore>());
    builder.Services.AddSingleton<IIngestDeadLetterStore, InMemoryIngestDeadLetterStore>();
}

builder.Services.AddSingleton<SimulatedClearinghouseGateway>();

// ACH egress: jittered exponential retries, circuit breaker and a 2s per-attempt timeout.
// When Clearinghouse:BaseUrl is not configured the gateway delegates to the deterministic simulator.
builder.Services
    .AddHttpClient<IClearinghouseGateway, HttpClearinghouseGateway>(client =>
    {
        client.Timeout = Timeout.InfiniteTimeSpan; // per-attempt timeout is owned by the resilience pipeline
    })
    .AddResilienceHandler("AchClearinghouseGuard", AchResiliencePipeline.Configure);
builder.Services.AddSingleton<SettleClaimHandler>();
builder.Services.AddHostedService<ClaimBatchConsumerWorker>();
builder.Services.AddHostedService<OutboxRelayWorker>();
builder.Services.AddSingleton<SagaReconciliationWorker>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<SagaReconciliationWorker>());

// Makes the ActivitySources observable: trace ids become real W3C ids instead of echoed client values.
builder.Services.AddHostedService<ActivityListenerHostedService>();

// When running behind NGINX, honor forwarded client/proto headers so tenant partitioning,
// rate limiting, and audit logs see the original client identity and scheme.
// Trust is limited to the configured edge proxy network/address (do not trust arbitrary callers).
builder.Services.Configure<ForwardedHeadersOptions>(options =>
{
    options.ForwardedHeaders = ForwardedHeaders.XForwardedFor | ForwardedHeaders.XForwardedProto;
    options.ForwardLimit = 1;

    options.KnownIPNetworks.Clear();
    options.KnownProxies.Clear();

    string? trustedProxyIp = builder.Configuration["Edge:TrustedProxyIp"];
    if (IPAddress.TryParse(trustedProxyIp, out IPAddress? proxyIp))
    {
        options.KnownProxies.Add(proxyIp);
    }

    string? trustedProxyCidr = builder.Configuration["Edge:TrustedProxyCidr"];
    if (!string.IsNullOrWhiteSpace(trustedProxyCidr))
    {
        var parts = trustedProxyCidr.Split('/', 2, StringSplitOptions.TrimEntries);
        if (parts.Length == 2
            && IPAddress.TryParse(parts[0], out IPAddress? networkIp)
            && int.TryParse(parts[1], out int prefixLength))
        {
            options.KnownIPNetworks.Add(new System.Net.IPNetwork(networkIp, prefixLength));
        }
    }
});

// Development-only payer liquidity so a fresh clone can exercise the success path.
builder.Services.AddHostedService<DemoDataSeeder>();

// Token-bucket edge limiter, partitioned by tenant. QueueLimit = 0 rejects immediately
// instead of queueing a thundering herd, and one noisy tenant cannot starve another tenant.
builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.AddPolicy("PaymentIngressPolicy", context =>
    {
        Guid? tenantId = TenantResolutionMiddleware.TryResolveTenantId(context);
        string partitionKey = tenantId?.ToString("D")
            ?? $"ip:{context.Connection.RemoteIpAddress?.ToString() ?? "loopback"}";
        return RateLimitPartition.GetTokenBucketLimiter(partitionKey, _ => new TokenBucketRateLimiterOptions
        {
            TokenLimit = 100,
            TokensPerPeriod = 50,
            ReplenishmentPeriod = TimeSpan.FromSeconds(1),
            AutoReplenishment = true,
            QueueLimit = 0,
            QueueProcessingOrder = QueueProcessingOrder.OldestFirst
        });
    });

    options.OnRejected = async (context, token) =>
    {
        // Crypto RNG (SCS0005-safe) yields an inclusive 1-5 second Retry-After jitter.
        int retryAfter = RandomNumberGenerator.GetInt32(1, 6);
        context.HttpContext.Response.StatusCode = StatusCodes.Status429TooManyRequests;
        context.HttpContext.Response.Headers.RetryAfter = retryAfter.ToString(CultureInfo.InvariantCulture);

        var problem = new ProblemDetails
        {
            Status = StatusCodes.Status429TooManyRequests,
            Title = "Too many requests",
            Detail = "Ingress token bucket exhausted. Retry after the advertised delay.",
            Type = "https://httpstatuses.io/429"
        };
        problem.Extensions["retryAfterSeconds"] = retryAfter;

        await context.HttpContext.Response.WriteAsJsonAsync(
            problem,
            options: null,
            contentType: "application/problem+json",
            cancellationToken: token);
    };
});

// Bounds a whole request, including ACH retries, so a hung dependency cannot pin a connection forever.
builder.Services.AddRequestTimeouts(options =>
{
    options.DefaultPolicy = new RequestTimeoutPolicy
    {
        Timeout = TimeSpan.FromSeconds(15),
        TimeoutStatusCode = StatusCodes.Status504GatewayTimeout
    };
});

var app = builder.Build();

// Apply forwarded headers before tenant resolution/rate limiting so client IP/scheme are correct.
app.UseForwardedHeaders();

// Tenant resolution precedes admission control so the limiter can partition by tenant.
app.UseMiddleware<TenantResolutionMiddleware>();
app.UseRateLimiter();
app.UseRequestTimeouts();

app.MapGet("/health", () => Results.Ok(new { status = "ok", service = "payments-api", utc = DateTimeOffset.UtcNow }));
app.MapGet("/health/ready", () => Results.Ok(new { status = "ready" }));

var claims = app.MapGroup("/api/claims").RequireRateLimiting("PaymentIngressPolicy");
claims.MapSettleClaim();
claims.MapIngestClaimBatch();
app.MapGetPayerBalance();
app.MapGetSagaStatus();

if (app.Environment.IsDevelopment())
{
    app.MapDemoEndpoints();
}

await app.RunAsync();

// Exposed for WebApplicationFactory-based integration tests.
public partial class Program
{
    protected Program() { }
}
