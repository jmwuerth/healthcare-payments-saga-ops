using System.Globalization;
using System.Security.Cryptography;
using System.Threading.Channels;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.Http.Timeouts;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.RateLimiting;
using Payments.Api.Hosting;
using Payments.Api.Outbox;
using Payments.Api.Pipelines;
using Payments.Api.Sagas;

var builder = WebApplication.CreateBuilder(args);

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
builder.Services.AddSingleton<ClaimStreamIngestor>();
builder.Services.AddSingleton<InMemoryPaymentLedgerStore>();
builder.Services.AddSingleton<IPaymentLedgerStore>(sp => sp.GetRequiredService<InMemoryPaymentLedgerStore>());
builder.Services.AddSingleton<SimulatedClearinghouseGateway>();

// ACH egress: jittered exponential retries, circuit breaker and a 2s per-attempt timeout.
// When Clearinghouse:BaseUrl is not configured the gateway delegates to the deterministic simulator.
builder.Services
    .AddHttpClient<IClearinghouseGateway, HttpClearinghouseGateway>(client =>
    {
        client.Timeout = Timeout.InfiniteTimeSpan; // per-attempt timeout is owned by the resilience pipeline
    })
    .AddResilienceHandler("AchClearinghouseGuard", AchResiliencePipeline.Configure);

builder.Services.AddSingleton<InMemoryOutboxStore>();
builder.Services.AddSingleton<IOutboxStore>(sp => sp.GetRequiredService<InMemoryOutboxStore>());
builder.Services.AddSingleton<ClaimPaymentSagaOrchestrator>();
builder.Services.AddHostedService<ClaimSagaConsumerWorker>();
builder.Services.AddHostedService<OutboxRelayWorker>();
builder.Services.AddSingleton<SagaReconciliationWorker>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<SagaReconciliationWorker>());

// Makes the ActivitySources observable: trace ids become real W3C ids instead of echoed client values.
builder.Services.AddHostedService<ActivityListenerHostedService>();

// Development-only payer liquidity so a fresh clone can exercise the success path.
builder.Services.AddHostedService<DemoDataSeeder>();

// Token-bucket edge limiter, partitioned per client. QueueLimit = 0 rejects immediately
// instead of queueing a thundering herd, and one noisy client cannot starve every other tenant.
builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.AddPolicy("PaymentIngressPolicy", context =>
    {
        string partitionKey = context.Connection.RemoteIpAddress?.ToString() ?? "loopback";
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
app.UseRateLimiter();
app.UseRequestTimeouts();

app.MapGet("/health", () => Results.Ok(new { status = "ok", service = "payments-api", utc = DateTimeOffset.UtcNow }));
app.MapGet("/health/ready", () => Results.Ok(new { status = "ready" }));

var claims = app.MapGroup("/api/claims").RequireRateLimiting("PaymentIngressPolicy");

claims.MapPost("/ingest-batch", async (HttpRequest request, ClaimStreamIngestor ingestor, CancellationToken ct) =>
{
    IngestResult result = await ingestor.IngestStreamAsync(request.Body, ct);
    return Results.Accepted(value: result);
});

claims.MapPost("/settle", async Task<IResult> (
    ClaimPaymentCommand cmd,
    ClaimPaymentSagaOrchestrator orchestrator,
    CancellationToken ct) =>
{
    SagaExecutionRecord result = await orchestrator.ExecuteAsync(cmd, ct);
    if (result.State == SagaState.Settled) return Results.Ok(result);

    ProblemDetails problem = BuildProblem(result);
    return Results.Json(
        problem,
        contentType: "application/problem+json",
        statusCode: problem.Status ?? StatusCodes.Status409Conflict);
});

var payers = app.MapGroup("/api/payers");
payers.MapGet("/{payerId:guid}/balance", (Guid payerId, InMemoryPaymentLedgerStore ledger) =>
    Results.Ok(new { payerId, availableBalance = ledger.GetBalance(payerId) }));

app.MapGet("/api/sagas/{sagaId:guid}", async Task<IResult> (
    Guid sagaId,
    InMemoryPaymentLedgerStore ledger,
    CancellationToken ct) =>
{
    SagaExecutionRecord? record = await ledger.GetSagaRecordAsync(sagaId, ct);
    return record is null ? Results.NotFound() : Results.Ok(record);
});

if (app.Environment.IsDevelopment())
{
    // Demo affordances: top up liquidity and inspect the outbox without a database.
    app.MapPost("/api/demo/seed", (InMemoryPaymentLedgerStore ledger, IConfiguration configuration) =>
    {
        DemoDataSeeder.Seed(ledger, configuration);
        return Results.Ok(new
        {
            payerId = DemoDataSeeder.PrimaryPayerId,
            availableBalance = ledger.GetBalance(DemoDataSeeder.PrimaryPayerId)
        });
    });

    app.MapGet("/api/demo/outbox", (InMemoryOutboxStore outbox) => Results.Ok(outbox.Snapshot()));

    // Deterministic reconciliation demo: create a stuck Reserved saga, then reconcile once.
    app.MapPost("/api/demo/simulate-stuck-reservation", async (
        StuckReservationRequest? request,
        InMemoryPaymentLedgerStore ledger,
        SimulatedClearinghouseGateway simulator,
        IOutboxStore outbox,
        IConfiguration configuration,
        CancellationToken ct) =>
    {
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

        simulator.SetStatus(created.Value.Record.SagaId, claimId, status);
        await outbox.EnqueueAsync(
            claimId,
            ClaimPaymentSagaOrchestrator.FundsReservedEvent,
            System.Text.Json.JsonSerializer.Serialize(new
            {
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
            created.Value.Record.SagaId,
            created.Value.Record.ClaimId,
            payerId,
            availableBalance = ledger.GetBalance(payerId),
            clearinghouseStatus = status.ToString(),
            note = "Reserved saga created without ACH settlement. Run /api/demo/reconciliation/run to apply status-driven reconciliation."
        });
    });

    app.MapPost("/api/demo/reconciliation/run", async (SagaReconciliationWorker worker, CancellationToken ct) =>
    {
        ReconciliationBatchResult result = await worker.ReconcileOnceAsync(ct);
        return Results.Ok(result);
    });
}

await app.RunAsync();

static ProblemDetails BuildProblem(SagaExecutionRecord result)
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

// Exposed for WebApplicationFactory-based integration tests.
public partial class Program
{
    protected Program() { }
}

// S3903: top-level program host file; record kept local for demo endpoint binding.
#pragma warning disable S3903
internal sealed record StuckReservationRequest(
    Guid? ClaimId,
    Guid? PayerId,
    decimal? Amount,
    string? ProviderNpi,
    string? TraceId,
    int? AgeSeconds,
    string? ClearinghouseStatus);
#pragma warning restore S3903

