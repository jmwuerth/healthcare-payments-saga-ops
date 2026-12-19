using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.Demo;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Ledger;
using Payments.Api.Observability;
using Payments.Api.Outbox;
using Xunit;

namespace Payments.Tests;

public sealed class ResilienceAndThunderingHerdTests
{
    [Fact]
    public async Task PaymentIngressRateLimiter_ShouldShedBurstWith429AndJitteredRetryAfter()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using var client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));

        // PaymentIngressPolicy has TokenLimit = 100 and QueueLimit = 0
        // firing 120 concurrent requests guarantees immediate 429 load shedding.
        var requests = Enumerable.Range(0, 120).Select(_ =>
            client.PostAsJsonAsync("/api/claims/settle", new
            {
                claimId = Guid.NewGuid(),
                payerId = Guid.NewGuid(),
                providerNpi = "1234567890",
                amount = 100m,
                traceId = "trace-rl"
            }));

        var responses = await Task.WhenAll(requests);
        var throttled = responses.Where(r => r.StatusCode == HttpStatusCode.TooManyRequests).ToList();

        Assert.NotEmpty(throttled);
        Assert.All(throttled, res =>
        {
            Assert.True(res.Headers.TryGetValues("Retry-After", out var values));
            int retryAfter = int.Parse(values.Single(), CultureInfo.InvariantCulture);
            Assert.InRange(retryAfter, 1, 5); // Proves randomized jitter (1–5s)
        });
    }

    [Fact]
    public async Task PaymentIngressRateLimiter_ShouldPartitionBurstByTenant()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using var noisy = factory.CreateClient();
        using var quiet = factory.CreateClient();
        noisy.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));
        quiet.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Other.ToString("D"));

        static Task<HttpResponseMessage[]> BurstAsync(HttpClient client, int count) =>
            Task.WhenAll(Enumerable.Range(0, count).Select(_ => client.PostAsync(
                "/api/claims/ingest-batch",
                new StringContent(string.Empty, System.Text.Encoding.UTF8, "application/x-ndjson"))));

        HttpResponseMessage[] noisyResponses = await BurstAsync(noisy, 120);
        Assert.Contains(noisyResponses, r => r.StatusCode == HttpStatusCode.TooManyRequests);

        // A different tenant owns a separate token bucket and is unaffected by the first tenant's burst.
        HttpResponseMessage[] quietResponses = await BurstAsync(quiet, 20);
        Assert.DoesNotContain(quietResponses, r => r.StatusCode == HttpStatusCode.TooManyRequests);
    }

    [Fact]
    public async Task ClearinghouseOutage_ShouldTripCircuitBreakerAndCompensateFunds()
    {
        // Real resilience pipeline, stubbed transport: every attempt returns 503.
        var handler = new AlwaysUnavailableHandler();
        var services = new ServiceCollection();
        services.AddSingleton<SimulatedClearinghouseGateway>();
        services.AddSingleton<IConfiguration>(new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Clearinghouse:BaseUrl"] = "http://ach.test"
            })
            .Build());
        services.AddHttpClient<IClearinghouseGateway, HttpClearinghouseGateway>()
            .ConfigureHttpClient(client => client.BaseAddress = new Uri("http://ach.test"))
            .ConfigurePrimaryHttpMessageHandler(() => handler)
            .AddResilienceHandler("AchClearinghouseGuard", AchResiliencePipeline.Configure);

        using var provider = services.BuildServiceProvider();

        var store = new InMemoryPaymentLedgerStore();
        var payerId = Guid.NewGuid();
        store.SeedPayerBalance(TestTenant.Default, payerId, 10_000m);

        var orchestrator = new SettleClaimHandler(
            store,
            provider.GetRequiredService<IClearinghouseGateway>(),
            new InMemoryOutboxStore(TimeProvider.System),
            NullLogger<SettleClaimHandler>.Instance);

        // First claim exhausts the retries and feeds the breaker's sampling window.
        var first = await orchestrator.ExecuteAsync(
            new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 1_000m, "trace-outage-1"),
            CancellationToken.None);

        Assert.Equal(SagaState.Compensated, first.State);
        Assert.False(first.IsTransient);
        Assert.Equal(10_000m, store.GetBalance(TestTenant.Default, payerId));

        // Second claim hits the open circuit and must fail fast with compensation.
        var second = await orchestrator.ExecuteAsync(
            new ClaimPaymentCommand(TestTenant.Default, Guid.NewGuid(), payerId, "1234567890", 1_000m, "trace-outage-2"),
            CancellationToken.None);

        Assert.Equal(SagaState.Compensated, second.State);
        Assert.True(second.IsTransient);
        Assert.Equal(10_000m, store.GetBalance(TestTenant.Default, payerId));
        Assert.True(handler.CallCount >= 4);
    }

    [Fact]
    public async Task ConcurrentDuplicateClaimIds_ShouldCoalesceIntoSingleClearinghouseExecution()
    {
        var store = new InMemoryPaymentLedgerStore();
        var payerId = Guid.NewGuid();
        store.SeedPayerBalance(TestTenant.Default, payerId, 100_000m);

        var clearinghouse = new DelayingCountingClearinghouse();
        var orchestrator = new SettleClaimHandler(
            store,
            clearinghouse,
            new InMemoryOutboxStore(TimeProvider.System),
            NullLogger<SettleClaimHandler>.Instance);

        var claimId = Guid.NewGuid();
        var tasks = Enumerable.Range(0, 50).Select(_ => orchestrator.ExecuteAsync(
            new ClaimPaymentCommand(TestTenant.Default, claimId, payerId, "1234567890", 125m, "trace-coalesce"),
            CancellationToken.None));

        var results = await Task.WhenAll(tasks);

        Assert.Equal(1, clearinghouse.CallCount);
        Assert.All(results, r => Assert.Equal(SagaState.Settled, r.State));
        Assert.Single(results.Select(r => r.SagaId).Distinct());
        Assert.Equal(99_875m, store.GetBalance(TestTenant.Default, payerId));
    }

    private sealed class AlwaysUnavailableHandler : HttpMessageHandler
    {
        private int _callCount;

        public int CallCount => Volatile.Read(ref _callCount);

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _callCount);
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable));
        }
    }

    private sealed class DelayingCountingClearinghouse : IClearinghouseGateway
    {
        private int _callCount;

        public int CallCount => Volatile.Read(ref _callCount);

        public async Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct)
        {
            Interlocked.Increment(ref _callCount);
            await Task.Delay(50, ct);
            return true;
        }

        public Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct) =>
            Task.FromResult(new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Settled));
    }
}
