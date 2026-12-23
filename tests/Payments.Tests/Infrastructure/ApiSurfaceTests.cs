using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using Payments.Api.Clearinghouse;
using Payments.Api.Features.Demo;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Ledger;
using Payments.Api.Observability;
using Xunit;

namespace Payments.Tests;

public sealed class ApiSurfaceTests
{
    [Fact]
    public async Task Health_ShouldReturnOk()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();

        HttpResponseMessage response = await client.GetAsync("/health");

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task Settle_ShouldReturn200MoveBalanceAndExposeTheSagaReadModel()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));

        decimal before = await GetBalanceAsync(client);

        HttpResponseMessage response = await client.PostAsJsonAsync("/api/claims/settle", new
        {
            claimId = Guid.NewGuid(),
            payerId = DemoDataSeeder.PrimaryPayerId,
            providerNpi = "1234567890",
            amount = 100m,
            traceId = "client-supplied-trace"
        });

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        SagaResultDto result = (await response.Content.ReadFromJsonAsync<SagaResultDto>())!;
        Assert.Equal(SagaState.Settled, result.State);

        // The trace id is now produced by the server-side span, not echoed from the request body.
        Assert.NotEqual("client-supplied-trace", result.TraceId);
        Assert.Equal(before - 100m, await GetBalanceAsync(client));

        HttpResponseMessage sagaResponse = await client.GetAsync($"/api/sagas/{result.SagaId}");
        Assert.Equal(HttpStatusCode.OK, sagaResponse.StatusCode);
        SagaResultDto saga = (await sagaResponse.Content.ReadFromJsonAsync<SagaResultDto>())!;
        Assert.Equal(SagaState.Settled, saga.State);
        Assert.Equal(result.ClaimId, saga.ClaimId);
    }

    [Fact]
    public async Task Settle_Compensated_ShouldReturnProblemDetailsWithSagaExtension()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));

        decimal before = await GetBalanceAsync(client);

        HttpResponseMessage response = await client.PostAsJsonAsync("/api/claims/settle", new
        {
            claimId = Guid.NewGuid(),
            payerId = DemoDataSeeder.PrimaryPayerId,
            providerNpi = "9990000000",
            amount = 250m,
            traceId = "trace-compensated"
        });

        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);

        using JsonDocument document = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        JsonElement root = document.RootElement;

        Assert.Equal(3, root.GetProperty("state").GetInt32());
        Assert.False(string.IsNullOrWhiteSpace(root.GetProperty("failureReason").GetString()));
        Assert.True(root.TryGetProperty("saga", out JsonElement saga));
        Assert.Equal(3, saga.GetProperty("state").GetInt32());

        // Compensation restored the semantic lock.
        Assert.Equal(before, await GetBalanceAsync(client));
    }

    [Fact]
    public async Task IngestBatch_WithPoisonFrame_ShouldReturn202WithQueuedAndRejectedCounts()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));

        string ndjson =
            $"{{\"claimId\":\"{Guid.NewGuid()}\",\"payerId\":\"{DemoDataSeeder.PrimaryPayerId}\",\"providerNpi\":\"1234567890\",\"amount\":10}}\n"
            + "{ not-json }\n";

        using var content = new StringContent(ndjson, Encoding.UTF8, "application/x-ndjson");
        HttpResponseMessage response = await client.PostAsync("/api/claims/ingest-batch", content);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        IngestResult result = (await response.Content.ReadFromJsonAsync<IngestResult>())!;
        Assert.Equal(1, result.Queued);
        Assert.Equal(1, result.Rejected);
    }

    [Fact]
    public async Task IngestBatch_PoisonFrame_ShouldBeInspectableInDemoDlq_ByTenant()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient tenantA = factory.CreateClient();
        tenantA.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));
        using HttpClient tenantB = factory.CreateClient();
        tenantB.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Other.ToString("D"));

        using var content = new StringContent("{ not-json }\n", Encoding.UTF8, "application/x-ndjson");
        HttpResponseMessage ingest = await tenantA.PostAsync("/api/claims/ingest-batch", content);
        Assert.Equal(HttpStatusCode.Accepted, ingest.StatusCode);

        HttpResponseMessage dlqResponse = await tenantA.GetAsync("/api/demo/ingest-dlq");
        Assert.Equal(HttpStatusCode.OK, dlqResponse.StatusCode);
        using JsonDocument dlq = JsonDocument.Parse(await dlqResponse.Content.ReadAsStringAsync());
        JsonElement row = Assert.Single(dlq.RootElement.EnumerateArray());
        Assert.Equal(TestTenant.Default.ToString("D"), row.GetProperty("tenantId").GetString());
        Assert.Equal("MalformedFrame", row.GetProperty("failureReason").GetString());
        Assert.Equal("Quarantined", row.GetProperty("status").GetString());
        Assert.False(string.IsNullOrWhiteSpace(row.GetProperty("payloadHash").GetString()));
        Assert.Equal("{ not-json }", Encoding.UTF8.GetString(Convert.FromBase64String(row.GetProperty("payloadBase64").GetString()!)));

        HttpResponseMessage otherDlq = await tenantB.GetAsync("/api/demo/ingest-dlq");
        using JsonDocument otherDoc = JsonDocument.Parse(await otherDlq.Content.ReadAsStringAsync());
        Assert.Empty(otherDoc.RootElement.EnumerateArray());
    }

    [Fact]
    public async Task IngestDlq_Replay_ShouldTransitionToReplayed_AndBeIdempotent()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));

        using var content = new StringContent("{ not-json }\n", Encoding.UTF8, "application/x-ndjson");
        HttpResponseMessage ingest = await client.PostAsync("/api/claims/ingest-batch", content);
        Assert.Equal(HttpStatusCode.Accepted, ingest.StatusCode);

        HttpResponseMessage dlqResponse = await client.GetAsync("/api/demo/ingest-dlq");
        using JsonDocument dlq = JsonDocument.Parse(await dlqResponse.Content.ReadAsStringAsync());
        JsonElement row = Assert.Single(dlq.RootElement.EnumerateArray());
        Guid deadLetterId = row.GetProperty("deadLetterId").GetGuid();

        string corrected = $"{{\"claimId\":\"{Guid.NewGuid()}\",\"payerId\":\"{DemoDataSeeder.PrimaryPayerId}\",\"providerNpi\":\"1234567890\",\"amount\":10}}";
        HttpResponseMessage replay = await client.PostAsJsonAsync($"/api/demo/ingest-dlq/{deadLetterId}/replay", new { correctedPayload = corrected });
        Assert.Equal(HttpStatusCode.OK, replay.StatusCode);
        using JsonDocument replayDoc = JsonDocument.Parse(await replay.Content.ReadAsStringAsync());
        Assert.Equal("Replayed", replayDoc.RootElement.GetProperty("status").GetString());
        Assert.Equal(1, replayDoc.RootElement.GetProperty("replayCount").GetInt32());
        Assert.False(string.IsNullOrWhiteSpace(replayDoc.RootElement.GetProperty("replayTraceId").GetString()));

        HttpResponseMessage replayAgain = await client.PostAsJsonAsync($"/api/demo/ingest-dlq/{deadLetterId}/replay", new { correctedPayload = corrected });
        Assert.Equal(HttpStatusCode.OK, replayAgain.StatusCode);
        using JsonDocument replayAgainDoc = JsonDocument.Parse(await replayAgain.Content.ReadAsStringAsync());
        Assert.True(replayAgainDoc.RootElement.GetProperty("alreadyReplayed").GetBoolean());
        Assert.Equal(1, replayAgainDoc.RootElement.GetProperty("replayCount").GetInt32());

        HttpResponseMessage dlqAfter = await client.GetAsync("/api/demo/ingest-dlq");
        using JsonDocument afterDoc = JsonDocument.Parse(await dlqAfter.Content.ReadAsStringAsync());
        JsonElement afterRow = Assert.Single(afterDoc.RootElement.EnumerateArray());
        Assert.Equal("Replayed", afterRow.GetProperty("status").GetString());
        Assert.Equal(1, afterRow.GetProperty("replayCount").GetInt32());
    }

    [Fact]
    public async Task IngestDlq_Replay_InvalidPayload_ShouldReturn422_AndRemainQuarantined()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));

        using var content = new StringContent("{ not-json }\n", Encoding.UTF8, "application/x-ndjson");
        await client.PostAsync("/api/claims/ingest-batch", content);
        using JsonDocument dlq = JsonDocument.Parse(await (await client.GetAsync("/api/demo/ingest-dlq")).Content.ReadAsStringAsync());
        Guid deadLetterId = Assert.Single(dlq.RootElement.EnumerateArray()).GetProperty("deadLetterId").GetGuid();

        HttpResponseMessage replay = await client.PostAsJsonAsync($"/api/demo/ingest-dlq/{deadLetterId}/replay", new { correctedPayload = "{ still-bad-json }" });
        Assert.Equal(HttpStatusCode.UnprocessableEntity, replay.StatusCode);
        using JsonDocument body = JsonDocument.Parse(await replay.Content.ReadAsStringAsync());
        Assert.Equal("Quarantined", body.RootElement.GetProperty("status").GetString());

        using JsonDocument after = JsonDocument.Parse(await (await client.GetAsync("/api/demo/ingest-dlq")).Content.ReadAsStringAsync());
        Assert.Equal("Quarantined", Assert.Single(after.RootElement.EnumerateArray()).GetProperty("status").GetString());
    }

    [Fact]
    public async Task IngestDlq_Replay_CrossTenant_ShouldReturn404()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient tenantA = factory.CreateClient();
        tenantA.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));
        using HttpClient tenantB = factory.CreateClient();
        tenantB.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Other.ToString("D"));

        using var content = new StringContent("{ not-json }\n", Encoding.UTF8, "application/x-ndjson");
        await tenantA.PostAsync("/api/claims/ingest-batch", content);
        using JsonDocument dlq = JsonDocument.Parse(await (await tenantA.GetAsync("/api/demo/ingest-dlq")).Content.ReadAsStringAsync());
        Guid deadLetterId = Assert.Single(dlq.RootElement.EnumerateArray()).GetProperty("deadLetterId").GetGuid();

        HttpResponseMessage replay = await tenantB.PostAsJsonAsync($"/api/demo/ingest-dlq/{deadLetterId}/replay", new { correctedPayload = "{\"claimId\":\"00000000-0000-0000-0000-000000000001\",\"payerId\":\"11111111-1111-1111-1111-111111111111\",\"providerNpi\":\"1234567890\",\"amount\":1}" });
        Assert.Equal(HttpStatusCode.NotFound, replay.StatusCode);
    }

    [Fact]
    public async Task DemoEndpoints_SeedOutboxAndDlqReplay_ShouldWork_ForTenant()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));

        HttpResponseMessage seed = await client.PostAsync("/api/demo/seed", content: null);
        Assert.Equal(HttpStatusCode.OK, seed.StatusCode);

        using var bad = new StringContent("{ not-json }\n", Encoding.UTF8, "application/x-ndjson");
        await client.PostAsync("/api/claims/ingest-batch", bad);
        using JsonDocument dlq = JsonDocument.Parse(await (await client.GetAsync("/api/demo/ingest-dlq")).Content.ReadAsStringAsync());
        Guid deadLetterId = Assert.Single(dlq.RootElement.EnumerateArray()).GetProperty("deadLetterId").GetGuid();

        HttpResponseMessage replayMissing = await client.PostAsJsonAsync($"/api/demo/ingest-dlq/{Guid.NewGuid()}/replay", new { correctedPayload = "{\"claimId\":\"00000000-0000-0000-0000-000000000001\",\"payerId\":\"11111111-1111-1111-1111-111111111111\",\"providerNpi\":\"1234567890\",\"amount\":1}" });
        Assert.Equal(HttpStatusCode.NotFound, replayMissing.StatusCode);

        HttpResponseMessage replayEmpty = await client.PostAsJsonAsync($"/api/demo/ingest-dlq/{deadLetterId}/replay", new { correctedPayload = "" });
        Assert.Equal(HttpStatusCode.UnprocessableEntity, replayEmpty.StatusCode);

        HttpResponseMessage outbox = await client.GetAsync("/api/demo/outbox");
        Assert.Equal(HttpStatusCode.OK, outbox.StatusCode);
    }

    [Fact]
    public async Task TenantlessRequest_ShouldReturn400ProblemDetails()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();

        HttpResponseMessage response = await client.GetAsync($"/api/payers/{DemoDataSeeder.PrimaryPayerId}/balance");

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        using JsonDocument problem = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        Assert.Equal("Tenant required", problem.RootElement.GetProperty("title").GetString());
        Assert.False(string.IsNullOrWhiteSpace(problem.RootElement.GetProperty("traceId").GetString()));
    }

    [Fact]
    public async Task SagaRead_ShouldNotExposeAnotherTenantsSaga()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient owner = factory.CreateClient();
        owner.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));
        using HttpClient other = factory.CreateClient();
        other.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Other.ToString("D"));

        HttpResponseMessage response = await owner.PostAsJsonAsync("/api/claims/settle", new
        {
            claimId = Guid.NewGuid(),
            payerId = DemoDataSeeder.PrimaryPayerId,
            providerNpi = "1234567890",
            amount = 10m,
            traceId = "tenant-scope"
        });
        SagaResultDto result = (await response.Content.ReadFromJsonAsync<SagaResultDto>())!;
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(TestTenant.Default, result.TenantId);

        Assert.Equal(HttpStatusCode.NotFound, (await other.GetAsync($"/api/sagas/{result.SagaId}")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await owner.GetAsync($"/api/sagas/{result.SagaId}")).StatusCode);
        Assert.Equal(0m, (await other.GetFromJsonAsync<BalanceDto>($"/api/payers/{DemoDataSeeder.PrimaryPayerId}/balance"))!.AvailableBalance);
    }

    private static async Task<decimal> GetBalanceAsync(HttpClient client)
    {
        BalanceDto balance = (await client.GetFromJsonAsync<BalanceDto>(
            $"/api/payers/{DemoDataSeeder.PrimaryPayerId}/balance"))!;
        return balance.AvailableBalance;
    }

    private sealed record SagaResultDto(
        Guid TenantId,
        Guid SagaId,
        Guid ClaimId,
        decimal Amount,
        SagaState State,
        string TraceId,
        string? FailureReason,
        bool IsTransient);

    private sealed record BalanceDto(Guid PayerId, decimal AvailableBalance);

    [Fact]
    public async Task DemoEndpoints_SimulateStuckAndReconcile_ShouldWork()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));

        await client.PostAsync("/api/demo/seed", content: null);
        HttpResponseMessage stuck = await client.PostAsJsonAsync("/api/demo/simulate-stuck-reservation", new
        {
            amount = 250m,
            providerNpi = "1234567890",
            ageSeconds = 300,
            clearinghouseStatus = "NotFound",
            traceId = "demo-stuck"
        });
        Assert.Equal(HttpStatusCode.OK, stuck.StatusCode);

        HttpResponseMessage reconcile = await client.PostAsync("/api/demo/reconciliation/run", content: null);
        Assert.Equal(HttpStatusCode.OK, reconcile.StatusCode);
        using JsonDocument recDoc = JsonDocument.Parse(await reconcile.Content.ReadAsStringAsync());
        Assert.True(recDoc.RootElement.GetProperty("candidates").GetInt32() >= 1);
    }

    [Fact]
    public async Task IngestDlq_Replay_TruncatedPayload_ShouldReturn422()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using HttpClient client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(Payments.Api.Tenancy.TenantContextKeys.HeaderName, TestTenant.Default.ToString("D"));

        var store = (Payments.Api.IngestDeadLetter.IIngestDeadLetterStore)factory.Services.GetService(typeof(Payments.Api.IngestDeadLetter.IIngestDeadLetterStore))!;
        var frame = Payments.Api.IngestDeadLetter.IngestDeadLetterFrameFactory.Create(TestTenant.Default, "t", "MalformedFrame", null, Encoding.UTF8.GetBytes(new string('x', 70000)), DateTimeOffset.UtcNow);
        await store.SaveAsync(frame, CancellationToken.None);

        HttpResponseMessage replay = await client.PostAsJsonAsync($"/api/demo/ingest-dlq/{frame.DeadLetterId}/replay", new { correctedPayload = "{}" });
        Assert.Equal(HttpStatusCode.UnprocessableEntity, replay.StatusCode);
    }
}
