using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using Payments.Api.Hosting;
using Payments.Api.Pipelines;
using Payments.Api.Sagas;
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

    private static async Task<decimal> GetBalanceAsync(HttpClient client)
    {
        BalanceDto balance = (await client.GetFromJsonAsync<BalanceDto>(
            $"/api/payers/{DemoDataSeeder.PrimaryPayerId}/balance"))!;
        return balance.AvailableBalance;
    }

    private sealed record SagaResultDto(
        Guid SagaId,
        Guid ClaimId,
        decimal Amount,
        SagaState State,
        string TraceId,
        string? FailureReason,
        bool IsTransient);

    private sealed record BalanceDto(Guid PayerId, decimal AvailableBalance);
}
