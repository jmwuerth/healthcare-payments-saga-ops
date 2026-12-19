using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Payments.Api.Ledger;

namespace Payments.Api.Clearinghouse;

/// <summary>
/// HTTP egress for the external ACH clearinghouse, wrapped by the
/// "AchClearinghouseGuard" resilience handler (jittered retries, circuit breaker, 2s timeout).
/// When no <c>Clearinghouse:BaseUrl</c> is configured it delegates to the deterministic
/// in-process simulator so local runs and tests never depend on an external endpoint.
/// </summary>
public sealed class HttpClearinghouseGateway(
    HttpClient http,
    SimulatedClearinghouseGateway deterministicFallback,
    IConfiguration configuration) : IClearinghouseGateway
{
    private readonly string? _baseUrl = configuration["Clearinghouse:BaseUrl"];

    public Task<bool> SettleAchAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(_baseUrl))
        {
            return deterministicFallback.SettleAchAsync(sagaId, providerNpi, amount, ct);
        }

        return SettleOverHttpAsync(sagaId, providerNpi, amount, ct);
    }

    public async Task<ClearinghouseStatusResult> GetSettlementStatusAsync(Guid tenantId, Guid sagaId, Guid claimId, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(_baseUrl))
        {
            return await deterministicFallback.GetSettlementStatusAsync(tenantId, sagaId, claimId, ct);
        }

        try
        {
            using HttpResponseMessage response = await http.GetAsync($"/ach/settlements/{sagaId}", ct);
            if (response.StatusCode == HttpStatusCode.NotFound)
                return new ClearinghouseStatusResult(ClearinghouseSettlementStatus.NotFound);

            if (!response.IsSuccessStatusCode)
                return new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Unknown, $"http:{(int)response.StatusCode}");

            StatusDto? dto = await response.Content.ReadFromJsonAsync<StatusDto>(cancellationToken: ct);
            return dto?.Status?.Trim().ToLowerInvariant() switch
            {
                "settled" => new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Settled, dto.Reference),
                "failed" => new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Failed, dto.Reference),
                "notfound" or "not_found" => new ClearinghouseStatusResult(ClearinghouseSettlementStatus.NotFound, dto.Reference),
                "pending" or "processing" => new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Pending, dto.Reference),
                _ => new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Unknown, dto?.Status)
            };
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException)
        {
            // Conservative fallback: never compensate/settle on uncertain lookup.
            return new ClearinghouseStatusResult(ClearinghouseSettlementStatus.Unknown, ex.GetType().Name);
        }
    }

    private async Task<bool> SettleOverHttpAsync(Guid sagaId, string providerNpi, decimal amount, CancellationToken ct)
    {
        using var response = await http.PostAsJsonAsync(
            "/ach/settlements",
            new { sagaId, providerNpi, amount },
            ct);
        return response.IsSuccessStatusCode;
    }

    private sealed record StatusDto(string? Status, string? Reference);
}
