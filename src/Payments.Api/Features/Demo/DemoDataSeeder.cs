using Payments.Api.Clearinghouse;
using Payments.Api.Features.SettleClaim;
using Payments.Api.Ledger;

namespace Payments.Api.Features.Demo;

using Payments.Api.Features.Demo;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Observability;

/// <summary>
/// Seeds payer liquidity in Development only. Without this the in-memory ledger starts empty and
/// every settle request returns <c>409 Insufficient payer liquidity</c>, which makes the runnable
/// template impossible to demo. Production never runs this: balances come from the ledger database.
/// </summary>
public sealed partial class DemoDataSeeder(
    IServiceProvider services,
    IConfiguration configuration,
    IHostEnvironment environment,
    ILogger<DemoDataSeeder> logger) : IHostedService
{
    public static readonly Guid DemoTenantId = Guid.Parse("11111111-1111-1111-1111-111111111111");
    public static readonly Guid PrimaryPayerId = Guid.Parse("11111111-1111-1111-1111-111111111111");
    public static readonly Guid SecondaryPayerId = Guid.Parse("22222222-2222-2222-2222-222222222222");

    public const decimal DefaultBalance = 5_000_000m;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (!environment.IsDevelopment()) return Task.CompletedTask;
        if (!configuration.GetValue("Demo:SeedLedger", true)) return Task.CompletedTask;

        InMemoryPaymentLedgerStore? ledger = services.GetService<InMemoryPaymentLedgerStore>();
        if (ledger is null) return Task.CompletedTask;

        Guid tenantId = configuration.GetValue("Demo:TenantId", DemoTenantId);
        Seed(ledger, configuration, tenantId);
        LogSeedCompleted(logger, PrimaryPayerId, ledger.GetBalance(tenantId, PrimaryPayerId));
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public static void Seed(InMemoryPaymentLedgerStore ledger, IConfiguration configuration, Guid? tenantId = null)
    {
        Guid tenant = tenantId ?? configuration.GetValue("Demo:TenantId", DemoTenantId);
        ledger.SeedPayerBalance(tenant, PrimaryPayerId, configuration.GetValue("Demo:PrimaryPayerBalance", DefaultBalance));
        ledger.SeedPayerBalance(tenant, SecondaryPayerId, configuration.GetValue("Demo:SecondaryPayerBalance", DefaultBalance));
    }

    [LoggerMessage(1, LogLevel.Information, "Demo ledger seeded: payer {PayerId} available balance {Balance}.")]
    private static partial void LogSeedCompleted(ILogger logger, Guid payerId, decimal balance);
}
