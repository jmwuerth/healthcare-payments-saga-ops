using Payments.Api.Sagas;

namespace Payments.Api.Hosting;

/// <summary>
/// Seeds payer liquidity in Development only. Without this the in-memory ledger starts empty and
/// every settle request returns <c>409 Insufficient payer liquidity</c>, which makes the runnable
/// template impossible to demo. Production never runs this: balances come from the ledger database.
/// </summary>
public sealed partial class DemoDataSeeder(
    InMemoryPaymentLedgerStore ledger,
    IConfiguration configuration,
    IHostEnvironment environment,
    ILogger<DemoDataSeeder> logger) : IHostedService
{
    public static readonly Guid PrimaryPayerId = Guid.Parse("11111111-1111-1111-1111-111111111111");
    public static readonly Guid SecondaryPayerId = Guid.Parse("22222222-2222-2222-2222-222222222222");

    public const decimal DefaultBalance = 5_000_000m;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (!environment.IsDevelopment()) return Task.CompletedTask;
        if (!configuration.GetValue("Demo:SeedLedger", true)) return Task.CompletedTask;

        Seed(ledger, configuration);
        LogSeedCompleted(logger, PrimaryPayerId, ledger.GetBalance(PrimaryPayerId));
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public static void Seed(InMemoryPaymentLedgerStore ledger, IConfiguration configuration)
    {
        ledger.SeedPayerBalance(PrimaryPayerId, configuration.GetValue("Demo:PrimaryPayerBalance", DefaultBalance));
        ledger.SeedPayerBalance(SecondaryPayerId, configuration.GetValue("Demo:SecondaryPayerBalance", DefaultBalance));
    }

    [LoggerMessage(1, LogLevel.Information, "Demo ledger seeded: payer {PayerId} available balance {Balance}.")]
    private static partial void LogSeedCompleted(ILogger logger, Guid payerId, decimal balance);
}
