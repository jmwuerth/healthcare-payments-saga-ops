using System.Diagnostics;

namespace Payments.Api.Outbox;

/// <summary>
/// Drains the transactional outbox with a lease. Two replicas can poll concurrently: the first
/// claims the row, the second sees <c>LockedUntil</c> in the future and skips it with zero wait
/// (the in-memory analogue of <c>READPAST</c>). A worker that stalls past its lease cannot complete
/// the row it lost, because its fencing token no longer matches.
/// </summary>
public sealed partial class OutboxRelayWorker(
    IOutboxStore store,
    ILogger<OutboxRelayWorker> logger) : BackgroundService
{
    public static readonly ActivitySource Telemetry = new("COMPANYNAME.HealthcarePayments.Outbox");

    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan LeaseDuration = TimeSpan.FromSeconds(30);
    private const int BatchSize = 50;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(PollInterval);
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            await RelayOnceAsync(stoppingToken);
        }
    }

    /// <summary>Claims and publishes one batch. Exposed so tests can drive the relay deterministically.</summary>
    public async Task<int> RelayOnceAsync(CancellationToken ct)
    {
        IReadOnlyList<OutboxMessage> batch = await store.ClaimBatchAsync(BatchSize, LeaseDuration, ct);
        int published = 0;

        foreach (OutboxMessage message in batch)
        {
            using var activity = Telemetry.StartActivity("PublishOutboxMessage");
            activity?.SetTag("outbox.message_id", message.MessageId);
            activity?.SetTag("outbox.claim_id", message.ClaimId);
            activity?.SetTag("outbox.event_type", message.EventType);
            activity?.SetTag("outbox.attempt", message.AttemptCount);

            if (message.LockedUntil is not DateTimeOffset lease) continue;

            try
            {
                // Broker publish is simulated in this reference template; production wires a Kafka/MQ producer here.
                if (await store.CompleteAsync(message.MessageId, lease, ct))
                {
                    published++;
                    LogPublished(logger, message.TraceId, message.EventType, message.ClaimId, message.AttemptCount);
                }
                else
                {
                    LogLeaseLost(logger, message.TraceId, message.MessageId);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await store.FailAsync(message.MessageId, lease, ex.Message, ct);
                LogPublishFailed(logger, ex, message.TraceId, message.MessageId, message.AttemptCount);
            }
        }

        return published;
    }

    [LoggerMessage(1, LogLevel.Information, "Trace={TraceId} outbox published {EventType} for claim {ClaimId} (attempt {Attempt}).")]
    private static partial void LogPublished(
        ILogger logger,
        string traceId,
        string eventType,
        Guid claimId,
        int attempt);

    [LoggerMessage(2, LogLevel.Warning, "Trace={TraceId} outbox lease lost for {MessageId}; another replica owns the row.")]
    private static partial void LogLeaseLost(ILogger logger, string traceId, Guid messageId);

    [LoggerMessage(3, LogLevel.Error, "Trace={TraceId} outbox publish failed for {MessageId} (attempt {Attempt}).")]
    private static partial void LogPublishFailed(
        ILogger logger,
        Exception exception,
        string traceId,
        Guid messageId,
        int attempt);
}
