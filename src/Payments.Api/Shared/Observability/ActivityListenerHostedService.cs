using System.Diagnostics;

namespace Payments.Api.Observability;

using Payments.Api.Features.Demo;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.Features.ReconcileStuckSagas;
using Payments.Api.Observability;

/// <summary>
/// Makes the repository's <see cref="ActivitySource"/> instances real. Without a listener,
/// <c>StartActivity</c> returns <c>null</c> and the trace id is just an echoed client value;
/// with this listener every saga and ingest span is sampled and logged with its W3C trace id.
/// </summary>
public sealed partial class ActivityListenerHostedService(ILogger<ActivityListenerHostedService> logger)
    : IHostedService, IDisposable
{
    private const string SourcePrefix = "COMPANYNAME.HealthcarePayments";

    private readonly ActivityListener _listener = new()
    {
        ShouldListenTo = source => source.Name.StartsWith(SourcePrefix, StringComparison.Ordinal),
        Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        SampleUsingParentId = static (ref ActivityCreationOptions<string> _) => ActivitySamplingResult.AllDataAndRecorded,
        ActivityStopped = activity =>
        {
            // Building the tag string is the expensive part; skip it when Information is disabled.
            if (!logger.IsEnabled(LogLevel.Information)) return;

            string tags = string.Join(", ", activity.TagObjects.Select(tag => $"{tag.Key}={tag.Value}"));
            LogActivityStopped(
                logger,
                activity.TraceId.ToString(),
                activity.DisplayName,
                activity.Duration.TotalMilliseconds,
                tags);
        }
    };

    public Task StartAsync(CancellationToken cancellationToken)
    {
        ActivitySource.AddActivityListener(_listener);
        LogListenerAttached(logger, SourcePrefix);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public void Dispose()
    {
        _listener.Dispose();
        GC.SuppressFinalize(this);
    }

    [LoggerMessage(1, LogLevel.Information, "Trace={TraceId} Span={SpanName} DurationMs={DurationMs} Tags=[{Tags}]")]
    private static partial void LogActivityStopped(
        ILogger logger,
        string traceId,
        string? spanName,
        double durationMs,
        string tags);

    [LoggerMessage(2, LogLevel.Information, "Activity listener attached for sources starting with {SourcePrefix}.")]
    private static partial void LogListenerAttached(ILogger logger, string sourcePrefix);
}
