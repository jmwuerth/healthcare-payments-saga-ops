using System.Diagnostics;

namespace Payments.Api.Hosting;

/// <summary>
/// Makes the repository's <see cref="ActivitySource"/> instances real. Without a listener,
/// <c>StartActivity</c> returns <c>null</c> and the trace id is just an echoed client value;
/// with this listener every saga and ingest span is sampled and logged with its W3C trace id.
/// </summary>
public sealed class ActivityListenerHostedService(ILogger<ActivityListenerHostedService> logger)
    : IHostedService, IDisposable
{
    private const string SourcePrefix = "COMPANYNAME.HealthcarePayments";

    private readonly ActivityListener _listener = new()
    {
        ShouldListenTo = source => source.Name.StartsWith(SourcePrefix, StringComparison.Ordinal),
        Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        SampleUsingParentId = static (ref ActivityCreationOptions<string> _) => ActivitySamplingResult.AllDataAndRecorded,
        ActivityStopped = activity => logger.LogInformation(
            "Trace={TraceId} Span={SpanName} DurationMs={DurationMs} Tags=[{Tags}]",
            activity.TraceId.ToString(),
            activity.DisplayName,
            activity.Duration.TotalMilliseconds,
            string.Join(", ", activity.TagObjects.Select(tag => $"{tag.Key}={tag.Value}")))
    };

    public Task StartAsync(CancellationToken cancellationToken)
    {
        ActivitySource.AddActivityListener(_listener);
        logger.LogInformation("Activity listener attached for sources starting with {SourcePrefix}.", SourcePrefix);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public void Dispose()
    {
        _listener.Dispose();
        GC.SuppressFinalize(this);
    }
}
