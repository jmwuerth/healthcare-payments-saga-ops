using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Text.Json;
using System.Threading.Channels;

namespace Payments.Api.Features.IngestClaimBatch;

public sealed record ClaimPaymentCommand(
    Guid TenantId,
    Guid ClaimId,
    Guid PayerId,
    string ProviderNpi,
    decimal Amount,
    string TraceId);

/// <summary>Outcome of a batch ingest: frames accepted into the channel and frames quarantined.</summary>
public sealed record IngestResult(int Queued, int Rejected)
{
    public int Total => Queued + Rejected;
}

/// <summary>
/// High-throughput, non-blocking batch ingestor.
/// Streams raw NDJSON claim bytes via System.IO.Pipelines using ReadOnlySequence/Span,
/// then hands off to a Bounded Channel with backpressure (BoundedChannelFullMode.Wait).
/// Malformed frames are quarantined (logged and counted) so one bad record cannot fail the batch.
/// </summary>
public sealed partial class ClaimStreamIngestor(
    ChannelWriter<ClaimPaymentCommand> channelWriter,
    ILogger<ClaimStreamIngestor> logger)
{
    public static readonly ActivitySource Telemetry = new("COMPANYNAME.HealthcarePayments.Ingestor");

    public async Task<IngestResult> IngestStreamAsync(Stream networkStream, Guid tenantId, CancellationToken ct)
    {
        using var activity = Telemetry.StartActivity("IngestClaimBatchStream");
        var traceId = activity?.TraceId.ToString() ?? ActivityTraceId.CreateRandom().ToString();
        activity?.SetTag("tenant.id", tenantId);

        var pipe = new Pipe();
        int queued = 0;
        int rejected = 0;

        // Producer task: fills PipeWriter from network stream without blocking threads
        Task writingTask = FillPipeAsync(networkStream, pipe.Writer, ct);

        // Consumer task: slices newline-delimited frames on the stack and pushes to Channel
        Task readingTask = ReadPipeAsync(
            pipe.Reader,
            tenantId,
            traceId,
            () => Interlocked.Increment(ref queued),
            () => Interlocked.Increment(ref rejected),
            ct);

        await Task.WhenAll(writingTask, readingTask);
        activity?.SetTag("claims.queued", queued);
        activity?.SetTag("claims.rejected", rejected);
        return new IngestResult(queued, rejected);
    }

    private static async Task FillPipeAsync(Stream stream, PipeWriter writer, CancellationToken ct)
    {
        const int minimumBufferSize = 4096;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                Memory<byte> memory = writer.GetMemory(minimumBufferSize);
                int bytesRead = await stream.ReadAsync(memory, ct);
                if (bytesRead == 0) break;

                writer.Advance(bytesRead);
                FlushResult result = await writer.FlushAsync(ct);
                if (result.IsCompleted) break;
            }
        }
        finally
        {
            await writer.CompleteAsync();
        }
    }

    private async Task ReadPipeAsync(
        PipeReader reader,
        Guid tenantId,
        string traceId,
        Action onItemEnqueued,
        Action onItemRejected,
        CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                ReadResult result = await reader.ReadAsync(ct);
                ReadOnlySequence<byte> buffer = result.Buffer;

                while (TryReadLine(ref buffer, out ReadOnlySequence<byte> line))
                {
                    await ProcessFrameAsync(line, tenantId, traceId, onItemEnqueued, onItemRejected, ct);
                }

                // A final record without a trailing newline is still a record: flush it before completing.
                if (result.IsCompleted && !buffer.IsEmpty)
                {
                    await ProcessFrameAsync(buffer, tenantId, traceId, onItemEnqueued, onItemRejected, ct);
                    buffer = buffer.Slice(buffer.End);
                }

                reader.AdvanceTo(buffer.Start, buffer.End);
                if (result.IsCompleted) break;
            }
        }
        finally
        {
            await reader.CompleteAsync();
        }
    }

    private async Task ProcessFrameAsync(
        ReadOnlySequence<byte> frame,
        Guid tenantId,
        string traceId,
        Action onItemEnqueued,
        Action onItemRejected,
        CancellationToken ct)
    {
        ReadOnlySequence<byte> trimmed = TrimCarriageReturn(frame);
        if (trimmed.IsEmpty) return;

        ClaimPaymentCommand? cmd;
        try
        {
            cmd = ParseFrame(trimmed, tenantId, traceId);
        }
        catch (Exception ex) when (ex is JsonException or FormatException or InvalidOperationException)
        {
            // Poison frame: quarantine it, keep the rest of the batch flowing.
            onItemRejected();
            LogMalformedFrame(logger, ex, traceId, trimmed.Length);
            return;
        }

        if (cmd is null)
        {
            onItemRejected();
            LogMissingClaimId(logger, traceId);
            return;
        }

        // Non-blocking async backpressure: suspends task without pinning OS threads
        await channelWriter.WriteAsync(cmd, ct);
        onItemEnqueued();
    }

    private static bool TryReadLine(ref ReadOnlySequence<byte> buffer, out ReadOnlySequence<byte> line)
    {
        SequencePosition? position = buffer.PositionOf((byte)'\n');
        if (position is null)
        {
            line = default;
            return false;
        }

        line = buffer.Slice(0, position.Value);
        buffer = buffer.Slice(buffer.GetPosition(1, position.Value));
        return true;
    }

    private static ReadOnlySequence<byte> TrimCarriageReturn(in ReadOnlySequence<byte> frame)
    {
        if (frame.IsEmpty) return frame;

        ReadOnlySequence<byte> trimmed = frame;
        while (!trimmed.IsEmpty)
        {
            ReadOnlySequence<byte> last = trimmed.Slice(trimmed.Length - 1);
            byte tail = last.FirstSpan[0];
            if (tail is not ((byte)'\r' or (byte)' ' or (byte)'\t')) break;
            trimmed = trimmed.Slice(0, trimmed.Length - 1);
        }

        return trimmed;
    }

    private static ClaimPaymentCommand? ParseFrame(ReadOnlySequence<byte> line, Guid tenantId, string traceId)
    {
        var jsonReader = new Utf8JsonReader(line);
        Guid claimId = Guid.Empty, payerId = Guid.Empty;
        string npi = string.Empty;
        decimal amount = 0m;

        while (jsonReader.Read())
        {
            if (jsonReader.TokenType != JsonTokenType.PropertyName) continue;

            if (jsonReader.ValueTextEquals("claimId"u8) && jsonReader.Read())
                claimId = jsonReader.GetGuid();
            else if (jsonReader.ValueTextEquals("payerId"u8) && jsonReader.Read())
                payerId = jsonReader.GetGuid();
            else if (jsonReader.ValueTextEquals("providerNpi"u8) && jsonReader.Read())
                npi = jsonReader.GetString() ?? string.Empty;
            else if (jsonReader.ValueTextEquals("amount"u8) && jsonReader.Read())
                amount = jsonReader.GetDecimal();
        }

        return claimId == Guid.Empty ? null : new ClaimPaymentCommand(tenantId, claimId, payerId, npi, amount, traceId);
    }

    [LoggerMessage(1, LogLevel.Warning, "Trace={TraceId} quarantined malformed claim frame ({Bytes} bytes).")]
    private static partial void LogMalformedFrame(ILogger logger, Exception exception, string traceId, long bytes);

    [LoggerMessage(2, LogLevel.Warning, "Trace={TraceId} quarantined claim frame with no claimId.")]
    private static partial void LogMissingClaimId(ILogger logger, string traceId);
}
