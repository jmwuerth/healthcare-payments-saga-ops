using System.Buffers;
using System.Diagnostics;
using System.IO.Pipelines;
using System.Text.Json;
using System.Threading.Channels;
using Payments.Api.IngestDeadLetter;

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
/// Malformed frames are durably quarantined to the ingest DLQ (logged and counted) so one bad
/// record cannot fail the batch. DLQ persistence failures surface; unprocessable frames are never silently dropped.
/// </summary>
public sealed partial class ClaimStreamIngestor(
    ChannelWriter<ClaimPaymentCommand> channelWriter,
    IIngestDeadLetterStore deadLetterStore,
    TimeProvider timeProvider,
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
            // Poison frame: durably quarantine it, then keep the rest of the batch flowing.
            // Persistence failure is intentional: never silently drop an unprocessable claim.
            IngestDeadLetterFrame deadLetter = await PersistDeadLetterAsync(
                trimmed,
                tenantId,
                traceId,
                "MalformedFrame",
                ex,
                ct);
            onItemRejected();
            LogMalformedFrame(logger, traceId, deadLetter.DeadLetterId, deadLetter.FailureReason, deadLetter.ByteLength);
            return;
        }

        if (cmd is null)
        {
            IngestDeadLetterFrame deadLetter = await PersistDeadLetterAsync(
                trimmed,
                tenantId,
                traceId,
                "MissingClaimId",
                exception: null,
                ct);
            onItemRejected();
            LogMissingClaimId(logger, traceId, deadLetter.DeadLetterId, deadLetter.ByteLength);
            return;
        }

        // Non-blocking async backpressure: suspends task without pinning OS threads
        await channelWriter.WriteAsync(cmd, ct);
        onItemEnqueued();
    }

    private async Task<IngestDeadLetterFrame> PersistDeadLetterAsync(
        ReadOnlySequence<byte> frame,
        Guid tenantId,
        string traceId,
        string failureReason,
        Exception? exception,
        CancellationToken ct)
    {
        byte[] payload = frame.ToArray();
        IngestDeadLetterFrame record = IngestDeadLetterFrameFactory.Create(
            tenantId,
            traceId,
            failureReason,
            exception,
            payload,
            timeProvider.GetUtcNow());

        return await deadLetterStore.SaveAsync(record, ct).ConfigureAwait(false);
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

    public async Task<IngestDlqReplayResult> ReplayDeadLetterAsync(
        Guid tenantId,
        Guid deadLetterId,
        string? correctedPayload,
        CancellationToken ct)
    {
        using var activity = Telemetry.StartActivity("ReplayIngestDeadLetter");
        string replayTraceId = activity?.TraceId.ToString() ?? ActivityTraceId.CreateRandom().ToString();
        activity?.SetTag("tenant.id", tenantId);
        activity?.SetTag("dlq.dead_letter_id", deadLetterId);

        IngestDlqReplayResult result = await deadLetterStore.TryReplayAsync(
            tenantId,
            deadLetterId,
            replayTraceId,
            timeProvider.GetUtcNow(),
            async (frame, token) => await TryIngestReplayPayloadAsync(frame, correctedPayload, replayTraceId, token).ConfigureAwait(false),
            ct).ConfigureAwait(false);

        LogReplayOutcome(logger, replayTraceId, deadLetterId, result.Outcome.ToString(), result.Frame?.Status.ToString() ?? "Missing");
        return result;
    }

    private async Task<(bool Success, string? Error)> TryIngestReplayPayloadAsync(
        IngestDeadLetterFrame frame,
        string? correctedPayload,
        string replayTraceId,
        CancellationToken ct)
    {
        ReadOnlyMemory<byte> payload = correctedPayload is not null
            ? System.Text.Encoding.UTF8.GetBytes(correctedPayload)
            : frame.Payload;

        if (payload.IsEmpty)
            return (false, "Payload is empty.");

        // Validate and parse as a single NDJSON frame using the same parser as ingest.
        // A corrected payload may omit a trailing newline.
        ReadOnlySequence<byte> sequence = new(payload);
        ReadOnlySequence<byte> trimmed = TrimCarriageReturn(sequence);
        if (TryReadLine(ref sequence, out ReadOnlySequence<byte> line))
        {
            trimmed = TrimCarriageReturn(line);
            // Reject multi-record payloads for a single DLQ replay.
            ReadOnlySequence<byte> rest = sequence;
            if (TryReadLine(ref rest, out _) || !TrimCarriageReturn(rest).IsEmpty)
                return (false, "Replay payload must contain exactly one NDJSON frame.");
        }

        try
        {
            ClaimPaymentCommand? cmd = ParseFrame(trimmed, frame.TenantId, replayTraceId);
            if (cmd is null)
                return (false, "Frame is missing claimId.");

            await channelWriter.WriteAsync(cmd, ct).ConfigureAwait(false);
            return (true, null);
        }
        catch (Exception ex) when (ex is JsonException or FormatException or InvalidOperationException)
        {
            return (false, ex.Message);
        }
    }

    [LoggerMessage(1, LogLevel.Warning, "Trace={TraceId} quarantined malformed claim frame DeadLetterId={DeadLetterId} Reason={Reason} Bytes={Bytes}.")]
    private static partial void LogMalformedFrame(ILogger logger, string traceId, Guid deadLetterId, string reason, long bytes);

    [LoggerMessage(2, LogLevel.Warning, "Trace={TraceId} quarantined claim frame DeadLetterId={DeadLetterId} Reason=MissingClaimId Bytes={Bytes}.")]
    private static partial void LogMissingClaimId(ILogger logger, string traceId, Guid deadLetterId, long bytes);

    [LoggerMessage(3, LogLevel.Information, "Trace={TraceId} ingest DLQ replay DeadLetterId={DeadLetterId} Outcome={Outcome} Status={Status}.")]
    private static partial void LogReplayOutcome(ILogger logger, string traceId, Guid deadLetterId, string outcome, string status);
}
