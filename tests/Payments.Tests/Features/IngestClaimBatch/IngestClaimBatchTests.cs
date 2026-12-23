using System.Globalization;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging.Abstractions;
using Payments.Api.Features.IngestClaimBatch;
using Payments.Api.IngestDeadLetter;
using Xunit;

namespace Payments.Tests;

public sealed class ClaimStreamIngestorTests
{
    [Fact]
    public async Task MalformedFrame_ShouldBeQuarantinedWhileValidFramesContinue()
    {
        var ingestor = CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader, out InMemoryIngestDeadLetterStore dlq);
        string ndjson = string.Join(
            '\n',
            Frame(Guid.NewGuid()),
            "{ this is not json",
            Frame(Guid.NewGuid())) + "\n";

        IngestResult result = await IngestAsync(ingestor, ndjson);

        Assert.Equal(2, result.Queued);
        Assert.Equal(1, result.Rejected);
        Assert.True(reader.TryRead(out _));
        Assert.True(reader.TryRead(out _));
        Assert.False(reader.TryRead(out _));

        IngestDeadLetterFrame frame = Assert.Single(dlq.Snapshot(TestTenant.Default));
        Assert.Equal("MalformedFrame", frame.FailureReason);
        Assert.Equal(TestTenant.Default, frame.TenantId);
        Assert.False(string.IsNullOrWhiteSpace(frame.TraceId));
        Assert.Equal(IngestDeadLetterStatus.Quarantined, frame.Status);
        Assert.Equal("{ this is not json", Encoding.UTF8.GetString(frame.Payload));
    }

    [Fact]
    public async Task FinalFrameWithoutTrailingNewline_ShouldStillBeQueued()
    {
        var ingestor = CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader, out _);
        string ndjson = Frame(Guid.NewGuid());

        IngestResult result = await IngestAsync(ingestor, ndjson);

        Assert.Equal(1, result.Queued);
        Assert.Equal(0, result.Rejected);
        Assert.True(reader.TryRead(out ClaimPaymentCommand? cmd));
        Assert.Equal("1234567890", cmd.ProviderNpi);
    }

    [Fact]
    public async Task CrLfTerminatedFrames_ShouldParseWithoutLeakingCarriageReturn()
    {
        var ingestor = CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader, out _);
        string ndjson = Frame(Guid.NewGuid()) + "\r\n" + Frame(Guid.NewGuid()) + "\r\n";

        IngestResult result = await IngestAsync(ingestor, ndjson);

        Assert.Equal(2, result.Queued);
        Assert.Equal(0, result.Rejected);
        Assert.True(reader.TryRead(out ClaimPaymentCommand? first));
        Assert.Equal("1234567890", first.ProviderNpi);
    }

    [Fact]
    public async Task FrameWithoutClaimId_ShouldBeRejected()
    {
        var ingestor = CreateIngestor(out _, out InMemoryIngestDeadLetterStore dlq);
        string ndjson =
            "{\"payerId\":\"11111111-1111-1111-1111-111111111111\",\"providerNpi\":\"1234567890\",\"amount\":100}\n";

        IngestResult result = await IngestAsync(ingestor, ndjson);

        Assert.Equal(0, result.Queued);
        Assert.Equal(1, result.Rejected);
        IngestDeadLetterFrame frame = Assert.Single(dlq.Snapshot(TestTenant.Default));
        Assert.Equal("MissingClaimId", frame.FailureReason);
    }

    [Fact]
    public async Task InvalidGuid_ShouldBeQuarantinedInsteadOfFailingTheBatch()
    {
        var ingestor = CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader, out InMemoryIngestDeadLetterStore dlq);
        string ndjson =
            "{\"claimId\":\"not-a-guid\",\"payerId\":\"11111111-1111-1111-1111-111111111111\",\"providerNpi\":\"1234567890\",\"amount\":100}\n"
            + Frame(Guid.NewGuid()) + "\n";

        IngestResult result = await IngestAsync(ingestor, ndjson);

        Assert.Equal(1, result.Queued);
        Assert.Equal(1, result.Rejected);
        Assert.True(reader.TryRead(out _));
        Assert.Single(dlq.Snapshot(TestTenant.Default));
    }

    [Fact]
    public async Task OversizedPayload_ShouldBeTruncatedButHashedByOriginalContent()
    {
        var ingestor = CreateIngestor(out _, out InMemoryIngestDeadLetterStore dlq);
        string oversized = new string('x', (64 * 1024) + 128);

        IngestResult result = await IngestAsync(ingestor, oversized + "\n");

        Assert.Equal(0, result.Queued);
        Assert.Equal(1, result.Rejected);
        IngestDeadLetterFrame frame = Assert.Single(dlq.Snapshot(TestTenant.Default));
        Assert.True(frame.IsPayloadTruncated);
        Assert.Equal((64 * 1024) + 128, frame.ByteLength);
        Assert.Equal(64 * 1024, frame.Payload.Length);
        Assert.Equal(Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(oversized))), frame.PayloadHash);
    }

    [Fact]
    public async Task DlqPersistFailure_ShouldSurface_AndNotReportFrameAsQuarantined()
    {
        var channel = Channel.CreateBounded<ClaimPaymentCommand>(100);
        var ingestor = new ClaimStreamIngestor(channel.Writer, new ThrowingDeadLetterStore(), TimeProvider.System, NullLogger<ClaimStreamIngestor>.Instance);
        await using var stream = new MemoryStream(Encoding.UTF8.GetBytes("{bad json}\n"));

        await Assert.ThrowsAsync<InvalidOperationException>(() => ingestor.IngestStreamAsync(stream, TestTenant.Default, CancellationToken.None));
        Assert.False(channel.Reader.TryRead(out _));
    }

    [Fact]
    public async Task ReplayDeadLetter_TruncatedPayload_ShouldRejectWithoutReingest()
    {
        var channel = Channel.CreateBounded<ClaimPaymentCommand>(100);
        var dlq = new InMemoryIngestDeadLetterStore();
        var ingestor = new ClaimStreamIngestor(channel.Writer, dlq, TimeProvider.System, NullLogger<ClaimStreamIngestor>.Instance);
        var truncated = IngestDeadLetterFrameFactory.Create(TestTenant.Default, "trace-1", "MalformedFrame", null, Encoding.UTF8.GetBytes("{bad"), DateTimeOffset.UtcNow) with { IsPayloadTruncated = true };
        await dlq.SaveAsync(truncated, CancellationToken.None);

        IngestDlqReplayResult result = await ingestor.ReplayDeadLetterAsync(TestTenant.Default, truncated.DeadLetterId, correctedPayload: "{}", CancellationToken.None);

        Assert.Equal(IngestDlqReplayOutcome.TruncatedPayload, result.Outcome);
        Assert.False(channel.Reader.TryRead(out _));
        Assert.Equal(IngestDeadLetterStatus.Quarantined, dlq.Snapshot(TestTenant.Default).Single().Status);
    }

    [Fact]
    public async Task ReplayDeadLetter_ValidCorrectedPayload_ShouldMarkReplayed_AndBeIdempotent()
    {
        var channel = Channel.CreateBounded<ClaimPaymentCommand>(100);
        var dlq = new InMemoryIngestDeadLetterStore();
        var ingestor = new ClaimStreamIngestor(channel.Writer, dlq, TimeProvider.System, NullLogger<ClaimStreamIngestor>.Instance);
        await using var stream = new MemoryStream(Encoding.UTF8.GetBytes("{bad json}\n"));
        await ingestor.IngestStreamAsync(stream, TestTenant.Default, CancellationToken.None);
        IngestDeadLetterFrame frame = dlq.Snapshot(TestTenant.Default).Single();
        string corrected = Frame(Guid.NewGuid());

        IngestDlqReplayResult replayed = await ingestor.ReplayDeadLetterAsync(TestTenant.Default, frame.DeadLetterId, corrected, CancellationToken.None);
        IngestDlqReplayResult replayedAgain = await ingestor.ReplayDeadLetterAsync(TestTenant.Default, frame.DeadLetterId, corrected, CancellationToken.None);

        Assert.Equal(IngestDlqReplayOutcome.Replayed, replayed.Outcome);
        Assert.Equal(IngestDlqReplayOutcome.AlreadyReplayed, replayedAgain.Outcome);
        Assert.True(channel.Reader.TryRead(out ClaimPaymentCommand? cmd));
        Assert.Equal("1234567890", cmd.ProviderNpi);
        Assert.False(channel.Reader.TryRead(out _));
        IngestDeadLetterFrame stored = dlq.Snapshot(TestTenant.Default).Single();
        Assert.Equal(IngestDeadLetterStatus.Replayed, stored.Status);
        Assert.Equal(1, stored.ReplayCount);
        Assert.False(string.IsNullOrWhiteSpace(stored.ReplayTraceId));
    }

    private static ClaimStreamIngestor CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader, out InMemoryIngestDeadLetterStore dlq)
    {
        var channel = Channel.CreateBounded<ClaimPaymentCommand>(100);
        reader = channel.Reader;
        dlq = new InMemoryIngestDeadLetterStore();
        return new ClaimStreamIngestor(channel.Writer, dlq, TimeProvider.System, NullLogger<ClaimStreamIngestor>.Instance);
    }

    private sealed class ThrowingDeadLetterStore : IIngestDeadLetterStore
    {
        public Task<IngestDeadLetterFrame> SaveAsync(IngestDeadLetterFrame frame, CancellationToken ct) =>
            throw new InvalidOperationException("DLQ unavailable");
        public IReadOnlyList<IngestDeadLetterFrame> Snapshot(Guid? tenantId = null) => [];
        public Task<IngestDlqReplayResult> TryReplayAsync(Guid tenantId, Guid deadLetterId, string replayTraceId, DateTimeOffset replayedAtUtc, Func<IngestDeadLetterFrame, CancellationToken, Task<(bool Success, string? Error)>> replayAsync, CancellationToken ct) =>
            Task.FromResult(new IngestDlqReplayResult(IngestDlqReplayOutcome.NotFound, null));
    }

    private static async Task<IngestResult> IngestAsync(ClaimStreamIngestor ingestor, string ndjson)
    {
        await using var stream = new MemoryStream(Encoding.UTF8.GetBytes(ndjson));
        return await ingestor.IngestStreamAsync(stream, TestTenant.Default, CancellationToken.None);
    }

    private static string Frame(Guid claimId) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"{{\"claimId\":\"{claimId}\",\"payerId\":\"22222222-2222-2222-2222-222222222222\",\"providerNpi\":\"1234567890\",\"amount\":100.50}}");
}
