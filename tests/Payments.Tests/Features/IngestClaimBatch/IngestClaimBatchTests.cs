using System.Globalization;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging.Abstractions;
using Payments.Api.Features.IngestClaimBatch;
using Xunit;

namespace Payments.Tests;

public sealed class ClaimStreamIngestorTests
{
    [Fact]
    public async Task MalformedFrame_ShouldBeQuarantinedWhileValidFramesContinue()
    {
        var ingestor = CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader);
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
    }

    [Fact]
    public async Task FinalFrameWithoutTrailingNewline_ShouldStillBeQueued()
    {
        var ingestor = CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader);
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
        var ingestor = CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader);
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
        var ingestor = CreateIngestor(out _);
        string ndjson =
            "{\"payerId\":\"11111111-1111-1111-1111-111111111111\",\"providerNpi\":\"1234567890\",\"amount\":100}\n";

        IngestResult result = await IngestAsync(ingestor, ndjson);

        Assert.Equal(0, result.Queued);
        Assert.Equal(1, result.Rejected);
    }

    [Fact]
    public async Task InvalidGuid_ShouldBeQuarantinedInsteadOfFailingTheBatch()
    {
        var ingestor = CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader);
        string ndjson =
            "{\"claimId\":\"not-a-guid\",\"payerId\":\"11111111-1111-1111-1111-111111111111\",\"providerNpi\":\"1234567890\",\"amount\":100}\n"
            + Frame(Guid.NewGuid()) + "\n";

        IngestResult result = await IngestAsync(ingestor, ndjson);

        Assert.Equal(1, result.Queued);
        Assert.Equal(1, result.Rejected);
        Assert.True(reader.TryRead(out _));
    }

    private static ClaimStreamIngestor CreateIngestor(out ChannelReader<ClaimPaymentCommand> reader)
    {
        var channel = Channel.CreateBounded<ClaimPaymentCommand>(100);
        reader = channel.Reader;
        return new ClaimStreamIngestor(channel.Writer, NullLogger<ClaimStreamIngestor>.Instance);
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
