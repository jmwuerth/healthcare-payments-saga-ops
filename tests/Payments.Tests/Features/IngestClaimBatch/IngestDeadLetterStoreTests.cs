using System.Text;
using Payments.Api.IngestDeadLetter;

namespace Payments.Tests;

public sealed class IngestDeadLetterStoreTests
{
    [Fact]
    public void Factory_ShouldBoundPayload_ComputeHash_AndTruncateMessage()
    {
        byte[] payload = Encoding.UTF8.GetBytes(new string('x', (64 * 1024) + 10));
        var ex = new InvalidOperationException(new string('e', 1205));

        IngestDeadLetterFrame frame = IngestDeadLetterFrameFactory.Create(
            TestTenant.Default,
            "trace-1",
            "MalformedFrame",
            ex,
            payload,
            DateTimeOffset.UtcNow);

        Assert.True(frame.IsPayloadTruncated);
        Assert.Equal((64 * 1024) + 10, frame.ByteLength);
        Assert.Equal(64 * 1024, frame.Payload.Length);
        Assert.Equal(1000, frame.ErrorMessage!.Length);
        Assert.Equal(64, frame.PayloadHash.Length);
        Assert.Equal(IngestDeadLetterStatus.Quarantined, frame.Status);
        Assert.Equal("InvalidOperationException", frame.ExceptionType);
    }

    [Fact]
    public async Task InMemoryStore_ShouldHandleReplayBranches()
    {
        var store = new InMemoryIngestDeadLetterStore();
        IngestDeadLetterFrame frame = IngestDeadLetterFrameFactory.Create(TestTenant.Default, "t1", "MalformedFrame", null, Encoding.UTF8.GetBytes("{bad"), DateTimeOffset.UtcNow);
        await store.SaveAsync(frame, CancellationToken.None);

        Assert.Empty(store.Snapshot(TestTenant.Other));

        IngestDlqReplayResult missing = await store.TryReplayAsync(TestTenant.Default, Guid.NewGuid(), "r1", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.NotFound, missing.Outcome);

        IngestDlqReplayResult wrongTenant = await store.TryReplayAsync(TestTenant.Other, frame.DeadLetterId, "r1", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.TenantMismatch, wrongTenant.Outcome);

        IngestDlqReplayResult invalid = await store.TryReplayAsync(TestTenant.Default, frame.DeadLetterId, "r1", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((false, "bad payload")), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.InvalidPayload, invalid.Outcome);

        IngestDlqReplayResult replayed = await store.TryReplayAsync(TestTenant.Default, frame.DeadLetterId, "r2", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.Replayed, replayed.Outcome);
        Assert.Equal(1, replayed.Frame!.ReplayCount);

        IngestDlqReplayResult again = await store.TryReplayAsync(TestTenant.Default, frame.DeadLetterId, "r3", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.AlreadyReplayed, again.Outcome);
    }

    [Fact]
    public async Task InMemoryStore_TruncatedFrame_ShouldRejectReplay()
    {
        var store = new InMemoryIngestDeadLetterStore();
        IngestDeadLetterFrame frame = IngestDeadLetterFrameFactory.Create(TestTenant.Default, "t1", "MalformedFrame", null, Encoding.UTF8.GetBytes(new string('a', 70000)), DateTimeOffset.UtcNow);
        await store.SaveAsync(frame, CancellationToken.None);

        IngestDlqReplayResult result = await store.TryReplayAsync(TestTenant.Default, frame.DeadLetterId, "r1", DateTimeOffset.UtcNow, (_, _) => Task.FromResult<(bool, string?)>((true, null)), CancellationToken.None);
        Assert.Equal(IngestDlqReplayOutcome.TruncatedPayload, result.Outcome);
        Assert.Equal(IngestDeadLetterStatus.Quarantined, store.Snapshot(TestTenant.Default).Single().Status);
    }
}
