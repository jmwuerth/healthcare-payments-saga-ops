SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;
GO

-- Replay audit metadata for ingest DLQ records.
-- Additive and idempotent; supports admin replay workflow (Quarantined -> Replayed).

IF COL_LENGTH('dbo.IngestDeadLetterFrames', 'ReplayedAtUtc') IS NULL
    ALTER TABLE dbo.IngestDeadLetterFrames ADD ReplayedAtUtc DATETIMEOFFSET(3) NULL;
GO

IF COL_LENGTH('dbo.IngestDeadLetterFrames', 'ReplayTraceId') IS NULL
    ALTER TABLE dbo.IngestDeadLetterFrames ADD ReplayTraceId NVARCHAR(64) NULL;
GO

IF COL_LENGTH('dbo.IngestDeadLetterFrames', 'ReplayCount') IS NULL
BEGIN
    ALTER TABLE dbo.IngestDeadLetterFrames
        ADD ReplayCount INT NOT NULL CONSTRAINT DF_IngestDeadLetterFrames_ReplayCount DEFAULT (0);
END
GO
