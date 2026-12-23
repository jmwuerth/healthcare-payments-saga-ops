SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;
GO

-- Durable poison-frame Dead Letter Queue for NDJSON ingest.
-- Stores quarantined frames with bounded raw payload, hash, and trace metadata.
-- Tenant isolation is enforced via the existing Security.TenantFilter RLS predicate.

IF OBJECT_ID('dbo.IngestDeadLetterFrames', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.IngestDeadLetterFrames (
        DeadLetterId UNIQUEIDENTIFIER NOT NULL CONSTRAINT PK_IngestDeadLetterFrames PRIMARY KEY,
        TenantId UNIQUEIDENTIFIER NOT NULL,
        TraceId VARCHAR(64) NOT NULL,
        FailureReason NVARCHAR(200) NOT NULL,
        ExceptionType NVARCHAR(200) NOT NULL CONSTRAINT DF_IngestDeadLetterFrames_ExceptionType DEFAULT (''),
        ErrorMessage NVARCHAR(1000) NULL,
        ByteLength BIGINT NOT NULL,
        Payload VARBINARY(MAX) NOT NULL,
        PayloadHash CHAR(64) NOT NULL,
        IsPayloadTruncated BIT NOT NULL CONSTRAINT DF_IngestDeadLetterFrames_IsPayloadTruncated DEFAULT (0),
        Status TINYINT NOT NULL CONSTRAINT DF_IngestDeadLetterFrames_Status DEFAULT (0), -- 0=Quarantined, 1=Replayed
        QuarantinedAtUtc DATETIME2(3) NOT NULL CONSTRAINT DF_IngestDeadLetterFrames_QuarantinedAtUtc DEFAULT SYSUTCDATETIME()
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_IngestDeadLetterFrames_Tenant_QuarantinedAtUtc' AND object_id = OBJECT_ID('dbo.IngestDeadLetterFrames'))
BEGIN
    CREATE INDEX IX_IngestDeadLetterFrames_Tenant_QuarantinedAtUtc
        ON dbo.IngestDeadLetterFrames (TenantId, QuarantinedAtUtc DESC)
        INCLUDE (DeadLetterId, TraceId, FailureReason, ByteLength, PayloadHash, IsPayloadTruncated, Status);
END
GO

-- Re-create the tenant filter policy to include the ingest DLQ table (idempotent-safe pattern).
DROP SECURITY POLICY IF EXISTS Security.TenantFilter;
GO

CREATE OR ALTER FUNCTION Security.fn_tenantPredicate(@TenantId UNIQUEIDENTIFIER)
RETURNS TABLE
WITH SCHEMABINDING
AS
RETURN SELECT 1 AS fn_accessResult
WHERE CAST(SESSION_CONTEXT(N'TenantId') AS UNIQUEIDENTIFIER) IS NULL
   OR @TenantId = CAST(SESSION_CONTEXT(N'TenantId') AS UNIQUEIDENTIFIER);
GO

CREATE SECURITY POLICY Security.TenantFilter
ADD FILTER PREDICATE Security.fn_tenantPredicate(TenantId) ON dbo.PayerAccounts,
ADD FILTER PREDICATE Security.fn_tenantPredicate(TenantId) ON dbo.ClaimPaymentSagas,
ADD FILTER PREDICATE Security.fn_tenantPredicate(TenantId) ON dbo.OutboxMessages,
ADD FILTER PREDICATE Security.fn_tenantPredicate(TenantId) ON dbo.IngestDeadLetterFrames
WITH (STATE = ON);
GO

-- Least privilege: application role has no direct table access to the DLQ either.
DENY SELECT, INSERT, UPDATE, DELETE ON OBJECT::dbo.IngestDeadLetterFrames TO HealthcarePaymentsApp;
GO
