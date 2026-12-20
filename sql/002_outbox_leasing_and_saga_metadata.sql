SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;
GO

-- Additive migration for SQL-backed runtime wiring (Section 9.2 follow-up).
-- Adds outbox leasing/fencing columns and saga metadata used by the .NET SQL stores.
-- Safe to run after 001_init_ledger_and_outbox.sql.

IF COL_LENGTH('dbo.OutboxMessages', 'LockedUntilUtc') IS NULL
    ALTER TABLE dbo.OutboxMessages ADD LockedUntilUtc DATETIME2(3) NULL;
GO
IF COL_LENGTH('dbo.OutboxMessages', 'AttemptCount') IS NULL
    ALTER TABLE dbo.OutboxMessages ADD AttemptCount INT NOT NULL CONSTRAINT DF_OutboxMessages_AttemptCount DEFAULT (0);
GO
IF COL_LENGTH('dbo.OutboxMessages', 'LastError') IS NULL
    ALTER TABLE dbo.OutboxMessages ADD LastError NVARCHAR(1000) NULL;
GO

IF COL_LENGTH('dbo.ClaimPaymentSagas', 'FailureReason') IS NULL
    ALTER TABLE dbo.ClaimPaymentSagas ADD FailureReason NVARCHAR(500) NULL;
GO
IF COL_LENGTH('dbo.ClaimPaymentSagas', 'IsTransient') IS NULL
    ALTER TABLE dbo.ClaimPaymentSagas ADD IsTransient BIT NOT NULL CONSTRAINT DF_ClaimPaymentSagas_IsTransient DEFAULT (0);
GO
IF COL_LENGTH('dbo.ClaimPaymentSagas', 'UpdatedAt') IS NULL
    ALTER TABLE dbo.ClaimPaymentSagas ADD UpdatedAt DATETIME2(3) NOT NULL CONSTRAINT DF_ClaimPaymentSagas_UpdatedAt DEFAULT SYSUTCDATETIME();
GO

-- Helpful for lease scans (idempotent create).
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_Outbox_Lease' AND object_id = OBJECT_ID('dbo.OutboxMessages'))
BEGIN
    CREATE INDEX IX_Outbox_Lease
        ON dbo.OutboxMessages (CreatedAt)
        INCLUDE (LockedUntilUtc, AttemptCount, ProcessedAt)
        WHERE ProcessedAt IS NULL AND AttemptCount < 5;
END
GO

-- Preserve RLS but allow cross-tenant/admin/background operations when no tenant session context
-- is set (SESSION_CONTEXT is NULL). When a tenant context is set, rows are strictly filtered.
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
ADD FILTER PREDICATE Security.fn_tenantPredicate(TenantId) ON dbo.OutboxMessages
WITH (STATE = ON);
GO

