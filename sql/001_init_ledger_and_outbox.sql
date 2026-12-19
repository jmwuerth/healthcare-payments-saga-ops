SET ANSI_NULLS ON;
SET QUOTED_IDENTIFIER ON;
GO

-- Healthcare Provider Claim Payments: Tenant-Isolated Atomic Reservation + Transactional Outbox
-- Reference-only T-SQL: the runnable API uses the in-memory ledger/outbox. This script documents
-- the production schema shape, including composite tenant keys and optional Row-Level Security.
CREATE TABLE dbo.PayerAccounts (
    TenantId UNIQUEIDENTIFIER NOT NULL,
    PayerId UNIQUEIDENTIFIER NOT NULL,
    OrganizationName NVARCHAR(150) NOT NULL,
    AvailableBalance DECIMAL(18, 2) NOT NULL,
    ReservedBalance DECIMAL(18, 2) NOT NULL DEFAULT 0.00,
    RowVer ROWVERSION NOT NULL,
    CONSTRAINT PK_PayerAccounts PRIMARY KEY (TenantId, PayerId),
    CONSTRAINT CK_Payer_PositiveFunds CHECK (AvailableBalance >= 0 AND ReservedBalance >= 0)
);

CREATE TABLE dbo.ClaimPaymentSagas (
    SagaId UNIQUEIDENTIFIER PRIMARY KEY,
    TenantId UNIQUEIDENTIFIER NOT NULL,
    ClaimId UNIQUEIDENTIFIER NOT NULL, -- Client-generated idempotency key, scoped to TenantId
    PayerId UNIQUEIDENTIFIER NOT NULL,
    ProviderNpi VARCHAR(10) NOT NULL,
    Amount DECIMAL(18, 2) NOT NULL,
    Status TINYINT NOT NULL, -- 1=Reserved, 2=Settled, 3=Compensated(RolledBack)
    TraceId VARCHAR(64) NOT NULL,
    CreatedAt DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_ClaimPaymentSagas_TenantClaim UNIQUE (TenantId, ClaimId),
    CONSTRAINT FK_ClaimPaymentSagas_Payer FOREIGN KEY (TenantId, PayerId) REFERENCES dbo.PayerAccounts(TenantId, PayerId)
);

CREATE TABLE dbo.OutboxMessages (
    MessageId UNIQUEIDENTIFIER PRIMARY KEY,
    TenantId UNIQUEIDENTIFIER NOT NULL,
    EventType VARCHAR(100) NOT NULL,
    AggregateId UNIQUEIDENTIFIER NOT NULL, -- ClaimId
    Payload NVARCHAR(MAX) NOT NULL,
    TraceId VARCHAR(64) NOT NULL,
    CreatedAt DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
    ProcessedAt DATETIME2(3) NULL
);

-- Filtered index keeps outbox polling sub-millisecond even with millions of historical rows.
CREATE INDEX IX_Outbox_Unprocessed ON dbo.OutboxMessages (TenantId, CreatedAt)
INCLUDE (MessageId, EventType, AggregateId, Payload, TraceId)
WHERE ProcessedAt IS NULL;

-- Status-driven reconciliation poll: age is an eligibility guard only.
-- Reconcile by confirmed clearinghouse status (Settled => mark settled; Failed/NotFound => compensate;
-- Pending/Unknown => no-op). Never compensate by age alone. Partitioning by TenantId supports fair
-- round-robin reads (ROW_NUMBER() OVER (PARTITION BY TenantId ORDER BY CreatedAt)) so one tenant's
-- backlog cannot starve another. In production use UPDLOCK, READPAST, ROWLOCK.
CREATE INDEX IX_ClaimPaymentSagas_StaleReserved ON dbo.ClaimPaymentSagas (TenantId, CreatedAt)
INCLUDE (SagaId, ClaimId, PayerId, ProviderNpi, Amount, TraceId)
WHERE Status = 1;
GO

CREATE OR ALTER PROCEDURE dbo.usp_ReserveClaimFundsWithOutbox
    @TenantId UNIQUEIDENTIFIER,
    @SagaId UNIQUEIDENTIFIER,
    @ClaimId UNIQUEIDENTIFIER,
    @PayerId UNIQUEIDENTIFIER,
    @ProviderNpi VARCHAR(10),
    @Amount DECIMAL(18, 2),
    @TraceId VARCHAR(64)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    -- Idempotency Gate: safe replay if a network retry sends the same tenant+claim pair.
    -- A different tenant may legitimately reuse the same client-generated ClaimId.
    IF EXISTS (SELECT 1 FROM dbo.ClaimPaymentSagas WHERE TenantId = @TenantId AND ClaimId = @ClaimId)
    BEGIN
        SELECT SagaId, Status FROM dbo.ClaimPaymentSagas
        WHERE TenantId = @TenantId AND ClaimId = @ClaimId;
        RETURN;
    END

    BEGIN TRANSACTION;

    -- Atomic Balance Check & Reservation (prevents SELECT + UPDATE race conditions & deadlocks)
    UPDATE dbo.PayerAccounts
    SET AvailableBalance = AvailableBalance - @Amount,
        ReservedBalance = ReservedBalance + @Amount
    WHERE TenantId = @TenantId
      AND PayerId = @PayerId
      AND AvailableBalance >= @Amount;

    IF @@ROWCOUNT = 0
    BEGIN
        ROLLBACK TRANSACTION;
        THROW 50001, 'Insufficient payer liquidity or invalid tenant/payer.', 1;
    END

    INSERT INTO dbo.ClaimPaymentSagas
        (SagaId, TenantId, ClaimId, PayerId, ProviderNpi, Amount, Status, TraceId)
    VALUES
        (@SagaId, @TenantId, @ClaimId, @PayerId, @ProviderNpi, @Amount, 1, @TraceId);

    -- Write integration event in the SAME ACID transaction (prevents dual-write data loss).
    -- TenantId is additive metadata so downstream consumers can partition/route by tenant.
    DECLARE @Payload NVARCHAR(MAX) = (
        SELECT @TenantId AS tenantId, @SagaId AS sagaId, @ClaimId AS claimId,
               @PayerId AS payerId, @ProviderNpi AS providerNpi,
               @Amount AS amount, @TraceId AS traceId
        FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
    );

    INSERT INTO dbo.OutboxMessages (MessageId, TenantId, EventType, AggregateId, Payload, TraceId)
    VALUES (NEWID(), @TenantId, 'ClaimFundsReserved.v1', @ClaimId, @Payload, @TraceId);

    COMMIT TRANSACTION;
    SELECT @SagaId AS SagaId, 1 AS Status;
END;
GO

-- ---------------------------------------------------------------------------
-- Optional Row-Level Security. The application principal is denied direct table
-- access below; RLS protects admins/reporting roles that can read the tables.
-- SET SESSION_CONTEXT(N'TenantId') must be called on every connection/tx that
-- reads tenant-scoped tables. The application itself resolves TenantId from the
-- authenticated 'tid' claim or X-Tenant-Id header before calling the procedure.
-- ---------------------------------------------------------------------------
CREATE SCHEMA Security;
GO
CREATE FUNCTION Security.fn_tenantPredicate(@TenantId UNIQUEIDENTIFIER)
RETURNS TABLE
WITH SCHEMABINDING
AS
RETURN SELECT 1 AS fn_accessResult
WHERE @TenantId = CAST(SESSION_CONTEXT(N'TenantId') AS UNIQUEIDENTIFIER);
GO
CREATE SECURITY POLICY Security.TenantFilter
ADD FILTER PREDICATE Security.fn_tenantPredicate(TenantId) ON dbo.PayerAccounts,
ADD FILTER PREDICATE Security.fn_tenantPredicate(TenantId) ON dbo.ClaimPaymentSagas,
ADD FILTER PREDICATE Security.fn_tenantPredicate(TenantId) ON dbo.OutboxMessages
WITH (STATE = ON);
GO

-- ---------------------------------------------------------------------------
-- Least-privilege RBAC for the application login.
-- The app role may only EXECUTE the reservation procedure. Direct table access is
-- denied so a compromised application credential cannot read payer balances or
-- delete outbox messages (transactional-outbox tampering / data exfiltration).
-- Ownership chaining (procedure and tables share the same owner) keeps the
-- procedure working even though the role is denied on the underlying tables.
-- ---------------------------------------------------------------------------
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'HealthcarePaymentsApp' AND type = 'R')
    EXEC('CREATE ROLE HealthcarePaymentsApp AUTHORIZATION dbo;');
GO

GRANT EXECUTE ON OBJECT::dbo.usp_ReserveClaimFundsWithOutbox TO HealthcarePaymentsApp;
GO

DENY SELECT, INSERT, UPDATE, DELETE ON OBJECT::dbo.PayerAccounts TO HealthcarePaymentsApp;
DENY SELECT, INSERT, UPDATE, DELETE ON OBJECT::dbo.ClaimPaymentSagas TO HealthcarePaymentsApp;
DENY SELECT, INSERT, UPDATE, DELETE ON OBJECT::dbo.OutboxMessages TO HealthcarePaymentsApp;
GO
