# System Architecture & Distributed Transaction Design

## 1. Why Saga + Transactional Outbox Over Two-Phase Commit (2PC)

In distributed financial architectures, Two-Phase Commit (2PC) couples service availability and holds physical database row/page locks across slow network calls:
* **In-Doubt Locks:** If a transaction coordinator crashes after Phase 1 (`Prepare`), SQL Server rows remain locked until manual recovery, halting concurrent settlements for that payer.
* **Availability Coupling:** Every participant (Ledger DB, Compliance Engine, External ACH Clearinghouse) must be online simultaneously.

### Our Solution: Semantic Locking + Local ACID Outbox
Instead of holding physical locks over HTTP, we split the write path into a sub-millisecond local ACID transaction followed by asynchronous orchestration with deterministic compensation:

```mermaid
sequenceDiagram
    autonumber
    actor Client as Angular UI / Batch Stream
    participant API as Payments.Api (Minimal API)
    participant Tenant as TenantResolutionMiddleware
    participant Guard as ClaimCompliancePolicy
    participant DB as SQL Server (Ledger + Outbox)
    participant ACH as Clearinghouse Gateway

    Client->>Tenant: POST /api/claims/settle (tid JWT or X-Tenant-Id + ClaimId)
    Tenant->>API: Resolved TenantId (400 problem+json if missing/invalid)
    API->>DB: EXEC usp_ReserveClaimFundsWithOutbox @TenantId
    Note over DB: Single ACID Tx:<br/>1. Check (TenantId, ClaimId) idempotency<br/>2. Move Available -> Reserved for that tenant payer<br/>3. Insert OutboxMessages row with TenantId payload
    DB-->>API: Reserved (SagaId, Status=1)

    API->>Guard: Validate(cmd) [Deterministic]
    alt Compliance Violation
        Guard-->>API: Rejected (e.g., > \$250k limit)
        API->>DB: CompensateReservationAsync()
        API-->>Client: 409 Conflict (Compensated)
    else Compliant
        API->>ACH: SettleAchAsync(SagaId, NPI, Amount)
        alt Clearinghouse Rejects
            ACH-->>API: False
            API->>DB: CompensateReservationAsync()
            API-->>Client: 409 Conflict (Compensated)
        else Clearinghouse Settles
            ACH-->>API: True
            API->>DB: MarkSettledAsync(SagaId, Status=2)
            API-->>Client: 200 OK (Settled + TraceId)
        end
    end
```

### Why ACH settlement stays synchronous

The outbox decouples *event publication*, not the clearinghouse call. `POST /api/claims/settle`
still invokes `SettleAchAsync` on the request path, and the reservation is released by
`CompensateReservationAsync` before the response leaves the API — on a guardrail violation, an ACH
rejection, or a `BrokenCircuitException`.

We deliberately do **not** put ACH disbursement behind an asynchronous acceptance queue:

* **Immediate consistency on the money path.** The caller learns the disbursement outcome in the
  same round trip that reserved the funds. There is no window where the API has answered
  "accepted" while the ledger still shows a provisional lock.
* **Liquidity protection during an outage.** Funds move `Available → Reserved` only for the span of
  the settlement attempt. When the ACH circuit is open the API fails fast, compensates, and returns
  `503` with `isTransient: true`, so a payer's balance is not parked behind a backlog that only
  drains after the clearinghouse recovers.
* **Queueing moves the lock, it does not remove it.** An acceptance queue turns an ACH outage into an
  unbounded backlog: every queued claim holds a reservation until a consumer reaches it, so a stalled
  or poison message can hold liquidity indefinitely. That trades bounded request latency for
  unbounded liquidity exposure.

The price is availability: a slow ACH lengthens the request and can fail it (15 s request timeout
→ `504`; 2 s per-attempt ACH timeout with jittered retries inside the circuit breaker). We accept
that because a rejected request is recoverable with the same `ClaimId`, whereas an indefinitely
reserved balance blocks every other provider paid by that payer.

**Caveat and reconciliation.** Compensation runs on the guarded failure paths above. If the request is
cancelled or the process crashes mid-flight, a saga can remain `Reserved`. `SagaReconciliationWorker`
periodically scans stale `Reserved` sagas (age is only an eligibility guard) and queries clearinghouse
status as the source of truth:

- `Settled` (confirmed) -> mark local saga `Settled` and emit `ClaimSettled.v1` (**no second ACH settlement**).
- `Failed` / `NotFound` (confirmed not disbursed) -> compensate reservation and emit `ClaimCompensated.v1`.
- `Pending` / `Unknown` / lookup error -> **conservative no-op** (leave `Reserved`, retry later).

This is status-driven reconciliation, not age-only compensation.

### Outbox relay semantics (implemented in-memory)

`InMemoryOutboxStore` mirrors the SQL contract that `sql/001_init_ledger_and_outbox.sql` describes:

1. **Claim** — select unprocessed rows with `AttemptCount < 5` and `LockedUntilUtc IS NULL OR <= NOW`, then stamp `LockedUntilUtc = NOW + 30s` and increment `AttemptCount`. The SQL equivalent is `WITH (UPDLOCK, READPAST, ROWLOCK)`.
2. **Publish** — `OutboxRelayWorker` emits the event; in production this is a Kafka/MQ producer.
3. **Complete with a fencing token** — `UPDATE ... WHERE MessageId = @Id AND LockedUntilUtc = @Lease`. A worker that stalled past its lease updates zero rows and cannot overwrite the row a healthy replica has since reclaimed.
4. **Dead-letter** — after five failed attempts the row is never claimed again and is visible through `GET /api/demo/outbox` in Development.

The tests in `tests/Payments.Tests/Shared/Outbox/OutboxRelayTests.cs` encode the lease, the zombie-writer rejection and the dead-letter cap.

---

## 2. Non-Blocking Ingestion Pipeline (`Features/IngestClaimBatch` $\rightarrow$ `Channels`)

To ingest large batch claim files (NDJSON/EDI) without exhausting thread-pool threads or triggering Gen 2 Garbage Collection pauses:

```mermaid
flowchart LR
    A[HTTP Request Body Stream] -->|FillPipeAsync| B[System.IO.Pipelines<br/>64KB High / 32KB Low Watermark]
    B -->|ReadOnlySequence| C[Utf8JsonReader<br/>Span-First Parsing]
    C -->|Valid Frame| D[Bounded Channel&lt;T&gt;<br/>Capacity: 10,000 / Wait Mode]
    C -->|Malformed JSON| E[Poison-Frame DLQ<br/>Persist + Structured Warning]
    D -->|ReadAllAsync| F[ClaimBatchConsumerWorker<br/>BackgroundService]
```

1. **TCP-Level Backpressure:** `PipeOptions` pauses `FillPipeAsync` at `65,536` bytes and resumes at `32,768` bytes if downstream processing slows down.
2. **Span-First Parsing:** `TryReadLine` slices the `ReadOnlySequence<byte>` at the next `\n` and `Utf8JsonReader` reads GUIDs and decimals directly from the UTF-8 bytes. The provider NPI is materialized once per frame because the command carries it as a `string`, so the accurate claim is "no intermediate string payloads", not "zero allocations". A hybrid `SequenceReader<byte>` reader remains on the roadmap.
3. **Tenant Stamp:** `POST /api/claims/ingest-batch` resolves the tenant before ingestion and stamps every NDJSON frame with that `TenantId`; client bodies cannot choose a tenant.
4. **Durable Poison-Frame DLQ + Admin Replay:** malformed frames are persisted to the ingest dead-letter store (`dbo.IngestDeadLetterFrames` in SQL mode; in-memory parity in dev/tests) with bounded payload (64KB), SHA-256 hash, failure reason, trace id, and `Quarantined` status before they are counted/rejected. Dev/admin replay (`POST /api/demo/ingest-dlq/{id}/replay`) is tenant-scoped, supports optional corrected payload repair, rejects truncated/still-invalid payloads with `422` (keeps `Quarantined`), and transitions `Quarantined -> Replayed` idempotently (SQL atomic `WHERE Status='Quarantined'` guard; repeated replay returns `alreadyReplayed: true` with no re-ingest). Raw payloads stay out of structured logs.
5. **Consumer Backpressure:** `Channel.CreateBounded<ClaimPaymentCommand>(10_000)` with `BoundedChannelFullMode.Wait` asynchronously suspends ingestion tasks rather than dropping messages or buffering unboundedly in RAM.

---

## 3. Dual-Control Engineering Governance

| Control Layer | Implementation | Purpose |
| :--- | :--- | :--- |
| **AI Guardrails** | `AGENTS.md` | Constrains OpenCode and Copilot to span-first hot paths, Saga+Outbox patterns, and OpenTelemetry `ActivitySource` tracing. |
| **Segregation of Duties** | `.github/CODEOWNERS` | Requires approval from the owner listed in `.github/CODEOWNERS` for changes to `/sql/`, `/src/Payments.Api/Features/SettleClaim/ClaimCompliancePolicy.cs`, `/AGENTS.md`, or `/.github/workflows/`. |
| **Automated CI Gates** | `.github/workflows/ci-cd.yml` | Enforces `dotnet build -warnaserror`, `dotnet format --verify-no-changes`, an 80% line-coverage floor (source-generated `[LoggerMessage]` code excluded via `coverlet.runsettings`), and blocks PR merges if concurrency, compensation, replay, outbox-fencing or rate-limit tests fail. |
| **Supply-Chain & Blast Radius** | `Directory.Packages.props`, `.github/workflows/` & `index.html` | Enforces `--locked-mode` SHA-512 lockfiles, `SecurityCodeScan`/`SonarAnalyzer` (`PrivateAssets="all"`), CodeQL, dependency review, CycloneDX SBOM generation, `GRANT EXECUTE`-only SQL RBAC, and strict browser CSP (`connect-src 'self'`). |

---

## 4. Template Scope vs. Production Hardening Roadmap

This repository is structured as a lightweight, self-contained reference template (requiring no external database, broker, or Docker daemon to build and run) for local concurrency, resilience, and idempotency testing.
* **Current Reference Implementation:** Uses an in-memory ledger and deterministic clearinghouse simulator alongside `Microsoft.Extensions.Http.Resilience` (jittered retries, circuit breaker, timeouts), per-tenant edge rate limiting, tenant-composite idempotency/single-flight, reference T-SQL DDL (`sql/001_init_ledger_and_outbox.sql`) with optional RLS, non-blocking `System.IO.Pipelines` ingestion with per-frame poison quarantine, an in-memory leased/fenced outbox relay, a read model (`/api/payers/{id}/balance`, `/api/sagas/{id}`), and a real `ActivityListener` that produces W3C trace ids.
* **Production Hardening Roadmap:** Details future enhancements including SQL-backed lease-based Outbox Relay workers (`UPDLOCK, READPAST, ROWLOCK`) at production scale, authenticated DLQ replay workflows (`Quarantined -> Replayed`), and `Testcontainers.MsSql` / OpenTelemetry OTLP integration.

### Production-Ready Target Architecture (End-to-End Blueprint)

The diagram below illustrates the full production target state—combining our current **supply-chain security**, **browser CSP**, **edge rate limiting**, **single-flight coalescing**, and **Polly v8 circuit breaker** controls with the **lease-based T-SQL Outbox Relay (`UPDLOCK, READPAST, ROWLOCK`)** and **downstream consumer deduplication**:

```mermaid
flowchart TD
    subgraph GOV["0. Supply-Chain & Compiler Governance Gate (Build / CI / GitHub)"]
        direction LR
        CPM["Directory.Packages.props + packages.lock.json<br/>(--locked-mode SHA-512 verification)"]
        ROSLYN["Directory.Build.props<br/>(-warnaserror + SecurityCodeScan + SonarAnalyzer)"]
        OWNERS[".github/CODEOWNERS<br/>(Dual-Control on SQL, Guardrails & Props)"]
    end

    subgraph INGRESS["1. Hardened Client, Edge Load Shedding & Local ACID Boundary"]
        direction TB
        CLIENT["Angular UI (Strict CSP + exhaustMap)<br/>or Batch NDJSON Stream"]
        TENANT["TenantResolutionMiddleware<br/>tid JWT claim or X-Tenant-Id header<br/>400 problem+json when missing/invalid"]
        RL["Edge Token-Bucket Rate Limiter (PaymentIngressPolicy)<br/>Partitioned by TenantId, QueueLimit 0<br/>429 Too Many Requests + Jittered Retry-After (1-5s)"]
        COALESCE["Payments.Api Pod<br/>1. Single-Flight Coalescing: ConcurrentDictionary&lt;(TenantId, ClaimId), Lazy&lt;Task&gt;&gt;<br/>2. Deterministic Guardrail: &lt;= \$250k, 10-digit NPI<br/>3. Least-Privilege EXECUTE-only SQL RBAC"]
        SQL["SQL Server (Primary OLTP — Single Local ACID Transaction)<br/>(a) ClaimPaymentSagas → UNIQUE(TenantId, ClaimId) check (Settled → 200; Reserved → 409)<br/>(b) PayerAccounts → PK(TenantId, PayerId), Semantic Lock: AvailableBalance - Amt, ReservedBalance + Amt<br/>(c) OutboxMessages → INSERT (MessageId, TenantId, ClaimId, Payload, TraceId, ProcessedAt=NULL)"]

        CLIENT -->|"POST /api/claims/settle<br/>(X-Tenant-Id or tid + ClaimId + W3C traceparent)"| TENANT
        TENANT --> RL
        RL --> COALESCE
        COALESCE -->|"EXEC usp_ReserveClaimFundsWithOutbox"| SQL
    end

    GOV -.->|"Enforces build, test & review gates"| INGRESS

    subgraph RELAY["2. Lock-Free Horizontal Outbox Relay & Resilient Egress (Scaled-Out Pods)"]
        direction TB
        PODA["OutboxRelayWorker (Pod A)<br/>PeriodicTimer (200ms)<br/>Claims Rows 1..50 WITH (UPDLOCK, READPAST, ROWLOCK)<br/>LockedUntilUtc = NOW + 30s | AttemptCount += 1"]
        PODB["OutboxRelayWorker (Pod B)<br/>PeriodicTimer (200ms)<br/>Skips Rows 1..50 immediately (zero wait!)<br/>Claims Rows 51..100 | LockedUntilUtc = NOW + 30s"]
        CHAN["Bounded Channel&lt;T&gt; (Cap: 10,000 default)<br/>FullMode.Wait Backpressure + W3C ActivityContext"]
        POLLY["Polly v8 Egress Guard (AchClearinghouseGuard)<br/>• Decorrelated Jitter Exponential Retries (UseJitter = true)<br/>• Circuit Breaker (FailureRatio = 0.5, 30s break) + 2s Timeout<br/>• Open Circuit → CompensateReservationAsync() + 503 Fast Fail"]
        SUCC["Publish Succeeds<br/>1. Broker ACK (Partition Key = TenantId + ClaimId, tenantId in payload)<br/>2. Fencing-Token Completion:<br/>UPDATE OutboxMessages SET ProcessedAt = NOW<br/>WHERE MessageId = @Id AND LockedUntilUtc = @Lease"]
        CRASH["Pod A Crashes / GC Freeze<br/>1. ProcessedAt stays NULL; after 30s lease expires<br/>2. Pod B reclaims expired row & republishes<br/>3. Late Pod A UPDATE fails (0 rows affected — zombie blocked)<br/>4. AttemptCount &gt;= 5 → Dead-Letter / Alert"]

        PODA --> CHAN
        PODB --> CHAN
        CHAN --> POLLY
        POLLY --> SUCC
        POLLY -.-> CRASH
    end

    SQL -->|"Filtered Covering Index: IX_Outbox_ActivePoll<br/>WHERE ProcessedAt IS NULL AND AttemptCount &lt; 5"| PODA
    SQL -->|"Filtered Covering Index: IX_Outbox_ActivePoll"| PODB

    subgraph CONSUMER["3. Downstream Idempotent Consumers (At-Least-Once → Effectively-Once)"]
        direction LR
        BROKER["Kafka / IBM MQ<br/>(Key: TenantId + ClaimId, Headers: tenantId + traceparent)"]
        INBOX["Clearinghouse / Settlement Consumer<br/>Single Local Consumer Tx:<br/>1. INSERT INTO Inbox (MessageId) (PK violation → ignore retry)<br/>2. Execute downstream settlement"]
        BROKER --> INBOX
    end

    SUCC --> BROKER
    CRASH --> BROKER
```
