# Reference Template vs. Production-Ready Gap Analysis

This repository is a **single-runtime-dependency** (.NET 10 + `Microsoft.Extensions.Http.Resilience`) reference template for local concurrency, Saga compensation, outbox relay and idempotency testing. It needs no Docker, SQL Server, or external message broker.

The comparison below shows how the current reference template differs from a **production-ready deployment**, aligned directly with **Section 4** of [`docs/ARCHITECTURE.md`](ARCHITECTURE.md).

---

## Reference Template vs. Production-Ready Comparison

| Capability | Current Reference Template | Production-Ready Target State |
| :--- | :--- | :--- |
| **Ledger & Outbox Persistence** | Uses `InMemoryPaymentLedgerStore` and `InMemoryOutboxStore` (`ConcurrentDictionary`/`Dictionary`). Reference T-SQL DDL (`sql/001_init_ledger_and_outbox.sql`) is included for schema validation but is not wired to runtime execution. | Wired to **SQL Server / Azure SQL** via `Microsoft.Data.SqlClient`, executing the atomic reservation and the outbox insert inside one local ACID transaction. |
| **Transactional Outbox Relay** | ✅ `OutboxRelayWorker` claims a batch under a 30-second lease, completes it with a fencing token, and dead-letters after five failed attempts. The store is in-memory; `GET /api/demo/outbox` exposes it in Development. | SQL-backed relay polling `dbo.OutboxMessages` `WITH (UPDLOCK, READPAST, ROWLOCK)` across scaled-out replicas, publishing to Kafka/IBM MQ with fencing-token completion. |
| **State-Aware Replay Short-Circuiting** | ✅ A `Settled` `(TenantId, ClaimId)` replay returns the cached `SagaExecutionRecord` without re-running guardrails or issuing a second ACH call. | Same contract, backed by the persisted saga row. |
| **Durable Batch Ingestion & Poison-Frame Quarantine** | ✅ Malformed NDJSON frames are durably quarantined to a tenant-scoped dead-letter store (`dbo.IngestDeadLetterFrames` in SQL mode, in-memory parity in dev/tests) with bounded raw payload (64KB), SHA-256 hash, failure reason, trace id, and `Quarantined` status; valid frames continue and the batch still returns `202`. | Authenticated DLQ replay workflow (`Quarantined -> Replayed`) and hybrid `ReadOnlySpan<byte>` / `SequenceReader<byte>` framing. |
| **ACH Clearinghouse Gateway** | `SimulatedClearinghouseGateway` runs in-process and deterministically rejects NPIs starting with `999`; `HttpClearinghouseGateway` wraps the real HTTP path in `Microsoft.Extensions.Http.Resilience`. Settlement is synchronous with compensation on guarded failure paths. A status-driven reconciliation worker reclaims/converges stale `Reserved` sagas from confirmed clearinghouse status (conservative no-op on unknown). | Typed HTTP/gRPC **ISO 20022 / NACHA ACH client** with mTLS, authoritative status lookup, and production claim/lease reconciliation across replicas. |
| **Read Model & Observability** | ✅ `GET /api/payers/{id}/balance` and `GET /api/sagas/{id}`; an `ActivityListener` makes the `ActivitySource`s real so `traceId` is a server-generated W3C id. | **OpenTelemetry OTLP exporters** for traces and metrics, plus HIPAA/SOC2 audit logs. |
| **Integration Testing** | 39 in-memory xUnit tests covering tenant isolation, concurrency, compensation, replay, outbox fencing, poison frames, tenant-partitioned rate limiting and the HTTP surface. | Automated **`Testcontainers.MsSql`** suite validating real `UPDLOCK`/`READPAST` lock contention and SQL constraints. |
| **API Security & Multi-Tenancy** | Tenant resolution from `tid` JWT claim or `X-Tenant-Id` header (`400` when missing/invalid), per-tenant token-bucket rate limiting, tenant-scoped balances/sagas/outbox, a 15-second request timeout, and RFC 7807 errors. Header-based tenant selection is for local/demo use. | **OAuth 2.0 / OIDC JWT authentication middleware** ahead of tenant resolution, scope-based authorization (`claims.settle`), database-enforced tenant RLS, and mTLS for clearinghouse callbacks. |
| **Analyzer & Frontend Supply-Chain** | Pinned `SecurityCodeScan` / `SonarAnalyzer`, `-warnaserror`, locked restore, `dotnet format` gate, 80% coverage floor, CodeQL, dependency review, CycloneDX SBOM generation and `npm audit`. | `<AnalysisMode>All</AnalysisMode>` and Socket.dev gates. |

---

## Production Hardening Checklist

* [x] **State-Aware Replay Short-Circuiting:** short-circuit already-`Settled` replays before guardrails or ACH.
* [x] **Poison-Frame Quarantine:** isolate malformed NDJSON frames without failing valid batch records.
* [x] **Transactional Outbox Relay:** leased, fenced, dead-lettering in-memory relay.
* [x] **Read Model & Tracing:** balance/saga endpoints and a real `ActivityListener`.
* [x] **Edge Rate Limiting:** per-tenant token bucket with `QueueLimit = 0` and jittered `Retry-After`.
* [x] **CI Hardening:** format gate, coverage floor, CodeQL, dependency review, npm audit and CycloneDX SBOM generation.
* [ ] **SQL Server & Outbox Relay:** wire `sql/001_init_ledger_and_outbox.sql` to `Payments.Api` and replace the in-memory relay with the `UPDLOCK, READPAST` implementation.
* [x] **Stuck-Saga Reaper (status-driven reconciliation):** periodic worker scans stale `Reserved` sagas, queries clearinghouse status, and converges only on confirmed outcomes (`Settled` => mark settled; `Failed/NotFound` => compensate). `Pending/Unknown`/lookup errors are a conservative no-op fallback (never age-only compensation, never second ACH settlement).
* [x] **Durable Poison-Frame Store:** persist quarantined frames with bounded payload/hash, trace metadata, tenant RLS (`sql/003_ingest_dead_letter_frames.sql`), and dev inspection via `/api/demo/ingest-dlq`.
* [x] **DLQ Admin Replay Workflow:** tenant-scoped replay endpoint with optional corrected payload, idempotent `Quarantined -> Replayed` transition, truncation/invalid-payload rejection, and replay audit metadata (`sql/004_ingest_dlq_replay_metadata.sql`).
* [ ] **Testcontainers & OpenTelemetry OTLP:** add `Testcontainers.MsSql` concurrency tests and OTLP exporters.
* [ ] **Authentication:** enforce JWT bearer authentication before `TenantResolutionMiddleware` so `tid` is a validated claim; the header fallback is then disabled in Production. Database RLS (`SESSION_CONTEXT(N'TenantId')`) is documented in `sql/001_init_ledger_and_outbox.sql` but not exercised by the in-memory runtime.
* [ ] **Analyzer Hardening:** enable `<AnalysisMode>All</AnalysisMode>` (CycloneDX SBOM generation is already in CI).
* [ ] **Frontend audit gate:** restore `npm audit --audit-level=high` for dev dependencies once `pacote` supports `tar` 8; the current gate fails shipped deps at high and build tooling at critical, with the unfixable high `tar` finding accepted and documented in `SECURITY.md`.
