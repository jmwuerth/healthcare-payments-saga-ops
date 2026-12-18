# Reference Template vs. Production-Ready Gap Analysis

This repository is a **single-runtime-dependency** (.NET 10 + `Microsoft.Extensions.Http.Resilience`) reference template for local concurrency, Saga compensation, outbox relay and idempotency testing. It needs no Docker, SQL Server, or external message broker.

The comparison below shows how the current reference template differs from a **production-ready deployment**, aligned directly with **Section 4** of [`docs/ARCHITECTURE.md`](ARCHITECTURE.md).

---

## Reference Template vs. Production-Ready Comparison

| Capability | Current Reference Template | Production-Ready Target State |
| :--- | :--- | :--- |
| **Ledger & Outbox Persistence** | Uses `InMemoryPaymentLedgerStore` and `InMemoryOutboxStore` (`ConcurrentDictionary`/`Dictionary`). Reference T-SQL DDL (`sql/001_init_ledger_and_outbox.sql`) is included for schema validation but is not wired to runtime execution. | Wired to **SQL Server / Azure SQL** via `Microsoft.Data.SqlClient`, executing the atomic reservation and the outbox insert inside one local ACID transaction. |
| **Transactional Outbox Relay** | ✅ `OutboxRelayWorker` claims a batch under a 30-second lease, completes it with a fencing token, and dead-letters after five failed attempts. The store is in-memory; `GET /api/demo/outbox` exposes it in Development. | SQL-backed relay polling `dbo.OutboxMessages` `WITH (UPDLOCK, READPAST, ROWLOCK)` across scaled-out replicas, publishing to Kafka/IBM MQ with fencing-token completion. |
| **State-Aware Replay Short-Circuiting** | ✅ A `Settled` `ClaimId` replay returns the cached `SagaExecutionRecord` without re-running guardrails or issuing a second ACH call. | Same contract, backed by the persisted saga row. |
| **Durable Batch Ingestion & Poison-Frame Quarantine** | ✅ Malformed NDJSON frames are logged and counted (`rejected`) while valid frames continue; a final record without a trailing newline is flushed. The batch still returns `202`. | Durable poison-frame dead-letter store with trace metadata, plus hybrid `ReadOnlySpan<byte>` / `SequenceReader<byte>` framing. |
| **ACH Clearinghouse Gateway** | `SimulatedClearinghouseGateway` runs in-process and deterministically rejects NPIs starting with `999`; `HttpClearinghouseGateway` wraps the real HTTP path in `Microsoft.Extensions.Http.Resilience`. Settlement is synchronous with compensation on guarded failure paths. A status-driven reconciliation worker reclaims/converges stale `Reserved` sagas from confirmed clearinghouse status (conservative no-op on unknown). | Typed HTTP/gRPC **ISO 20022 / NACHA ACH client** with mTLS, authoritative status lookup, and production claim/lease reconciliation across replicas. |
| **Read Model & Observability** | ✅ `GET /api/payers/{id}/balance` and `GET /api/sagas/{id}`; an `ActivityListener` makes the `ActivitySource`s real so `traceId` is a server-generated W3C id. | **OpenTelemetry OTLP exporters** for traces and metrics, plus HIPAA/SOC2 audit logs. |
| **Integration Testing** | 25 in-memory xUnit tests (95% line coverage, generated logging excluded) covering concurrency, compensation, replay, outbox fencing, poison frames, rate limiting and the HTTP surface. | Automated **`Testcontainers.MsSql`** suite validating real `UPDLOCK`/`READPAST` lock contention and SQL constraints. |
| **API Security & Multi-Tenancy** | Per-client token-bucket rate limiting, a 15-second request timeout, and RFC 7807 errors. Endpoints are unauthenticated. | **OAuth 2.0 / OIDC JWT authentication**, scope-based authorization (`claims.settle`), payer-tenant isolation, and mTLS for clearinghouse callbacks. |
| **Analyzer & Frontend Supply-Chain** | Pinned `SecurityCodeScan` / `SonarAnalyzer`, `-warnaserror`, locked restore, `dotnet format` gate, 80% coverage floor, CodeQL, dependency review, CycloneDX SBOM generation and `npm audit`. | `<AnalysisMode>All</AnalysisMode>` and Socket.dev gates. |

---

## Production Hardening Checklist

* [x] **State-Aware Replay Short-Circuiting:** short-circuit already-`Settled` replays before guardrails or ACH.
* [x] **Poison-Frame Quarantine:** isolate malformed NDJSON frames without failing valid batch records.
* [x] **Transactional Outbox Relay:** leased, fenced, dead-lettering in-memory relay.
* [x] **Read Model & Tracing:** balance/saga endpoints and a real `ActivityListener`.
* [x] **Edge Rate Limiting:** per-client token bucket with `QueueLimit = 0` and jittered `Retry-After`.
* [x] **CI Hardening:** format gate, coverage floor, CodeQL, dependency review, npm audit and CycloneDX SBOM generation.
* [ ] **SQL Server & Outbox Relay:** wire `sql/001_init_ledger_and_outbox.sql` to `Payments.Api` and replace the in-memory relay with the `UPDLOCK, READPAST` implementation.
* [x] **Stuck-Saga Reaper (status-driven reconciliation):** periodic worker scans stale `Reserved` sagas, queries clearinghouse status, and converges only on confirmed outcomes (`Settled` => mark settled; `Failed/NotFound` => compensate). `Pending/Unknown`/lookup errors are a conservative no-op fallback (never age-only compensation, never second ACH settlement).
* [ ] **Durable Poison-Frame Store:** persist quarantined frames with trace metadata.
* [ ] **Testcontainers & OpenTelemetry OTLP:** add `Testcontainers.MsSql` concurrency tests and OTLP exporters.
* [ ] **Authentication & Tenant Scoping:** enforce JWT bearer auth and payer-tenant isolation on `/api/claims/*`.
* [ ] **Analyzer Hardening:** enable `<AnalysisMode>All</AnalysisMode>` (CycloneDX SBOM generation is already in CI).
* [ ] **Frontend audit gate:** restore `npm audit --audit-level=high` for dev dependencies once `pacote` supports `tar` 8; the current gate fails shipped deps at high and build tooling at critical, with the unfixable high `tar` finding accepted and documented in `SECURITY.md`.
