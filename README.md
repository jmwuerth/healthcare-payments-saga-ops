# Healthcare Payments Saga & Non-Blocking Ingestion Template

[![CI quality gate](https://img.shields.io/badge/CI-see%20Actions-brightgreen.svg)](.github/workflows/ci-cd.yml)

## TL;DR

- **What it is:** A self-contained .NET 10 (C#) + Angular reference template for healthcare claim-payment settlement. It demonstrates safe payment workflows without requiring a database, message broker, or container runtime.
- **Core patterns:** Saga orchestration with compensating refunds (instead of 2PC); idempotent `ClaimId` (client idempotency key: rotated on successful **200 OK**, preserved on **409 Conflict** for safe retries; server correlates work via **Saga ID**, requests via **Trace ID**) with single-flight coalescing; and non-blocking NDJSON ingestion using `System.IO.Pipelines` into a bounded `Channel<T>` (backpressure/poison-frame quarantine). The Angular demo uses `exhaustMap` so rapid clicks send one in-flight `POST /api/claims/settle` (visible in DevTools Network), showing key rotation vs preserved-key retries.
- **Safety & resilience:** Post-reservation compliance/ACH checks that compensate on failure; RFC 7807 `problem+json` outcomes (`409` business/compensation, `503` transient circuit-open); token-bucket admission control with jittered `429 Retry-After`.
- **Stuck-saga reconciliation:** A periodic background worker scans stale `Reserved` sagas, queries clearinghouse settlement status, and converges state only on confirmed outcomes (mark `Settled` on confirmed settlement; compensate on confirmed not-found/failed). Unknown/pending lookups are a conservative no-op fallback (never age-only compensation, never a second ACH settlement).
- **Governance & supply chain:** Guardrails-as-code + CODEOWNERS-gated high-risk paths, locked restores (`packages.lock.json`), analyzers with warnings-as-errors, tests/coverage floor, and CI security gates (CodeQL, dependency review, CycloneDX SBOMs).
- **Quick start:** `dotnet run --project src/Payments.Api` (`http://localhost:5065`), then `scripts/demo.sh`; optional UI: `cd frontend && npm install && npm start`.

### The demo (Saga and reconciliation)

#### Quickest way (scripted)

From the repo root (requires the .NET 10 SDK pinned by `global.json`):

```bash
scripts/demo.sh
```

What it does (`scripts/demo.sh`):
- If nothing is listening on `http://localhost:5065`, it starts `Payments.Api` in the background (`dotnet run --project src/Payments.Api --configuration Release`, log: `/tmp/payments-api-demo.log`).
- Waits for `/health`, then seeds demo payer liquidity (`POST /api/demo/seed`).
- Runs the scenarios and prints each result: happy-path settle (200), idempotent replay of the same `claimId` (200, balance unchanged), compensation for an NPI starting with `999` (409, funds restored), poison NDJSON frame quarantine (202 with queued/rejected counts), a 150-request burst (429s from rate limiting), status-driven reconciliation of a stuck reservation, and an outbox summary.

> **Note (demo NPI `999...`):** In this demo, an NPI starting with `999` (e.g., `9990000000`) is a deterministic test trigger in `SimulatedClearinghouseGateway` (`StartsWith("999")`), not a real-world NPI validation rule. It simulates an ACH/clearinghouse rejection after reservation so the saga compensates and returns `409` with funds restored. The compliance guardrail only requires a 10-digit numeric NPI; it does not perform Luhn or NPPES validation.

You can override the target with `BASE_URL=...` (and `PAYER_ID=...`) if needed.

## Manual / interactive option

```bash
# Terminal 1: start the API (Development seeds payer liquidity)
dotnet run --project src/Payments.Api
# -> http://localhost:5065
```

```bash
# Terminal 2: run the scripted walkthrough against the running API
scripts/demo.sh
```

## Optional Angular UI

With the API running on `:5065`:

```bash
cd frontend
npm install
npm start
```

This proxies `/api` to `http://localhost:5065` (see `frontend/proxy.conf.json`). For an offline UI without the .NET API, use `npm run start:mock` (200 mock) or `npm run start:mock:409` (compensation mock) on `:3000`.

#### Output from running `scripts/demo.sh`

```text
Starting Payments.Api on http://localhost:5065 ...

== 0. Seed payer liquidity ==============================================
available balance: {"payerId":"11111111-1111-1111-1111-111111111111","availableBalance":5000000}

== 1. Happy path: settle a compliant claim ==============================
HTTP 200  {"sagaId":"2bcda10f-e34f-4228-a70b-d187a5924817","claimId":"17698d37-b025-42fc-b6e8-93c8619123ef","amount":12500,"state":2,"traceId":"c9c81541e18caef353a142e3d569cf57","failureReason":null,"isTransient":false}
available balance: {"payerId":"11111111-1111-1111-1111-111111111111","availableBalance":4987500}

== 2. Idempotent replay: same ClaimId, no second ACH call ===============
HTTP 200  {"sagaId":"2bcda10f-e34f-4228-a70b-d187a5924817","claimId":"17698d37-b025-42fc-b6e8-93c8619123ef","amount":12500,"state":2,"traceId":"c9c81541e18caef353a142e3d569cf57","failureReason":null,"isTransient":false}
available balance: {"payerId":"11111111-1111-1111-1111-111111111111","availableBalance":4987500}  (unchanged)

== 3. Compensation: ACH rejects NPI starting with 999 ===================
HTTP 409  {"type":"https://httpstatuses.io/409","title":"Saga compensated","status":409,"detail":"Clearinghouse settlement rejected","instance":"/api/claims/2f881dd7-7748-4022-bbeb-443d03316f76","failureReason":"Clearinghouse settlement rejected","state":3,"isTransient":false,"sagaId":"6dcf355f-130e-4545-acdb-cbfb780baac1","claimId":"2f881dd7-7748-4022-bbeb-443d03316f76","amount":250,"traceId":"3d1256bb193e4aef1cc1fb96ea0dc5a8","saga":{"sagaId":"6dcf355f-130e-4545-acdb-cbfb780baac1","claimId":"2f881dd7-7748-4022-bbeb-443d03316f76","amount":250,"state":3,"traceId":"3d1256bb193e4aef1cc1fb96ea0dc5a8","failureReason":"Clearinghouse settlement rejected","isTransient":false}}
available balance: {"payerId":"11111111-1111-1111-1111-111111111111","availableBalance":4987500}  (restored)

== 4. Poison-frame quarantine: one bad NDJSON line, batch still 202 ======
HTTP 202  {"queued":1,"rejected":1,"total":2}

== 5. Thundering herd: 150 concurrent requests ==========================
   120 200
    30 429

== 6. Status-driven reconciliation: stuck Reserved + NotFound => compensated =
stuck saga: 6b46af7b-88da-43ce-b490-4835046a178d (Reserved, funds held)
reconciliation: {"candidates":1,"settled":0,"compensated":1,"skippedUnknown":0}
saga after: {"sagaId":"6b46af7b-88da-43ce-b490-4835046a178d","claimId":"de0f13e2-dec5-47ef-9db2-25b2527b9cca","amount":250,"state":3,"traceId":"demo-reconcile","failureReason":"Clearinghouse confirmed no settlement received (reconciliation)","isTransient":false}
available balance: {"payerId":"11111111-1111-1111-1111-111111111111","availableBalance":4987489}  (restored after confirmed NotFound)

== 7. Outbox relay: events written in the reservation transaction ========
  10 events, 10 relayed

Done.
```

A financial-engineering reference implementation and GitHub Repository Template built with **.NET 10 (C#)**, **T-SQL**, and **Angular**. It is deliberately self-contained: the runnable demo needs no database, broker, or container runtime.

This repository demonstrates two core pillars required for high-throughput financial and healthcare payment systems:
1. **Resilient Distributed Transactions & Low-Latency I/O:** Replacing brittle Two-Phase Commit (2PC) distributed locks with **Saga Orchestration + Transactional Outbox**, paired with span-first `System.IO.Pipelines` → `System.Threading.Channels` ingestion.
2. **Engineering Governance & Guardrails-as-Code:** Enforcing bank-ready standards at the template level via `AGENTS.md` (for OpenCode/Copilot), dual-control `.github/CODEOWNERS` reviews, and mandatory CI/CD concurrency, formatting and coverage gates.

---

## Repository Structure

```text
├── .github/
│   ├── CODEOWNERS                  # Dual-control approval rules for SQL, Guardrails & CI/CD
│   └── workflows/
│       └── ci-cd.yml               # Blocks PRs/merges unless .NET, xUnit & Angular AOT gates pass
├── docs/
│   ├── ARCHITECTURE.md             # Deep dive: 2PC vs. Saga/Outbox & Pipelines backpressure
│   ├── images/saga-idempotency-demo.png # Split-screen UI + DevTools Network proof of idempotency.
│   └── images/saga-compensation-409-demo.png # 409 Conflict proof: automatic compensation + preserved key.
├── frontend/
│   ├── mock-api.mjs                  # Cross-platform Node mock API (200 OK / 409 Conflict)
│   ├── package.json                  # Angular 20 workspace + concurrently scripts
│   ├── proxy.conf.json               # Forwards /api to http://localhost:5065 (real Payments.Api)
│   ├── proxy.mock.conf.json          # Forwards /api to http://localhost:3000 (offline mock)
│   └── src/
│       ├── index.html                # Mounts <app-claim-settlement>
│       ├── main.ts                   # Bootstrap with provideHttpClient()
│       └── app/
│           └── claim-settlement.component.ts # Angular standalone UI with exhaustMap double-click guard
├── sql/
│   └── 001_init_ledger_and_outbox.sql # Atomic balance reservation + Transactional Outbox DDL/SP
├── src/Payments.Api/
│   ├── Guardrails/
│   │   └── PaymentComplianceGuardrail.cs # Deterministic policy & NPI invariants
│   ├── Hosting/
│   │   ├── AchResiliencePipeline.cs      # Jittered retry + circuit breaker for ACH egress
│   │   ├── ActivityListenerHostedService.cs # Real W3C trace ids for saga + ingest spans
│   │   ├── ClaimSagaConsumerWorker.cs    # Drains the bounded channel
│   │   ├── DemoDataSeeder.cs             # Development-only payer liquidity
│   │   ├── HttpClearinghouseGateway.cs   # ACH client (falls back to simulator when BaseUrl unset)
│   │   ├── SagaReconciliationWorker.cs   # Status-driven reconciliation for stale Reserved sagas
│   │   └── SimulatedClearinghouseGateway.cs # Deterministic ACH + reconciliation status simulator
│   ├── Outbox/
│   │   ├── IOutboxStore.cs               # Leased, fenced in-memory outbox
│   │   └── OutboxRelayWorker.cs          # PeriodicTimer relay with fencing tokens
│   ├── Pipelines/
│   │   └── ClaimStreamIngestor.cs        # Pipelines + bounded channel + poison quarantine
│   ├── Sagas/
│   │   └── ClaimPaymentSagaOrchestrator.cs # Saga coordinator + compensating refunds
│   └── Program.cs                        # Minimal API, health, read model, demo/reconciliation endpoints
├── scripts/
│   └── demo.sh                           # 200 / 409 / replay / poison / 429 / reconciliation walkthrough
├── tests/Payments.Tests/
│   ├── PaymentSagaAndPipelineTests.cs    # Race-condition, compensation & replay tests
│   ├── ResilienceAndThunderingHerdTests.cs # 429, circuit breaker, coalescing
│   ├── ClaimStreamIngestorTests.cs       # Poison frames, trailing frame, CRLF
│   ├── OutboxRelayTests.cs               # Lease, fencing token, dead-letter
│   ├── SagaReadModelTests.cs             # Read model + outbox integration
│   ├── SagaReconciliationWorkerTests.cs  # Status-driven stale-saga convergence tests
│   └── ApiSurfaceTests.cs                # HTTP status mapping and ProblemDetails
└── AGENTS.md                             # AI coding assistant constraints (OpenCode / Copilot)
```

---

## Key Architectural Highlights

### Current Implementation Flow (as implemented)

```mermaid
flowchart TD

    subgraph CLIENT["Tier 1 · Angular Client"]
        direction TB
        UI["ClaimSettlementComponent · RxJS exhaustMap drops duplicate clicks while a saga is in flight"]
        KEY["Client-generated claimId · rotated on 200 OK · preserved on 409 Conflict"]
        UI --> KEY
    end

    subgraph INGRESS["Tier 2 · Ingress · .NET 10 Minimal API (Program.cs)"]
        direction TB
        RATE["PaymentIngressPolicy token bucket · 100 burst / 50 per second · QueueLimit 0 · 429 with jittered Retry-After 1-5s"]
        SETTLE["POST /api/claims/settle · synchronous saga execution"]
        BATCH["POST /api/claims/ingest-batch · NDJSON request body"]
        ING["ClaimStreamIngestor · System.IO.Pipelines fill and read loops · newline framing · Utf8JsonReader"]
        CHAN["Bounded Channel of ClaimPaymentCommand · capacity 10,000 · FullMode Wait backpressure"]
        WORKER["ClaimSagaConsumerWorker · BackgroundService · awaits orchestrator per frame"]
        ACC["202 Accepted · queued and rejected frame counts"]
        POISON["Malformed NDJSON line · quarantined and counted · batch still returns 202"]
        RATE --> SETTLE
        RATE --> BATCH
        BATCH --> ING
        ING --> CHAN
        CHAN --> WORKER
        ING --> ACC
        ING -.-> POISON
    end

    KEY -->|"POST /api/claims/settle"| RATE

    subgraph SAGA["Tier 3 · Saga Orchestration (ClaimPaymentSagaOrchestrator)"]
        direction TB
        COALESCE["Single-flight coalescing · ConcurrentDictionary of Lazy Task keyed by ClaimId · 50 duplicate retries collapse into 1 execution"]
        S1["Step 1 · InMemoryPaymentLedgerStore.TryReserveFundsAsync · ClaimId idempotency gate"]
        S1A["ClaimId already Settled · short-circuit · return cached SagaExecutionRecord"]
        S1B["ClaimId still Reserved · reject duplicate in-flight attempt"]
        S1C["ClaimId Compensated · drop stale key · reserve cleanly on retry"]
        S1D["AvailableBalance below amount · reject with empty SagaId"]
        S2["Step 2 · PaymentComplianceGuardrail.Validate · amount above 0 · at most $250,000 · exactly 10 numeric NPI digits"]
        S3["Step 3 · HttpClearinghouseGateway.SettleAchAsync · AchClearinghouseGuard jittered retry · circuit breaker FailureRatio 0.5 · 2s per-attempt timeout"]
        SIM["SimulatedClearinghouseGateway · deterministic fallback when Clearinghouse:BaseUrl is unset · rejects NPIs starting with 999"]
        OBX["Transactional outbox · ClaimFundsReserved.v1 / ClaimSettled.v1 / ClaimCompensated.v1 · leased relay with fencing tokens"]
        DDL["Reference only · sql/001_init_ledger_and_outbox.sql · PayerAccounts · ClaimPaymentSagas · OutboxMessages · usp_ReserveClaimFundsWithOutbox · never executed at runtime"]
        S1 --> S1A
        S1 --> S1B
        S1 --> S1C
        S1 --> S1D
        S1 -->|"funds reserved atomically"| S2
        S1 -->|"outbox event"| OBX
        S2 -->|"compliant"| S3
        DDL -.-> S1
        S3 -.-> SIM
    end

    SETTLE --> COALESCE
    COALESCE --> S1
    WORKER -->|"async · outcome discarded"| COALESCE

    subgraph OUTCOME["Tier 4 · Terminal Outcomes"]
        direction TB
        OK["200 OK · State = 2 Settled · SagaId and TraceId returned"]
        CONFLICT["409 Conflict · State = 3 Compensated · failureReason returned"]
        BUSY["409 Conflict · State = 1 Reserved · settlement already in progress"]
        UNAVAILABLE["503 Service Unavailable · State = 3 Compensated · IsTransient = true"]
    end

    S1A --> OK
    S1B --> BUSY
    S1D --> CONFLICT
    S2 -->|"violation · CompensateReservationAsync restores payer balance"| CONFLICT
    S3 -->|"ACH rejected · CompensateReservationAsync restores payer balance"| CONFLICT
    S3 -->|"circuit open · CompensateReservationAsync restores payer balance"| UNAVAILABLE
    S3 -->|"ACH accepted · MarkSettledAsync"| OK

    classDef client fill:#e8f0fe,stroke:#1a73e8,color:#0b1b33
    classDef ingress fill:#e6f4ea,stroke:#1a7f37,color:#0b2a14
    classDef saga fill:#fff4e5,stroke:#b45309,color:#3b1d02
    classDef ok fill:#dafbe1,stroke:#1a7f37,color:#0b2a14
    classDef err fill:#ffebe9,stroke:#cf222e,color:#4b0f14
    classDef ref fill:#f6f8fa,stroke:#8c959f,color:#1f2328

    class UI,KEY client
    class RATE,SETTLE,BATCH,ING,CHAN,WORKER,ACC,POISON ingress
    class COALESCE,S1,S1A,S1B,S1C,S1D,S2,S3,OBX saga
    class OK ok
    class CONFLICT,BUSY,UNAVAILABLE err
    class DDL,SIM ref
```

> Diagram reflects the runnable template: in-memory ledger and outbox, `SimulatedClearinghouseGateway` as the default ACH path (the HTTP gateway is used only when `Clearinghouse:BaseUrl` is configured), a leased/fenced outbox relay, and poison-frame quarantine. `sql/001_init_ledger_and_outbox.sql` is reference DDL only.

* **Non-Blocking Batch Ingestion (`ClaimStreamIngestor.cs`):** Streams raw NDJSON claim batches through `System.IO.Pipelines` (default `64 KB` / `32 KB` watermarks) into a bounded `Channel<T>` (`10,000`, `FullMode.Wait`). `Utf8JsonReader` parses directly over the `ReadOnlySequence<byte>`: GUIDs and decimals never materialize as strings, while the provider NPI is materialized once per frame. Malformed frames are quarantined and counted (`rejected`) instead of failing the batch, and a final record without a trailing newline is still flushed.
* **Saga Orchestration & Transactional Outbox (`ClaimPaymentSagaOrchestrator.cs` & `001_init_ledger_and_outbox.sql`):**
  * Avoids cross-service 2PC locks by committing a **semantic lock** (`AvailableBalance` $\rightarrow$ `ReservedBalance`) and writing the `ClaimFundsReserved.v1` event to `dbo.OutboxMessages` inside a single local ACID transaction.
  * Uses client-generated `ClaimId` idempotency keys for safe network retries.
  * Automatically executes `CompensateReservationAsync` to restore payer liquidity if compliance guardrails or external ACH clearinghouse settlement fail.
* **Deterministic AI & Policy Guardrails (`PaymentComplianceGuardrail.cs`):** Enforces strict financial ceilings (`$250,000` automated limit) and 10-digit NPI validation after reservation, so a violation triggers compensation rather than an early reject.
* **Transactional Outbox Relay (`src/Payments.Api/Outbox/`):** Every state transition writes `ClaimFundsReserved.v1`, `ClaimSettled.v1` or `ClaimCompensated.v1` to an in-memory outbox. `OutboxRelayWorker` claims a batch under a 30-second lease and completes it with a fencing token, so a worker that stalls past its lease cannot overwrite a row another replica reclaimed. `GET /api/demo/outbox` exposes the rows in Development.
* **Read Model & Real Tracing (`Program.cs`, `ActivityListenerHostedService.cs`):** `GET /api/payers/{id}/balance` and `GET /api/sagas/{id}` expose ledger state. An `ActivityListener` makes the `ActivitySource`s real, so the returned `traceId` is a server-generated W3C id rather than the client's echoed value.
* **Status-Driven Reconciliation (`SagaReconciliationWorker.cs`, `ClaimPaymentSagaOrchestrator.cs`):** A periodic worker scans stale `Reserved` sagas and queries clearinghouse settlement status. Confirmed `Settled` converges the saga to settled locally (no second ACH call) and emits the outbox event; confirmed `Failed/NotFound` compensates and emits the outbox event; `Pending/Unknown` or lookup errors are a conservative no-op (never age-only compensation). Development demo endpoints (`/api/demo/simulate-stuck-reservation`, `/api/demo/reconciliation/run`) make the flow deterministic.
* **Frontend Idempotency (`claim-settlement.component.ts`):** Uses RxJS `exhaustMap` and Angular Signals to drop duplicate clicks while a Saga is in flight, rotating a client-side UUID `claimId` upon settlement.
* **Anti-Thundering-Herd Resilience (`Program.cs`, `AchResiliencePipeline.cs`, `ClaimPaymentSagaOrchestrator.cs`):** A `PaymentIngressPolicy` token bucket, partitioned per client, (`QueueLimit = 0`) sheds overload with `429 Too Many Requests`, a `problem+json` body and a cryptographically jittered `Retry-After` (1–5 s); the ACH client is wrapped in `AchClearinghouseGuard` (decorrelated-jitter exponential retries, `FailureRatio = 0.5` circuit breaker, 2 s per-attempt timeout); and concurrent retries for one `ClaimId` are coalesced single-flight, so 50 duplicate posts produce exactly one clearinghouse call.
* **Supply-Chain & Blast-Radius Gates (`Directory.Build.props`, `Directory.Packages.props`, `sql/001_init_ledger_and_outbox.sql`, `frontend/src/index.html`):** Central package management with committed `packages.lock.json` files and `--locked-mode` restores; `latest-recommended` analyzers plus pinned private `SecurityCodeScan` / `SonarAnalyzer` with warnings-as-errors; least-privilege SQL RBAC (`GRANT EXECUTE` only, `DENY` direct table access); and a strict CSP meta tag that blocks third-party scripts and unauthorized data exfiltration.

> **Reference Template Boundary:** `Payments.Api` is framework-first rather than dependency-free: the single runtime NuGet dependency is `Microsoft.Extensions.Http.Resilience` (ACH egress), while the ledger, outbox and clearinghouse simulator remain in-process so the runnable API needs no database or external service. Reference T-SQL DDL (`sql/001_init_ledger_and_outbox.sql`) is provided for production wiring. See [Section 4 of `docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md#4-template-scope-vs-production-hardening-roadmap) and [`docs/ROADMAP.md`](docs/ROADMAP.md) for the remaining hardening roadmap (SQL-backed outbox relay with `UPDLOCK/READPAST` leasing, durable poison-frame store, and `Testcontainers.MsSql` / OpenTelemetry OTLP integration).

### Why Saga + Transactional Outbox Over Two-Phase Commit (2PC)?

2PC holds distributed locks across every participant until the slowest one votes, so a single stalled ACH or ledger call freezes payer balances service-wide. This template keeps all locking local and makes the event publication atomic with the state change. See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the sequence diagrams and `System.IO.Pipelines` backpressure internals.

| Concern | Two-Phase Commit (2PC / MSDTC) | Saga Orchestration + Outbox (This Template) |
| --- | --- | --- |
| **Locking & Contention** | Enlists every resource manager; locks are held network-wide until the coordinator commits or aborts, so one slow participant blocks unrelated claims. | Single local T-SQL transaction applying the semantic lock `AvailableBalance` → `ReservedBalance`; no lock survives the commit. |
| **Event Atomicity** | No guarantee that the commit and the downstream event publish both succeed; a crash between them silently loses the event. | `ClaimFundsReserved.v1` is written to the outbox in the **same** local commit as the balance mutation. The runnable demo uses `InMemoryOutboxStore`; `sql/001_init_ledger_and_outbox.sql` shows the equivalent single-transaction `dbo.OutboxMessages` write. |
| **Failure & Rollback** | Abort requires every participant to be reachable and to honor the prepared vote; heuristic outcomes leave balances stranded. | `CompensateReservationAsync` restores reserved funds on any post-reservation failure and returns `409 Conflict` with liquidity fully restored (or `503 Service Unavailable` when the ACH circuit is open). A status-driven reconciliation worker also converges stale `Reserved` sagas using confirmed clearinghouse status (never age-only compensation). |
| **Retry Safety** | Retry semantics are coordinator-defined; duplicate commits after a timeout are a real double-charge risk. | Client-generated `ClaimId` idempotency keys make replays safe, single-flight coalescing collapses concurrent duplicates, and the Angular `exhaustMap` guard suppresses duplicate in-flight clicks. |

> **Why not decouple ACH behind an acceptance queue?** The outbox makes event publication atomic with
> the balance change; it does not queue the disbursement itself. Settlement stays on the request path
> so the reservation lives only as long as the attempt: success → `Settled`, guardrail/ACH failure →
> `Compensated` + `409`, open circuit → `Compensated` + `503` with `isTransient`. An asynchronous
> acceptance queue would convert an ACH outage into a growing backlog of still-reserved balances;
> this template chooses immediate consistency and bounded liquidity exposure over eventual
> acceptance. For the crash/cancel timeout window, a background reconciliation worker queries
> clearinghouse status and applies only confirmed outcomes (or makes no change on unknown/pending);
> see [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md#why-ach-settlement-stays-synchronous).

### Event Semantics & Boundary Contracts

Replacing synchronous 2PC calls with a Transactional Outbox eliminates **temporal coupling**, but downstream consumers remain bound by **semantic and behavioral contracts**:

* **Workflow Ordering (`Reserved` $\neq$ `Compliant`):** In `ClaimPaymentSagaOrchestrator`, the reservation step (the reference `usp_ReserveClaimFundsWithOutbox` proc, or `InMemoryPaymentLedgerStore` at runtime) records the `ClaimFundsReserved.v1` outbox event *before* `PaymentComplianceGuardrail` and the ACH gateway execute. Downstream consumers subscribing to `ClaimFundsReserved.v1` must treat it strictly as a **provisional liquidity lock**, not an authorized disbursement.
* **Compensation & Rejection Semantics (`state: 3`):** Any post-reservation failure (guardrail violation or ACH rejection) triggers `CompensateReservationAsync` and returns `409 Conflict` with `state: 3` (`Compensated`). A tripped ACH circuit breaker also compensates, but returns `503 Service Unavailable` with `isTransient: true` so clients back off instead of treating it as a business rejection. Immediate pre-lock rejections (such as insufficient payer liquidity) also return `409 Conflict` with `state: 3` and a zeroed `SagaId` so HTTP clients have a uniform error contract. Error bodies are RFC 7807 `application/problem+json` documents that keep `state`, `failureReason`, `isTransient` and `sagaId` at the top level and also embed the full record under `saga`.
* **Idempotency Replay Scope:** `ClaimId` idempotency prevents double-reserving `AvailableBalance` in the ledger, while leaving the client key intact on `409 Conflict` for safe operator retries.

---

## Proof of Idempotency & Double-Click Guard

![Split-screen view of ClaimSettlementComponent and Chrome DevTools Network tab](docs/images/saga-idempotency-demo.png)

![Split-screen view of ClaimSettlementComponent 409 compensation and Chrome DevTools Network tab](docs/images/saga-compensation-409-demo.png)

**What you’re seeing (quick terms):** the **idempotency key** (`claimId`) is the client-generated ID sent with the request so retries are safe (rotated after a successful **200 OK**, preserved on **409 Conflict** so the same attempt can be retried). The **Saga ID** identifies the orchestrated settlement workflow instance for that claim (returned by the API and shown in the UI/banner when present). The **Trace ID** is the W3C trace identifier used to correlate logs/spans for the request (shown as **Trace** in the UI); it is different from both the idempotency key and the Saga ID.

The left side shows the settled Angular `ClaimSettlementComponent`: the success banner with the returned **SagaId** and **Trace**, plus the **Idempotency Key** badge displaying the rotated key (first 8 characters of the new `claimId`). The right side shows Chrome DevTools **Network (Fetch/XHR)** during rapid clicking — exactly **one** `POST /api/claims/settle` request is issued, because RxJS `exhaustMap` drops every click that arrives while the settlement is in flight. A second request only appears after the key rotates on `200 OK`; a `409 Conflict` leaves the key untouched so retries stay idempotent.

The `409 Conflict` view demonstrates automatic **semantic-lock compensation**. When the clearinghouse rejects the ACH settlement (or a compliance guardrail fails), the orchestrator invokes `CompensateReservationAsync`, restoring the reserved amount to `AvailableBalance` and rendering the **semantic-lock compensation banner** with **Saga Compensated (409)** and the compensation reason. Unlike the `200 OK` settlement above — which rotates the **Idempotency Key** (`claimId`) so the next claim gets a fresh key — a compensated response keeps the **Idempotency Key** (`claimId`) **unchanged**. Every sequential operator retry therefore reuses the same idempotency key, so the server can recognize the retry, re-attempt reservation cleanly, and avoid double-paying or double-reserving funds.

In the screenshots, **Chrome DevTools → Network (Fetch/XHR)** shows a single `POST /api/claims/settle` even during rapid clicks because the UI uses `exhaustMap` to drop requests while one is in flight. On **`200 OK`** the client rotates the idempotency key (`claimId`) before the next action, so any follow-up click is sent as a new `ClaimId` (a new request) rather than a duplicate of the settled one. On **`409 Conflict`** (compensation), the key is **preserved**, so retries reuse the same `ClaimId` and remain idempotent; the Network tab reflects that retry behavior against the unchanged key.

---

## Proof of Browser Exfiltration Defense (Strict CSP)

![Chrome DevTools Console blocking unauthorized outbound fetch via Content Security Policy](docs/images/csp-exfiltration-block.png)

Even if an upstream dependency or third-party script is compromised, `frontend/src/index.html` enforces a strict **Content Security Policy (`connect-src 'self' ...`)** that blocks unauthorized outbound `fetch`/`XHR` calls at the browser boundary—preventing silent exfiltration of payment payloads or provider identifiers.

---

## Quick Start & Quality Gates

### Prerequisites
* [.NET 10 SDK](https://microsoft.com)
- **Node.js** `^20.19.0`, `^22.12.0`, or `>=24.0.0` (Angular 20 workspace; verified locally on Node 22.12.0)
* GitHub CLI (`gh`) and [OpenCode](https://opencode.ai) (optional, for AI-assisted feature scaffolding)

### Build & Run Quality Gates Locally
```bash
# 1. Restore from the committed lockfiles (fails if a dependency drifted)
dotnet restore HealthcarePayments.sln --locked-mode

# 2. Compile with analyzers + warnings treated as errors
dotnet build HealthcarePayments.sln --configuration Release --no-restore -warnaserror

# 3. Run concurrency, Saga compensation, Pipeline, resilience and coalescing tests
dotnet test HealthcarePayments.sln --configuration Release --no-build --verbosity normal

# 4. Run the Minimal API locally (Development seeds payer liquidity)
dotnet run --project src/Payments.Api/Payments.Api.csproj

# 5. Or run the scripted end-to-end demo: 200, 409, replay, poison frame, 429 burst
scripts/demo.sh
```

`scripts/demo.sh` starts the API if it is not already running, waits on `/health`, seeds the
ledger, and prints the outcome of each scenario. Read-model endpoints (`GET /api/payers/{id}/balance`
and `GET /api/sagas/{id}`) are always available; `POST /api/demo/seed` and `GET /api/demo/outbox`
are Development-only.

---

## Responsible AI Governance & Supply-Chain Defense

To meet enterprise banking standards for AI-assisted development (`OpenCode` / `Copilot`) and software supply-chain integrity, this repository enforces defense-in-depth at compile time, commit time, and runtime:

| Control Layer | Enforced In | Mechanism & Blast-Radius Defense |
| :--- | :--- | :--- |
| **Dual-Control ("Four-Eyes" Principle)** | `.github/CODEOWNERS` & `AGENTS.md` | Requires independent sign-off from the owner listed in `.github/CODEOWNERS` on high-blast-radius paths (`/sql/`, `/Guardrails/`, `/.github/workflows/`, `Directory.*.props`, `packages.lock.json`). Prevents an AI agent or single contributor from weakening the `$250k` settlement cap or 10-digit NPI invariant. |
| **Deterministic Lockfile Integrity** | `Directory.Packages.props` & `ci-cd.yml` | Central Package Management (`ManagePackageVersionsCentrally`) with transitive pinning and SHA-512 `packages.lock.json` verification (`dotnet restore --locked-mode` and `npm ci`). Any unapproved or tampered dependency fails CI immediately. |
| **Compile-Time Security & Bug Gates** | `Directory.Build.props` & `ci-cd.yml` | Enforces `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>` (`-warnaserror`), `latest-recommended` .NET analyzers, `SonarAnalyzer.CSharp`, and `SecurityCodeScan.VS2019` (`PrivateAssets="all"`). AI-generated code cannot pass `dotnet build` with lingering warnings or weak-crypto/injection findings (`SCS0005`, etc.). |
| **Minimal Runtime Footprint & CSP** | `Payments.Api.csproj` & `frontend/src/index.html` | Ships only a single runtime NuGet dependency (`Microsoft.Extensions.Http.Resilience`) and enforces a strict browser Content Security Policy (`connect-src 'self'`) to block compromised frontend packages from exfiltrating payment payloads. |

---

## CycloneDX SBOM & Supply-Chain Visibility

CycloneDX SBOM generation is part of the automated CI/CD security gates (`.github/workflows/sbom.yml`, the **Supply Chain Audit** workflow), working alongside deterministic lockfiles, static analysis, and runtime defenses to secure the software supply chain.

### How it fits into this repo's security stack

- **Automated CI/CD gate:** The Supply Chain Audit workflow runs on pushes and pull requests to `main` (alongside `ci-cd.yml`, CodeQL, and Dependency Review). It generates CycloneDX SBOMs for the Angular frontend and the .NET solution, then uploads them with the NuGet dependency inventory as a build artifact for every verified build. The .NET dependency graph becomes machine-ingestible in standard CycloneDX format for SBOM scanners/VEX workflows, not just a `dotnet list` JSON inventory.
- **Backed by deterministic lockfiles:** Before SBOMs are generated, the pipeline enforces strict lockfile integrity using `dotnet restore --locked-mode` (against committed SHA-512 `packages.lock.json` files) and `npm ci`. This guarantees the SBOMs reflect pinned, untampered NuGet and npm dependencies.
- **Minimal dependency surface:** The backend (`Payments.Api`) is designed with a minimal runtime footprint—shipping with only a single runtime NuGet dependency (`Microsoft.Extensions.Http.Resilience`)—so the resulting dependency set stays small and easy to audit.
- **Compile-time & browser defense-in-depth:** Beyond dependency tracking, the repo pairs SBOM generation with compile-time security analyzers (`SecurityCodeScan.VS2019` and `SonarAnalyzer.CSharp` with `-warnaserror`), dual-control `CODEOWNERS` rules on package and workflow files, and a strict frontend Content Security Policy (`connect-src 'self'`) to block data exfiltration if an upstream package is ever compromised.

### How an SBOM improves security

- **Faster vulnerability response:** When a major zero-day flaw is announced (such as Log4j), you can instantly search your SBOMs to see which applications use the affected package and version, cutting incident triage from days to seconds.
- **Uncovering hidden "transitive" risks:** Modern apps pull in hundreds of indirect dependencies (libraries used by the libraries you chose). An SBOM exposes these buried components so vulnerabilities don't hide out of sight.
- **Continuous automated monitoring:** Security scanners can ingest an SBOM and alert you the moment a newly discovered vulnerability affects an existing build—even if nobody has touched the code in months.
- **Spotting compromised or unmaintained code:** By tracking exact versions, suppliers, and cryptographic hashes, an SBOM helps detect tampered packages (supply-chain attacks) and flags abandoned open-source libraries that no longer receive security patches.
- **Cutting through false positives (with VEX):** Paired with Vulnerability Exploitability eXchange (VEX) data, teams can document whether a vulnerable library is actually reachable or exploitable in their specific setup, focusing engineering time on real threats.
- **Pre-deployment guardrails:** Organizations can enforce automated policies in CI/CD pipelines to block software from shipping if its SBOM contains known critical vulnerabilities, banned components, or risky licenses.

### What it doesn't do

An SBOM is a diagnostic tool, not a shield. It won't block an attack on its own or find custom bugs in the code you wrote yourself—it only works when paired with active monitoring, patching workflows, and code security testing.

---

## Using This Repository as a Team Template

Engineers can scaffold a new compliant microservice inheriting `AGENTS.md`, `CODEOWNERS`, OpenTelemetry `ActivitySource` tracing, and CI quality gates from Day 1. Replace `<template-owner>` with the account that published the template, then follow [the template setup checklist](docs/TEMPLATE_SETUP.md):

```bash
gh repo create <org>/<new-service-name> \
  --template <template-owner>/healthcare-payments-saga-ops \
  --private \
  --clone
```

### Run the Angular Frontend with the Local Mock API

`frontend/` is a permanent, standalone Angular 20 workspace checked into this repository:

| Path | Purpose |
| --- | --- |
| `frontend/package.json` | Angular 20 dependencies plus `start`/`start:api` (real API), `mock`, `start:mock`, and `start:mock:409` scripts (`concurrently`). |
| `frontend/proxy.conf.json` | Forwards `/api` to `http://localhost:5065` (`Payments.Api`). |
| `frontend/proxy.mock.conf.json` | Forwards `/api` to `http://localhost:3000` (offline mock). |
| `frontend/mock-api.mjs` | Cross-platform Node mock server (built-in `node:http` / `node:crypto`, 600 ms latency). |
| `frontend/src/main.ts` | Bootstraps `ClaimSettlementComponent` with `provideHttpClient()`. |
| `frontend/src/index.html` | Mounts `<app-claim-settlement></app-claim-settlement>`. |

Start the mock API and the Angular dev server together:

```bash
cd frontend
npm install

# Preferred: run against the real Payments.Api (start it on :5065 first)
npm start

# Offline fallback: 200 OK mock on :3000
npm run start:mock

# Offline fallback: 409 Conflict mock on :3000
npm run start:mock:409
```

Open the dev-server URL. The panel lets you pick a payer, edit the amount and NPI, toggle a
simulated ACH rejection, and watch the live payer balance, the saga state timeline, and the
request log. Use **Chrome DevTools → Network (`Fetch/XHR`)** and rapidly click **Settle provider
claim**: `exhaustMap` keeps exactly one request in flight and the idempotency key rotates only
after `200 OK`. **Duplicate ×50** posts one `ClaimId` fifty times (one saga, one clearinghouse
call) and **Burst 150** exercises the `429` path with a jittered `Retry-After`.

The mock returns `200 OK` (`state: 2`) by default. To exercise the compensation UI, run `npm run start:mock:409` to launch both the `409 Conflict` mock server and Angular together. For the mock server alone, start it with `--409` or send the `X-Mock-Status: 409` header:

```bash
npm run mock -- --409    # every settlement returns 409 Conflict (state: 3 + failureReason)
```

Verify the workspace without starting a server:

```bash
cd frontend
npx ng build
```

#### Why keep a permanent mock workspace instead of the `/tmp` throwaway harness?

* **Zero-Friction Onboarding:** Anyone cloning the repo can run `npm run start:mock` in `frontend/` and immediately test `ClaimSettlementComponent` in the browser instead of manually running `ng new` and `cat << 'INNER'` shell scripts in `/tmp`.
* **Built-In `409 Conflict` & Failure Simulation:** In the real .NET API (`Program.cs`), Development seeds payer liquidity via `DemoDataSeeder`, so the happy path works out of the box; `SimulatedClearinghouseGateway` still rejects NPIs starting with `999` to force compensation. The permanent `mock-api.mjs` lets you toggle between `200 OK` (idempotency key rotation) and `409 Conflict` (semantic-lock compensation with key preservation) without running the API at all.
* **Real Chrome DevTools Network & Latency Inspection:** Unlike in-memory Angular mocks, `mock-api.mjs` + `proxy.conf.json` routes real HTTP `POST /api/claims/settle` traffic over `localhost` with configurable latency (600ms), proving RxJS `exhaustMap` drops duplicate clicks in the `Fetch/XHR` tab.
* **Faster CI & AOT Typechecking:** Now that `frontend/` is a real Angular workspace in the repo, GitHub Actions `ci-cd.yml` can run `npm ci && npx ng build` inside `frontend/` instead of scaffolding a brand-new Angular project in `/tmp/ci-angular` on every push.
