# Interview Demo Readiness Plan

Branch: `feat/tier_improvements`

Goal: make the repository demoable end-to-end from a clean clone against the **real** API, make the
implementation match what the documentation claims, and close the highest-value reliability and
governance gaps an interviewer is likely to probe.

Each tier is independently reviewable. The demo path is Tier 0; everything after it is depth.

---

## Tier 0 — Demo blockers (must land)

| # | Change | Files |
| :-- | :--- | :--- |
| 0.1 | Seed the development ledger so `POST /api/claims/settle` succeeds on a fresh run | `src/Payments.Api/Hosting/DemoDataSeeder.cs` (new), `src/Payments.Api/Program.cs`, `src/Payments.Api/appsettings.Development.json` |
| 0.2 | Add `/health` and `/health/ready` probes for scripted startup | `src/Payments.Api/Program.cs` |
| 0.3 | Add a one-command demo runner that exercises 200 / 409 / 429 / 503 | `scripts/demo.sh` (new) |
| 0.4 | Point the Angular dev server at `Payments.Api` (mock stays as an offline fallback) | `frontend/proxy.conf.json`, `frontend/proxy.mock.conf.json` (new), `frontend/package.json`, `README.md` |
| 0.5 | Quarantine malformed NDJSON frames instead of failing the whole batch with 500 | `src/Payments.Api/Pipelines/ClaimStreamIngestor.cs`, `src/Payments.Api/Program.cs` |
| 0.6 | Flush a trailing NDJSON record that has no newline terminator | `src/Payments.Api/Pipelines/ClaimStreamIngestor.cs` |
| 0.7 | Cover the ingestor error paths with tests | `tests/Payments.Tests/ClaimStreamIngestorTests.cs` (new) |

## Tier 1 — Documentation truth pass

| # | Change | Files |
| :-- | :--- | :--- |
| 1.1 | Remove or correct claims the code did not implement (poison quarantine, hybrid `SequenceReader`, zero-allocation, "BCL-only") | `README.md`, `docs/ARCHITECTURE.md`, `docs/ROADMAP.md` |
| 1.2 | Correct stale repository facts (commit count, test count) | `AGENTS.md` |
| 1.3 | Describe the new demo, outbox, read-model and telemetry surface | `README.md`, `docs/ARCHITECTURE.md`, `docs/ROADMAP.md` |

## Tier 2 — Depth that survives probing

| # | Change | Files |
| :-- | :--- | :--- |
| 2.1 | Real tracing: register an `ActivityListener`, emit spans, derive `TraceId` from `Activity.Current` instead of echoing the client value | `src/Payments.Api/Hosting/ActivityListenerHostedService.cs` (new), `src/Payments.Api/Sagas/ClaimPaymentSagaOrchestrator.cs`, `src/Payments.Api/Pipelines/ClaimStreamIngestor.cs`, `src/Payments.Api/Program.cs` |
| 2.2 | Leased, fenced in-memory transactional outbox + relay worker | `src/Payments.Api/Outbox/IOutboxStore.cs`, `InMemoryOutboxStore.cs`, `OutboxRelayWorker.cs` (new), `src/Payments.Api/Sagas/ClaimPaymentSagaOrchestrator.cs`, `src/Payments.Api/Program.cs` |
| 2.3 | Outbox exactly-once / zombie-writer tests | `tests/Payments.Tests/OutboxRelayTests.cs` (new) |
| 2.4 | Read model: `GET /api/payers/{id}/balance` and `GET /api/sagas/{id}` | `src/Payments.Api/Sagas/ClaimPaymentSagaOrchestrator.cs`, `src/Payments.Api/Program.cs` |
| 2.5 | Read-model tests | `tests/Payments.Tests/SagaReadModelTests.cs` (new) |
| 2.6 | RFC 7807 `ProblemDetails` for 409 / 429 / 503 with `Retry-After` | `src/Payments.Api/Program.cs` |
| 2.7 | Per-client rate-limit partitioning and a request timeout budget | `src/Payments.Api/Program.cs`, `tests/Payments.Tests/ResilienceAndThunderingHerdTests.cs` |

## Tier 3 — Frontend demo surface

| # | Change | Files |
| :-- | :--- | :--- |
| 3.1 | Typed API client | `frontend/src/app/claim-api.service.ts` (new) |
| 3.2 | Control panel: payer, amount, NPI, ACH-reject toggle, live balance, request log | `frontend/src/app/claim-settlement.component.ts`, `frontend/src/app/ledger-panel.component.ts` (new) |
| 3.3 | Saga state timeline (Reserved → Guardrail → ACH → Settled / Compensated) | `frontend/src/app/saga-timeline.component.ts` (new) |
| 3.4 | Burst and duplicate-×50 simulations that demonstrate 429 shedding and single-flight coalescing | `frontend/src/app/claim-settlement.component.ts` |
| 3.5 | Mock API parity for the new read endpoints | `frontend/mock-api.mjs` |
| 3.6 | Global styling | `frontend/src/styles.css` |

## Tier 4 — Repository hygiene

| # | Change | Files |
| :-- | :--- | :--- |
| 4.1 | Pin the SDK | `global.json` (new) |
| 4.2 | Style baseline + `dotnet format --verify-no-changes` gate | `.editorconfig` (new), `.github/workflows/ci-cd.yml` |
| 4.3 | Coverage gate | `.github/workflows/ci-cd.yml` |
| 4.4 | CodeQL, dependency review and SBOM workflows | `.github/workflows/codeql.yml`, `.github/workflows/dependency-review.yml`, `.github/workflows/sbom.yml` (new) |
| 4.5 | Missing repository documents | `LICENSE`, `SECURITY.md`, `CONTRIBUTING.md` (new) |
| 4.6 | Stop the orphan scaffolder blueprint from looking like a broken workflow | `docs/provision-service-workflow.yml` → `docs/blueprints/provision-service-workflow.yml` |
| 4.7 | Keep local session transcripts out of git | `.gitignore` |
| 4.8 | Enforce CA1873 logging discipline with source-generated `LoggerMessage` methods | `.editorconfig`, `Directory.Build.props`, `src/Payments.Api/**/*.cs`, `AGENTS.md`, `CONTRIBUTING.md` |

---

## Demo script (10 minutes)

1. **Problem (30 s).** 2PC holds locks across the ACH boundary; one stalled participant freezes payer balances.
2. **Happy path (2 min).** Settle a claim, show the balance move and the emitted `TraceId`.
3. **Compensation (2 min).** Settle an NPI beginning with `999`; show `409` plus the exact balance restoration. Replay the same `ClaimId`; show the cached record and no second clearinghouse call.
4. **Thundering herd (2 min).** Fire 50 duplicate claims → one clearinghouse call. Fire 150 requests → `429` with jittered `Retry-After`.
5. **Circuit breaker (2 min).** Point the gateway at a failing endpoint → `503` with `isTransient: true` and funds already compensated.
6. **Gates (1 min).** CI, CODEOWNERS, analyzers, lockfiles, and the next steps.

## Verification

```bash
dotnet restore HealthcarePayments.sln --locked-mode
dotnet build   HealthcarePayments.sln --configuration Release --no-restore -warnaserror
dotnet format  HealthcarePayments.sln --verify-no-changes --no-restore
dotnet test    HealthcarePayments.sln --configuration Release --no-build
dotnet test    HealthcarePayments.sln --configuration Release --no-build \
  --collect:"XPlat Code Coverage" --settings coverlet.runsettings \
  --results-directory TestResults
cd frontend && npm ci && npx ng build
scripts/demo.sh
```

## Rollback

The tiers land as three reviewable commits: runnable backend/demo plus documentation,
Angular demo surface, and repository governance/CI. `git revert <sha>` rolls back one
group, or `git switch main` abandons the branch entirely.

## Status

- [x] Tier 0
- [x] Tier 1
- [x] Tier 2
- [x] Tier 3
- [x] Tier 4
