# Contributing

## Prerequisites

- .NET SDK `10.0.100` (pinned by `global.json`; `rollForward: latestFeature`)
- Node.js 20.19+, 22.12+, or 24+
- No database, broker, or container runtime is required.

## Build and test

```bash
dotnet restore HealthcarePayments.sln --locked-mode
dotnet build   HealthcarePayments.sln --configuration Release --no-restore -warnaserror
dotnet test    HealthcarePayments.sln --configuration Release --no-build
```

```bash
cd frontend
npm ci
npx ng build
```

Run the whole demo (success, compensation, replay, poison quarantine, load shedding):

```bash
scripts/demo.sh
```

## Change rules

1. **Warnings are errors.** Do not widen `NoWarn` to silence a new analyzer finding without an
   inline justification comment. Analyzer versions are pinned in `Directory.Packages.props`.
   Logging uses `[LoggerMessage]` source-generated methods; CA1873 is enforced so expensive
   arguments are not evaluated when logging is disabled.
2. **Package versions are central.** Never put `Version="..."` on a `PackageReference`. After any
   dependency change, run `dotnet restore` and commit both `packages.lock.json` files; CI restores
   with `--locked-mode` and fails on drift.
3. **Preserve the invariants.** Reservation before guardrails, compensation on every
   post-reservation failure, single-flight coalescing per `ClaimId`, `503` for an open circuit,
   `409` for a business rejection. The tests in `tests/Payments.Tests` encode these.
4. **Keep the demo runnable.** The API must start with no external dependency and serve the happy
   path after `DemoDataSeeder` runs.
5. **Do not relax the CSP** to add a new origin without a specific `connect-src` entry.

## Review

`.github/CODEOWNERS` requires an independent review for `AGENTS.md`, `src/Payments.Api/Guardrails/`,
`.github/workflows/`, `sql/`, `Directory.Build.props`, `Directory.Packages.props` and every
`packages.lock.json`. Expect latency on those paths.

## Pull requests

- One logical change per commit; keep documentation truthful about what is implemented.
- Include the commands you ran and their outcome in the PR description.
- If you change behaviour described in `README.md` or `docs/`, update the docs in the same PR.
