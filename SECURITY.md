# Security Policy

## Supported versions

This repository is a reference implementation, not a deployed service. Security fixes land on
`main`; there are no maintained release branches.

## Reporting a vulnerability

Do **not** open a public issue for a suspected vulnerability. Open a private
security advisory in **this repository** (Settings → Security → Security advisories → New advisory),
or contact the owner listed in `.github/CODEOWNERS`. Include:

- the affected endpoint, file, or workflow;
- reproduction steps (a `curl` command is ideal);
- the impact you believe it has.

You should receive an acknowledgement within five business days.

## Scope

In scope:

- `src/Payments.Api/**` — saga orchestration, guardrails, ingestion, outbox, rate limiting;
- `frontend/**` — Angular client, CSP, proxy configuration;
- `sql/**` — reference DDL and RBAC;
- `.github/workflows/**` and supply-chain configuration.

## Known demo boundaries (not vulnerabilities)

The runnable template is deliberately self-contained. The following are documented limitations
rather than reportable issues:

- **No authentication.** `/api/claims/*`, `/api/payers/*`, `/api/sagas/*` and the
  `/api/demo/*` helpers are unauthenticated. Production requires OIDC/JWT plus tenant scoping.
- **In-memory ledger and outbox.** State is lost on restart. `sql/001_init_ledger_and_outbox.sql`
  is reference DDL and is never executed at runtime.
- **Development seeding.** `DemoDataSeeder` seeds payer liquidity only when
  `ASPNETCORE_ENVIRONMENT=Development` and `Demo:SeedLedger` is not set to `false`.
- **Simulated clearinghouse.** `SimulatedClearinghouseGateway` rejects NPIs beginning with `999`;
  no real ACH network is contacted.
- **Client-supplied amounts.** The guardrail caps automated settlement at `$250,000`; it does not
  verify that the payer actually owes the amount.

## Security controls this repository does enforce

- Warnings-as-errors builds with `latest-recommended` analyzers, `SecurityCodeScan` and
  `SonarAnalyzer.CSharp`.
- Central package management with committed lockfiles restored via `--locked-mode`.
- A strict browser CSP (`script-src 'self'`, `connect-src 'self'`) in `frontend/src/index.html`.
- Least-privilege SQL RBAC (`GRANT EXECUTE` only, `DENY` direct table access).
- Jittered, partitioned edge rate limiting with `QueueLimit = 0`.
- A layered frontend audit gate: shipped dependencies fail `npm audit --omit=dev --audit-level=high`,
  while the full tree (including build tooling) fails on critical advisories. One high `tar`
  (`< 8.0.2`) finding is accepted because it is reachable only through `@angular/cli` → `pacote`,
  which pins `tar` `^7` and depends on the stream API that `tar` 8 removed; forcing 8.x breaks
  Angular CLI package operations. This is tracked in `docs/ROADMAP.md`.
