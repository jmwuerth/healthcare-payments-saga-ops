// Claim settlement control panel: idempotent submit, saga timeline, live ledger, herd simulations.
import { Component, DestroyRef, inject, signal } from '@angular/core';
import { HttpErrorResponse } from '@angular/common/http';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { EMPTY, Subject, catchError, exhaustMap, finalize, firstValueFrom, tap } from 'rxjs';
import { ClaimApiService, ProblemDetailsDto, SagaResultDto, SettleCommand } from './claim-api.service';
import { LedgerPanelComponent, LogEntry } from './ledger-panel.component';
import { SagaTimelineComponent } from './saga-timeline.component';

const PAYERS = [
  { id: '11111111-1111-1111-1111-111111111111', label: 'Payer A · seeded' },
  { id: '22222222-2222-2222-2222-222222222222', label: 'Payer B · seeded' }
] as const;

@Component({
  selector: 'app-claim-settlement',
  standalone: true,
  imports: [LedgerPanelComponent, SagaTimelineComponent],
  template: `
    <main class="layout">
      <section class="card">
        <header class="card-head">
          <h1>Healthcare Provider Claim Settlement</h1>
          <p class="subtitle">Saga orchestration · semantic lock · deterministic compensation</p>
        </header>

        <p class="idempotency">
          Idempotency key <code>{{ claimId().slice(0, 8) }}</code>
          <span class="hint">rotated only on 200 OK</span>
        </p>

        <div class="fields">
          <label>
            Payer
            <select [value]="payerId()" (change)="onPayerChange($event)">
              @for (payer of payers; track payer.id) {
                <option [value]="payer.id">{{ payer.label }}</option>
              }
            </select>
          </label>

          <label>
            Amount (USD)
            <input type="number" min="0.01" step="0.01" [value]="amount()" (input)="onAmountInput($event)" />
          </label>

          <label>
            Provider NPI
            <input type="text" inputmode="numeric" maxlength="10" [value]="npi()" (input)="onNpiInput($event)" />
          </label>
        </div>

        <label class="toggle">
          <input type="checkbox" [checked]="rejectAch()" (change)="toggleReject()" />
          Simulate ACH rejection (NPI 999…)
        </label>

        <button class="primary" (click)="submitClicks$.next()" [disabled]="submitting()">
          {{ submitting() ? 'Executing saga…' : 'Settle provider claim' }}
        </button>

        @if (statusBanner()) {
          <p class="status" [attr.data-tone]="statusTone()">{{ statusBanner() }}</p>
        }

        <div class="sims">
          <button class="ghost" (click)="runDuplicates()" [disabled]="simRunning()">
            Duplicate ×50 (same key)
          </button>
          <button class="ghost" (click)="runBurst()" [disabled]="simRunning()">
            Burst 150 requests
          </button>
        </div>

        @if (simSummary()) {
          <p class="summary">{{ simSummary() }}</p>
        }
      </section>

      <section class="side">
        <div class="card">
          <p class="eyebrow">Saga state machine</p>
          <app-saga-timeline [result]="lastResult()" [inFlight]="submitting()" />
        </div>
        <app-ledger-panel [balance]="balance()" [delta]="delta()" [entries]="entries()" />
      </section>
    </main>
  `,
  styles: [
    `
      .layout {
        display: grid;
        grid-template-columns: minmax(22rem, 30rem) minmax(24rem, 1fr);
        gap: 1rem;
        align-items: start;
        max-width: 72rem;
      }
      @media (max-width: 56rem) {
        .layout {
          grid-template-columns: 1fr;
        }
      }
      .card {
        border: 1px solid #d0d7de;
        border-radius: 8px;
        background: #ffffff;
        padding: 1.25rem;
      }
      .card-head h1 {
        margin: 0;
        font-size: 1.1rem;
        color: #1f2328;
      }
      .subtitle {
        margin: 0.25rem 0 0;
        font-size: 0.8rem;
        color: #57606a;
      }
      .idempotency {
        display: inline-flex;
        align-items: center;
        gap: 0.4rem;
        margin: 1rem 0;
        padding: 0.3rem 0.65rem;
        border: 1px solid #d0d7de;
        border-radius: 999px;
        background: #f6f8fa;
        font-size: 0.78rem;
        color: #57606a;
      }
      .idempotency code,
      .hint {
        font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
        font-size: 0.75rem;
        color: #1f2328;
      }
      .hint {
        color: #8c959f;
      }
      .fields {
        display: grid;
        grid-template-columns: 1fr 1fr;
        gap: 0.7rem;
      }
      .fields label {
        display: grid;
        gap: 0.25rem;
        font-size: 0.75rem;
        font-weight: 600;
        color: #57606a;
      }
      .fields label:first-child {
        grid-column: 1 / -1;
      }
      select,
      input[type='number'],
      input[type='text'] {
        padding: 0.45rem 0.55rem;
        border: 1px solid #d0d7de;
        border-radius: 6px;
        font-size: 0.85rem;
        color: #1f2328;
        background: #ffffff;
      }
      .toggle {
        display: flex;
        align-items: center;
        gap: 0.45rem;
        margin: 0.9rem 0;
        font-size: 0.8rem;
        color: #57606a;
      }
      .primary {
        width: 100%;
        padding: 0.65rem 1rem;
        border: 0;
        border-radius: 6px;
        background: #1f6feb;
        color: #ffffff;
        font-size: 0.9rem;
        font-weight: 600;
        cursor: pointer;
      }
      .primary:hover:not(:disabled) {
        background: #1a5fd0;
      }
      .primary:disabled,
      .ghost:disabled {
        background: #8c959f;
        cursor: progress;
      }
      .status {
        margin: 0.9rem 0 0;
        padding: 0.6rem 0.75rem;
        border: 1px solid;
        border-radius: 6px;
        font-size: 0.8rem;
        word-break: break-word;
      }
      .status[data-tone='success'] {
        border-color: #1a7f37;
        background: #dafbe1;
        color: #1a7f37;
      }
      .status[data-tone='error'] {
        border-color: #cf222e;
        background: #ffebe9;
        color: #cf222e;
      }
      .sims {
        display: grid;
        grid-template-columns: 1fr 1fr;
        gap: 0.5rem;
        margin-top: 1rem;
      }
      .ghost {
        padding: 0.5rem;
        border: 1px solid #d0d7de;
        border-radius: 6px;
        background: #f6f8fa;
        color: #1f2328;
        font-size: 0.78rem;
        font-weight: 600;
        cursor: pointer;
      }
      .summary {
        margin: 0.75rem 0 0;
        font-size: 0.78rem;
        color: #57606a;
      }
      .side {
        display: grid;
        gap: 1rem;
      }
      .eyebrow {
        margin: 0 0 0.75rem;
        font-size: 0.72rem;
        letter-spacing: 0.06em;
        text-transform: uppercase;
        color: #57606a;
      }
    `
  ]
})
export class ClaimSettlementComponent {
  readonly payers = PAYERS;
  readonly payerId = signal<string>(PAYERS[0].id);
  readonly amount = signal(12500);
  readonly npi = signal('1234567890');
  readonly rejectAch = signal(false);
  readonly claimId = signal(crypto.randomUUID());

  readonly submitting = signal(false);
  readonly simRunning = signal(false);
  readonly statusBanner = signal<string | null>(null);
  readonly statusTone = signal<'success' | 'error'>('success');
  readonly simSummary = signal<string | null>(null);

  readonly lastResult = signal<SagaResultDto | null>(null);
  readonly balance = signal<number | null>(null);
  readonly delta = signal<number | null>(null);
  readonly entries = signal<LogEntry[]>([]);

  readonly submitClicks$ = new Subject<void>();

  private readonly api = inject(ClaimApiService);
  private readonly destroyRef = inject(DestroyRef);
  private nextEntryId = 1;

  constructor() {
    this.submitClicks$
      .pipe(
        // exhaustMap drops duplicate clicks while a payment saga is in flight
        exhaustMap(() => {
          this.submitting.set(true);
          const command = this.buildCommand(this.claimId());
          return this.api.settle(command).pipe(
            tap((result) => this.onSettled(result)),
            catchError((error: HttpErrorResponse) => {
              this.onProblem(error, command);
              return EMPTY;
            }),
            finalize(() => this.submitting.set(false))
          );
        }),
        takeUntilDestroyed(this.destroyRef)
      )
      .subscribe();

    this.refreshBalance();
  }

  onPayerChange(event: Event): void {
    this.payerId.set((event.target as HTMLSelectElement).value);
    this.balance.set(null);
    this.delta.set(null);
    this.refreshBalance();
  }

  onAmountInput(event: Event): void {
    const value = Number((event.target as HTMLInputElement).value);
    if (Number.isFinite(value) && value > 0) this.amount.set(value);
  }

  onNpiInput(event: Event): void {
    this.npi.set((event.target as HTMLInputElement).value.replace(/\D/g, '').slice(0, 10));
  }

  toggleReject(): void {
    this.rejectAch.update((value) => !value);
  }

  async runDuplicates(): Promise<void> {
    if (this.simRunning()) return;
    this.simRunning.set(true);
    this.simSummary.set(null);

    const sharedClaimId = crypto.randomUUID();
    const results = await Promise.all(
      Array.from({ length: 50 }, () => this.executeSilently(this.buildCommand(sharedClaimId)))
    );

    const settled = results.filter((result) => result.status === 200).length;
    const sagaIds = new Set(
      results
        .map((result) => result.sagaId)
        .filter((id): id is string => !!id && id !== '00000000-0000-0000-0000-000000000000')
    );

    this.simSummary.set(
      `Duplicate ×50 → ${settled} × 200, ${sagaIds.size} distinct saga. One claim, one clearinghouse call.`
    );
    this.refreshBalance();
    this.simRunning.set(false);
  }

  async runBurst(): Promise<void> {
    if (this.simRunning()) return;
    this.simRunning.set(true);
    this.simSummary.set(null);

    const results = await Promise.all(
      Array.from({ length: 150 }, () => this.executeSilently(this.buildCommand(crypto.randomUUID(), 1)))
    );

    const counts = new Map<number, number>();
    for (const result of results) {
      counts.set(result.status, (counts.get(result.status) ?? 0) + 1);
    }

    const summary = [...counts.entries()]
      .sort((left, right) => left[0] - right[0])
      .map(([status, count]) => `${count} × ${status}`)
      .join(' · ');

    this.simSummary.set(`Burst 150 → ${summary}. 429s carry a jittered Retry-After (1–5 s).`);
    this.refreshBalance();
    this.simRunning.set(false);
  }

  private buildCommand(claimId: string, amount = this.amount()): SettleCommand {
    return {
      claimId,
      payerId: this.payerId(),
      providerNpi: this.rejectAch() ? '9990000000' : this.npi(),
      amount,
      traceId: crypto.randomUUID()
    };
  }

  private onSettled(result: SagaResultDto): void {
    this.lastResult.set(result);
    this.statusTone.set('success');
    this.statusBanner.set(
      `Settled · SagaId ${result.sagaId.slice(0, 8)} · trace ${result.traceId.slice(0, 8)}`
    );
    this.pushEntry(result.claimId, 2, 'Settled', result.traceId, `Saga ${result.sagaId} settled`);
    this.claimId.set(crypto.randomUUID());
    this.refreshBalance();
  }

  private onProblem(error: HttpErrorResponse, command: SettleCommand): void {
    const problem = (error.error ?? {}) as ProblemDetailsDto;
    const reason = problem.failureReason ?? problem.detail ?? problem.title ?? error.message;

    if (error.status === 429) {
      this.statusTone.set('error');
      this.statusBanner.set(
        `Throttled (429) · retry after ${problem.retryAfterSeconds ?? 1}s`
      );
      return;
    }

    const state = problem.state ?? 3;
    this.lastResult.set(
      problem.saga ?? {
        sagaId: problem.sagaId ?? '00000000-0000-0000-0000-000000000000',
        claimId: command.claimId,
        amount: command.amount,
        state,
        traceId: '',
        failureReason: reason,
        isTransient: problem.isTransient ?? false
      }
    );

    this.statusTone.set('error');
    this.statusBanner.set(
      error.status === 503
        ? `Clearinghouse unavailable (503) · ${reason}`
        : `Saga compensated (${error.status}) · ${reason}`
    );
    this.pushEntry(
      command.claimId,
      state,
      error.status === 503 ? 'Transient' : 'Compensated',
      problem.saga?.traceId ?? problem.traceId ?? '',
      reason
    );
    // The idempotency key is deliberately NOT rotated: a retry stays idempotent.
    this.refreshBalance();
  }

  private pushEntry(claimId: string, state: number, label: string, traceId: string, detail: string): void {
    const entry: LogEntry = {
      id: this.nextEntryId++,
      time: new Date().toLocaleTimeString('en-US', { hour12: false }),
      claimId,
      state,
      stateLabel: label,
      traceId: traceId || '—',
      detail
    };
    this.entries.update((list) => [entry, ...list].slice(0, 12));
  }

  private refreshBalance(): void {
    this.api.balance(this.payerId()).subscribe({
      next: (value) => {
        const previous = this.balance();
        this.balance.set(value.availableBalance);
        if (previous !== null) this.delta.set(value.availableBalance - previous);
      },
      error: () => this.balance.set(null)
    });
  }

  private async executeSilently(
    command: SettleCommand
  ): Promise<{ status: number; sagaId: string | null }> {
    try {
      const result = await firstValueFrom(this.api.settle(command));
      return { status: 200, sagaId: result.sagaId };
    } catch (error) {
      const httpError = error as HttpErrorResponse;
      const problem = (httpError.error ?? {}) as ProblemDetailsDto;
      return { status: httpError.status, sagaId: problem.sagaId ?? null };
    }
  }
}
