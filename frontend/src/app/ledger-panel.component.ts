import { Component, computed, input } from '@angular/core';

export interface LogEntry {
  id: number;
  time: string;
  claimId: string;
  state: number;
  stateLabel: string;
  traceId: string;
  detail: string;
}

@Component({
  selector: 'app-ledger-panel',
  standalone: true,
  template: `
    <section class="panel">
      <header class="head">
        <div>
          <p class="eyebrow">Payer available balance</p>
          <p class="balance">{{ formattedBalance() }}</p>
        </div>
        <p class="delta" [attr.data-tone]="deltaTone()">{{ deltaLabel() }}</p>
      </header>

      <table class="log">
        <thead>
          <tr>
            <th>Time</th>
            <th>Claim</th>
            <th>State</th>
            <th>Trace</th>
          </tr>
        </thead>
        <tbody>
          @for (entry of entries(); track entry.id) {
            <tr [title]="entry.detail">
              <td>{{ entry.time }}</td>
              <td><code>{{ entry.claimId.slice(0, 8) }}</code></td>
              <td><span class="pill" [attr.data-state]="entry.state">{{ entry.stateLabel }}</span></td>
              <td><code>{{ entry.traceId.slice(0, 8) }}</code></td>
            </tr>
          } @empty {
            <tr>
              <td colspan="4" class="empty">No settlements yet — run one above.</td>
            </tr>
          }
        </tbody>
      </table>
    </section>
  `,
  styles: [
    `
      .panel {
        border: 1px solid #d0d7de;
        border-radius: 8px;
        background: #ffffff;
        padding: 1rem 1.1rem;
      }
      .head {
        display: flex;
        justify-content: space-between;
        align-items: flex-end;
        gap: 1rem;
        border-bottom: 1px solid #eaeef2;
        padding-bottom: 0.75rem;
        margin-bottom: 0.5rem;
      }
      .eyebrow {
        margin: 0;
        font-size: 0.72rem;
        letter-spacing: 0.06em;
        text-transform: uppercase;
        color: #57606a;
      }
      .balance {
        margin: 0.15rem 0 0;
        font-size: 1.5rem;
        font-weight: 700;
        font-variant-numeric: tabular-nums;
        color: #1f2328;
      }
      .delta {
        margin: 0;
        font-size: 0.8rem;
        font-weight: 600;
        font-variant-numeric: tabular-nums;
        color: #57606a;
      }
      .delta[data-tone='down'] {
        color: #cf222e;
      }
      .delta[data-tone='up'] {
        color: #1a7f37;
      }
      .log {
        width: 100%;
        border-collapse: collapse;
        font-size: 0.78rem;
      }
      .log th {
        text-align: left;
        font-weight: 600;
        color: #57606a;
        padding: 0.35rem 0.4rem;
      }
      .log td {
        padding: 0.35rem 0.4rem;
        border-top: 1px solid #eaeef2;
        color: #1f2328;
        white-space: nowrap;
      }
      .log code {
        font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
        font-size: 0.75rem;
      }
      .pill {
        display: inline-block;
        padding: 0.05rem 0.45rem;
        border-radius: 999px;
        font-size: 0.7rem;
        font-weight: 600;
        background: #eaeef2;
        color: #57606a;
      }
      .pill[data-state='2'] {
        background: #dafbe1;
        color: #1a7f37;
      }
      .pill[data-state='3'] {
        background: #ffebe9;
        color: #cf222e;
      }
      .empty {
        color: #8c959f;
        padding: 0.75rem 0.4rem;
      }
    `
  ]
})
export class LedgerPanelComponent {
  readonly balance = input<number | null>(null);
  readonly delta = input<number | null>(null);
  readonly entries = input<LogEntry[]>([]);

  readonly formattedBalance = computed(() => {
    const balance = this.balance();
    if (balance === null) return '—';
    return new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(balance);
  });

  readonly deltaTone = computed(() => {
    const delta = this.delta();
    if (delta === null || delta === 0) return 'flat';
    return delta > 0 ? 'up' : 'down';
  });

  readonly deltaLabel = computed(() => {
    const delta = this.delta();
    if (delta === null) return 'awaiting first settlement';
    if (delta === 0) return 'no change';
    const formatted = new Intl.NumberFormat('en-US', {
      style: 'currency',
      currency: 'USD',
      signDisplay: 'always'
    }).format(delta);
    return `${formatted} since last settlement`;
  });
}
